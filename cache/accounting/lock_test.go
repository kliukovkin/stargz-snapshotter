/*
   Copyright The containerd Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

package accounting

import (
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// TestASecondIndexLosesTheLockWithoutDestroyingTheFirst is the F3 regression.
// openDB used to treat every open failure as corruption, so a process that
// merely arrived while another still held the bolt lock renamed a perfectly
// healthy database to .corrupt and rebuilt by scanning - taking the index away
// from the process that was writing to it.
func TestASecondIndexLosesTheLockWithoutDestroyingTheFirst(t *testing.T) {
	root := t.TempDir()
	c := chunk{CacheTypeHTTP, "aaa", "1111", 100}
	c.write(t, root)

	first := newTestIndex(t, root)
	first.Added(c.path(root), c.size)
	first.sync()

	_, err := New(Config{Root: root, FlushInterval: time.Hour})
	if !errors.Is(err, ErrIndexLocked) {
		t.Fatalf("opening a held index returned %v; want ErrIndexLocked", err)
	}

	if _, err := os.Stat(filepath.Join(root, DBName) + ".corrupt"); err == nil {
		t.Error("the loser of the lock race renamed the winner's index to .corrupt")
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}

	// The winner is untouched: still holding the lock, still accounting.
	checkTotals(t, first.Stats(), CacheTypeHTTP, 100, 1)

	// And once the winner lets go, the next process gets the index it left
	// rather than a rebuild.
	if err := first.Close(); err != nil {
		t.Fatalf("failed to close the first index: %v", err)
	}
	second := newTestIndex(t, root)
	if s := second.Stats(); s.Rebuilds != 0 {
		t.Errorf("got %d rebuilds after the lock was released; want the stored index to be reused", s.Rebuilds)
	}
	checkTotals(t, second.Stats(), CacheTypeHTTP, 100, 1)
}

// TestACorruptIndexIsStillRebuilt: narrowing the lock case must not have made
// openDB tolerant of an index it genuinely cannot read.
func TestACorruptIndexIsStillRebuilt(t *testing.T) {
	root := t.TempDir()
	c := chunk{CacheTypeHTTP, "aaa", "1111", 100}
	c.write(t, root)

	path := filepath.Join(root, DBName)
	if err := os.WriteFile(path, []byte("this is not a bolt database"), 0600); err != nil {
		t.Fatal(err)
	}

	i := newTestIndex(t, root)
	waitForRebuild(t, i)
	if s := i.Stats(); s.Rebuilds == 0 {
		t.Error("an unreadable index was accepted instead of being rebuilt")
	}
	if _, err := os.Stat(path + ".corrupt"); err != nil {
		t.Errorf("the unreadable index was not set aside as .corrupt: %v", err)
	}
	checkTotals(t, i.Stats(), CacheTypeHTTP, 100, 1)
}

// TestAFreshIndexReportsItsConfiguredPolicy. Reading the policy label back off
// the metrics endpoint is how an operator confirms the configuration reached the
// process that evicts - the question spike v5 could not answer on a live node -
// so the counter has to exist before anything has been evicted.
func TestAFreshIndexReportsItsConfiguredPolicy(t *testing.T) {
	var clock atomic.Int64
	i := newBudgetIndex(t, t.TempDir(), BudgetConfig{Bytes: 1 << 30, Policy: "2q"}, &clock)

	s := i.Stats()
	if s.Policy != "2q" {
		t.Errorf("a fresh index reports policy %q; want the configured %q", s.Policy, "2q")
	}
	for _, ct := range CacheTypes() {
		k := EvictKey{Policy: "2q", CacheType: ct}
		if _, ok := s.Evicted[k]; !ok {
			t.Errorf("no eviction counter for %v; the configured policy is invisible until something is evicted", k)
		}
	}
}

// TestTwoQueueReportsItselfUnpromotedUntilSomethingIsPromoted is the second half
// of F3. A rebuild scan gives every chunk a fresh addedAt and no first-hit time,
// which is exactly the state in which 2q's Order returns e.At for every entry -
// the same function lru uses, evicting the same chunks. Reporting that as "2q"
// is the silent downgrade the run report found.
func TestTwoQueueReportsItselfUnpromotedUntilSomethingIsPromoted(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	// A budget nothing reaches on its own, so the only cycles that run are
	// the ones this test asks for.
	budget := BudgetConfig{Bytes: 1 << 30, HighWatermark: 0.95, LowWatermark: 0.85, Policy: "2q", PromotionWindow: 10 * time.Minute}
	i := newBudgetIndex(t, root, budget, &clock)

	// Nothing has ever been read twice, so nothing is protected.
	chunks := addChunks(t, i, root, "aaa", 256, 1<<20)
	i.sync()
	forceReclaim(t, i)

	if s := i.Stats(); s.Policy != "2q-unpromoted" {
		t.Errorf("with nothing promoted the index reports policy %q; want %q", s.Policy, "2q-unpromoted")
	}
	if n := evictedUnder(i.Stats(), "2q-unpromoted"); n == 0 {
		t.Error("the evictions made without any scan resistance were attributed to 2q")
	}

	// Read the survivors a minute later: inside the promotion window, so they
	// are protected and 2q now ranks differently from lru.
	promoted := accessSurvivors(t, i, root, chunks, &clock)
	if promoted == 0 {
		t.Fatal("every chunk was evicted; the test never got to promote one")
	}

	addChunks(t, i, root, "bbb", 128, 1<<20)
	i.sync()
	forceReclaim(t, i)

	if s := i.Stats(); s.Policy != "2q" {
		t.Errorf("with %d chunks promoted the index reports policy %q; want %q", promoted, s.Policy, "2q")
	}
}

// TestTheEvictionCountersDoNotResetWhenTheEffectivePolicyChanges: the effective
// policy changes under a running process, and relabelling one cumulative counter
// in place would read as a counter reset to anything computing a rate over it.
// Each name carries its own total instead.
func TestTheEvictionCountersDoNotResetWhenTheEffectivePolicyChanges(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	budget := BudgetConfig{Bytes: 1 << 30, HighWatermark: 0.95, LowWatermark: 0.85, Policy: "2q", PromotionWindow: 10 * time.Minute}
	i := newBudgetIndex(t, root, budget, &clock)

	chunks := addChunks(t, i, root, "aaa", 256, 1<<20)
	i.sync()
	forceReclaim(t, i)

	degraded := evictedUnder(i.Stats(), "2q-unpromoted")
	if degraded == 0 {
		t.Fatal("nothing was evicted under the degraded ranking")
	}

	if accessSurvivors(t, i, root, chunks, &clock) == 0 {
		t.Fatal("every chunk was evicted; the test never got to promote one")
	}
	addChunks(t, i, root, "bbb", 128, 1<<20)
	i.sync()
	forceReclaim(t, i)

	s := i.Stats()
	if got := evictedUnder(s, "2q-unpromoted"); got < degraded {
		t.Errorf("the 2q-unpromoted counter went backwards: %d, was %d", got, degraded)
	}
	if evictedUnder(s, "2q") == 0 {
		t.Error("nothing was attributed to 2q after chunks were promoted")
	}
}

// accessSurvivors reads every chunk that is still on disk, a minute after it was
// cached, which is what promotes it out of 2q's probation. It returns how many.
func accessSurvivors(t *testing.T, i *Index, root string, chunks []chunk, clock *atomic.Int64) int {
	t.Helper()
	clock.Add(60)
	n := 0
	for _, c := range chunks {
		if _, err := os.Stat(c.path(root)); err != nil {
			continue
		}
		i.Accessed(c.path(root))
		n++
	}
	i.sync()
	return n
}

// forceReclaim runs an emergency cycle now. Reclaim rate-limits itself to one
// cycle a second, which is right on a node under sustained pressure and wrong
// for a test that wants two cycles in a row.
func forceReclaim(t *testing.T, i *Index) {
	t.Helper()
	i.reclaimMu.Lock()
	i.reclaimLast = time.Time{}
	i.reclaimMu.Unlock()
	if i.Reclaim() == 0 {
		t.Fatal("the eviction cycle freed nothing")
	}
	i.sync()
}

func evictedUnder(s Stats, policy string) int64 {
	var n int64
	for k, e := range s.Evicted {
		if k.Policy == policy {
			n += e.Chunks
		}
	}
	return n
}

func waitForRebuild(t *testing.T, i *Index) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for i.Stats().Rebuilding {
		if time.Now().After(deadline) {
			t.Fatal("the rebuild scan did not finish")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
