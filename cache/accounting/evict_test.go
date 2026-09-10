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
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// newBudgetIndex opens an index with a budget and a clock the test drives, so
// that recency is decided by the test rather than by how long it took to run.
func newBudgetIndex(t *testing.T, root string, budget BudgetConfig, clock *atomic.Int64) *Index {
	t.Helper()
	if clock.Load() == 0 {
		clock.Store(1_700_000_000)
	}
	i, err := New(Config{
		Root:          root,
		FlushInterval: time.Hour, // the tests drive the writer with sync()
		Budget:        budget,
	})
	if err != nil {
		t.Fatalf("failed to open index: %v", err)
	}
	i.now = clock.Load
	t.Cleanup(func() { i.Close() })
	i.sync()
	return i
}

// addChunks writes n chunks of the given size into one cache directory, both
// on disk and into the index, exactly as a committing cache write would.
//
// It queues the updates rather than committing them, but a test must not treat
// that as a guarantee: the writer goroutine is free to commit a batch at any
// point, and if that batch crosses the high watermark it will evict. A test
// that has to know exactly when a cycle runs should use a budget large enough
// that no cycle runs on its own and ask for one with Reclaim.
func addChunks(t *testing.T, i *Index, root, dir string, n int, size int64) []chunk {
	t.Helper()
	return addChunksFrom(t, i, root, dir, 0, n, size)
}

// addChunksFrom is addChunks starting from a given key index, so that a test
// can top an existing cache up instead of replacing it.
func addChunksFrom(t *testing.T, i *Index, root, dir string, from, n int, size int64) []chunk {
	t.Helper()
	out := make([]chunk, 0, n)
	for k := from; k < from+n; k++ {
		c := chunk{CacheTypeHTTP, dir, fmt.Sprintf("%08x", k), size}
		c.write(t, root)
		i.Added(c.path(root), c.size)
		out = append(out, c)
	}
	return out
}

func usedBytesOf(s Stats) int64 {
	var n int64
	for _, t := range CacheTypes() {
		n += s.ByType[t].Bytes
	}
	return n
}

func evictedChunks(s Stats) int64 {
	var n int64
	for _, t := range CacheTypes() {
		n += s.Evicted[t].Chunks
	}
	return n
}

func exists(t *testing.T, p string) bool {
	t.Helper()
	_, err := os.Stat(p)
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("failed to stat %q: %v", p, err)
	}
	return err == nil
}

func indexed(t *testing.T, i *Index, root string, c chunk) bool {
	t.Helper()
	key, ok := i.key(c.path(root))
	if !ok {
		t.Fatalf("chunk path %q is not under the index root", c.path(root))
	}
	var found bool
	if err := i.db.View(func(tx *bolt.Tx) error {
		found = tx.Bucket(bucketChunks).Get([]byte(key)) != nil
		return nil
	}); err != nil {
		t.Fatalf("failed to read the index: %v", err)
	}
	return found
}

// TestInvariantI1_NeverEvictPinned covers I1: a chunk whose fetch is in flight
// is never removed, however attractive a victim it looks.
func TestInvariantI1_NeverEvictPinned(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	// The budget is large enough that no cycle runs on its own, so the
	// pins go on while the cache is quiet and the cycle is asked for
	// explicitly. Letting the watermarks start it instead would race the
	// writer goroutine, which may commit a batch - and evict - at any
	// point between the adds and the pins.
	i := newBudgetIndex(t, root, BudgetConfig{Bytes: 1 << 30}, &clock)
	chunks := addChunks(t, i, root, "aaa", 100, 100)
	i.sync()
	if used := usedBytesOf(i.Stats()); used != 10_000 {
		t.Fatalf("got %d bytes accounted; want 10000", used)
	}

	// Pin the first ten. They are the oldest by key order, so they are
	// exactly what an LRU pass takes first.
	for _, c := range chunks[:10] {
		defer i.Pin(c.path(root))()
	}

	// An emergency cycle takes everything it is allowed to.
	if freed := i.Reclaim(); freed == 0 {
		t.Fatal("eviction freed nothing")
	}
	i.sync()

	for _, c := range chunks[:10] {
		if !exists(t, c.path(root)) {
			t.Errorf("pinned chunk %q was evicted from disk", c.key)
		}
		if !indexed(t, i, root, c) {
			t.Errorf("pinned chunk %q was removed from the index", c.key)
		}
	}
	for _, c := range chunks[10:] {
		if exists(t, c.path(root)) {
			t.Errorf("unpinned chunk %q survived, so the test proves nothing about pins", c.key)
		}
	}
	if used := usedBytesOf(i.Stats()); used != 1000 {
		t.Errorf("got %d bytes left; want the 1000 bytes the pinned chunks hold", used)
	}
}

// TestInvariantI1_PinTakenDuringEvictionIsHonoured is the racing half of I1:
// pins arriving while a cycle is running must still be seen, because the pin
// lock is held across the check and the unlink.
func TestInvariantI1_PinTakenDuringEvictionIsHonoured(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	i := newBudgetIndex(t, root, BudgetConfig{Bytes: 1000, HighWatermark: 0.5, LowWatermark: 0.1}, &clock)
	chunks := addChunks(t, i, root, "aaa", 2000, 100)

	// Pin and unpin one chunk in a tight loop while eviction runs, and
	// assert that it is never removed while pinned. The chunk file is
	// rewritten on every pass so that a removal is visible even if the
	// same chunk has been picked before.
	stop := make(chan struct{})
	done := make(chan struct{})
	target := chunks[1500]
	targetPath := target.path(root)
	var violations, writeErrs atomic.Int64
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			// The pin is taken before the chunk appears at its
			// cache path and released after it has been reported,
			// which is the window the cache holds one across: Add
			// pins the key, writes to a staging file, renames that
			// into the cache path and only then releases. A chunk
			// being committed is never at its cache path unpinned.
			unpin := i.Pin(targetPath)
			if err := os.MkdirAll(filepath.Dir(targetPath), 0700); err != nil {
				writeErrs.Add(1)
				unpin()
				return
			}
			if err := os.WriteFile(targetPath, make([]byte, target.size), 0600); err != nil {
				writeErrs.Add(1)
				unpin()
				return
			}
			i.Added(targetPath, target.size)
			for k := 0; k < 50; k++ {
				if _, err := os.Stat(targetPath); err != nil {
					violations.Add(1)
					break
				}
			}
			unpin()
		}
	}()

	for k := 0; k < 20; k++ {
		i.Accessed(chunks[k].path(root))
		i.sync()
	}
	close(stop)
	<-done

	if n := writeErrs.Load(); n != 0 {
		t.Fatalf("the pinning goroutine failed to write the chunk %d times", n)
	}
	if n := violations.Load(); n != 0 {
		t.Errorf("a pinned chunk vanished from disk %d times", n)
	}
}

// TestInvariantI2_OnlyIndexedChunksAreEvicted covers I2: the index is the only
// source of victims, so a file that has not been committed to it - a fetch
// still in progress, or a tree the index has not scanned yet - cannot be
// selected. That is what makes eviction unable to race a commit: a chunk
// becomes visible to eviction only after its rename has already happened.
func TestInvariantI2_OnlyIndexedChunksAreEvicted(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	i := newBudgetIndex(t, root, BudgetConfig{Bytes: 1000, HighWatermark: 0.5, LowWatermark: 0.1}, &clock)
	addChunks(t, i, root, "aaa", 100, 100)

	// A file on disk that the index has never been told about.
	unindexed := chunk{CacheTypeHTTP, "bbb", "deadbeef", 100}
	p := unindexed.write(t, root)

	// And the staging directory, whose contents are writes in progress.
	wip := filepath.Join(root, HTTPCacheDirname, "bbb", wipDirname)
	if err := os.MkdirAll(wip, 0700); err != nil {
		t.Fatalf("failed to create the wip directory: %v", err)
	}
	wipFile := filepath.Join(wip, "deadbeef-123")
	if err := os.WriteFile(wipFile, make([]byte, 100), 0600); err != nil {
		t.Fatalf("failed to write the wip file: %v", err)
	}

	i.Accessed(unindexed.path(root)) // an access to an unindexed chunk adds nothing
	i.sync()

	if !exists(t, p) {
		t.Error("a chunk that was never committed to the index was evicted")
	}
	if !exists(t, wipFile) {
		t.Error("a write in progress was evicted")
	}
	if got := i.Stats(); evictedChunks(got) == 0 {
		t.Error("nothing was evicted at all; the test proves nothing")
	}
}

// TestInvariantI5_MissingFileIsNotAnError covers I5: a chunk file that has
// already vanished - the shape a crash between the unlink and the index update
// leaves behind - is not an eviction failure. The entry leaves the index and
// occupancy converges anyway.
func TestInvariantI5_MissingFileIsNotAnError(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	// As in the pin test: no cycle runs on its own, so the tree is broken
	// while the cache is quiet and the cycle is asked for explicitly.
	i := newBudgetIndex(t, root, BudgetConfig{Bytes: 1 << 30}, &clock)
	chunks := addChunks(t, i, root, "aaa", 100, 100)
	i.sync()

	// Remove half of them behind the index's back, exactly as a crash
	// between "os.Remove" and the index update would leave them.
	for _, c := range chunks[:50] {
		if err := os.Remove(c.path(root)); err != nil {
			t.Fatalf("failed to remove a chunk: %v", err)
		}
	}

	if freed := i.Reclaim(); freed == 0 {
		t.Fatal("eviction freed nothing; a half-broken cache tree stopped it")
	}
	i.sync()

	if used := usedBytesOf(i.Stats()); used != 0 {
		t.Errorf("occupancy did not converge: %d bytes still accounted", used)
	}
	for _, c := range chunks {
		if indexed(t, i, root, c) {
			t.Errorf("index entry for %q survived eviction", c.key)
		}
	}
}

// TestInvariantI5_CrashLeavesADanglingEntryTheRebuildCorrects is the other
// half of I5: the index is advisory, so an entry whose file is gone is
// corrected by a rebuild scan rather than by any ordering guarantee on the
// eviction path.
func TestInvariantI5_CrashLeavesADanglingEntryTheRebuildCorrects(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	// No budget: nothing evicts, so the only thing changing the index is
	// the simulated crash.
	i := newBudgetIndex(t, root, BudgetConfig{}, &clock)
	chunks := addChunks(t, i, root, "aaa", 20, 100)
	i.sync()
	if used := usedBytesOf(i.Stats()); used != 2000 {
		t.Fatalf("got %d bytes accounted before the crash; want 2000", used)
	}
	for _, c := range chunks[:10] {
		if err := os.Remove(c.path(root)); err != nil {
			t.Fatalf("failed to remove a chunk: %v", err)
		}
	}
	if err := i.Close(); err != nil {
		t.Fatalf("failed to close the index: %v", err)
	}

	// Restarting with a forced scan reconciles the index with the tree.
	i2, err := New(Config{Root: root, FlushInterval: time.Hour, ForceRebuild: true})
	if err != nil {
		t.Fatalf("failed to reopen the index: %v", err)
	}
	defer i2.Close()
	i2.sync()
	if used := usedBytesOf(i2.Stats()); used != 1000 {
		t.Errorf("got %d bytes accounted after the rebuild; want 1000", used)
	}
}

// TestInvariantI6_SweepConvergesToTheWatermark covers I6: the mechanism
// guarantees only that occupancy converges. A sequential sweep far larger than
// the budget must therefore end up evicting its own tail - which of the
// remaining chunks survive is the policy's business, not the engine's.
func TestInvariantI6_SweepConvergesToTheWatermark(t *testing.T) {
	const (
		budget = 100_000
		size   = 100
	)
	root := t.TempDir()
	var clock atomic.Int64
	i := newBudgetIndex(t, root, BudgetConfig{
		Bytes: budget, HighWatermark: 0.95, LowWatermark: 0.85,
	}, &clock)

	// Sweep three times the budget through the cache, one second of
	// simulated time per hundred chunks.
	const total = 3 * budget / size
	for k := 0; k < total; k++ {
		if k%100 == 0 {
			clock.Add(1)
		}
		c := chunk{CacheTypeHTTP, "aaa", fmt.Sprintf("%08x", k), size}
		c.write(t, root)
		i.Added(c.path(root), c.size)
		if k%256 == 0 {
			i.sync()
		}
	}
	i.sync()

	s := i.Stats()
	used := usedBytesOf(s)
	if used > int64(budget*0.95) {
		t.Errorf("occupancy %d did not converge below the high watermark %d", used, int64(budget*0.95))
	}
	if used == 0 {
		t.Error("the cache was emptied; convergence means the low watermark, not zero")
	}
	if evicted := evictedChunks(s); evicted == 0 {
		t.Error("a sweep of three times the budget evicted nothing")
	}

	// And what the index says is what is on disk.
	onDisk := countFiles(t, filepath.Join(root, HTTPCacheDirname))
	if got := s.ByType[CacheTypeHTTP].Count; got != onDisk {
		t.Errorf("index reports %d chunks; the cache tree holds %d", got, onDisk)
	}
}

func countFiles(t *testing.T, dir string) int64 {
	t.Helper()
	var n int64
	err := filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			n++
		}
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("failed to walk %q: %v", dir, err)
	}
	return n
}

// TestEvictionHysteresis checks that a cycle stops at the low watermark rather
// than at the high one, so that the next write does not start another cycle.
func TestEvictionHysteresis(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	i := newBudgetIndex(t, root, BudgetConfig{
		Bytes: 10_000, HighWatermark: 0.9, LowWatermark: 0.5,
	}, &clock)

	// Exactly on the high watermark. Nothing may be evicted yet, whatever
	// order the writer commits these in - which also pins the boundary as
	// inclusive.
	addChunks(t, i, root, "aaa", 90, 100)
	i.sync()
	if used := usedBytesOf(i.Stats()); used != 9000 {
		t.Fatalf("got %d bytes accounted; want 9000", used)
	}
	if evicted := evictedChunks(i.Stats()); evicted != 0 {
		t.Fatalf("%d chunks were evicted at the high watermark; want none until it is passed", evicted)
	}

	// One more chunk crosses it. Because a single chunk does the crossing
	// there is exactly one cycle, and it has to land on the low watermark
	// rather than on the high one.
	addChunksFrom(t, i, root, "aaa", 90, 1, 100)
	i.sync()
	if used := usedBytesOf(i.Stats()); used != 5000 {
		t.Errorf("got %d bytes after one cycle; want the 5000 byte low watermark", used)
	}
}

// TestEvictionDoesNothingWithoutABudget is the "accounting only" default: with
// no budget the index must behave exactly as it did before eviction existed.
func TestEvictionDoesNothingWithoutABudget(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	i := newBudgetIndex(t, root, BudgetConfig{}, &clock)
	chunks := addChunks(t, i, root, "aaa", 100, 100)
	i.sync()

	if used := usedBytesOf(i.Stats()); used != 10_000 {
		t.Errorf("got %d bytes accounted; want 10000", used)
	}
	for _, c := range chunks {
		if !exists(t, c.path(root)) {
			t.Fatalf("chunk %q was evicted although no budget is configured", c.key)
		}
	}
	if freed := i.Reclaim(); freed != 0 {
		t.Errorf("Reclaim freed %d bytes although no budget is configured", freed)
	}
}

// TestEvictionIsCappedPerCycle checks the per-cycle cap: eviction shares the
// writer goroutine with index commits and metric updates, so one cycle may
// never disappear into an unbounded unlink storm.
func TestEvictionIsCappedPerCycle(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	// The budget is large enough that no automatic cycle ever runs; the
	// only cycle in this test is the emergency one Reclaim asks for, and
	// it wants to free far more than the cap allows.
	i := newBudgetIndex(t, root, BudgetConfig{Bytes: 1 << 30}, &clock)
	const n = maxEvictPerCycle + 1000
	addChunks(t, i, root, "aaa", n, 1)
	i.sync()
	if got := evictedChunks(i.Stats()); got != 0 {
		t.Fatalf("%d chunks were evicted before the emergency cycle", got)
	}

	i.Reclaim()
	i.sync()
	if got := evictedChunks(i.Stats()); got != maxEvictPerCycle {
		t.Errorf("one emergency cycle evicted %d chunks; want exactly the cap %d", got, maxEvictPerCycle)
	}
}

// TestReclaimFreesSpaceRegardlessOfTheWatermark is the emergency path: the
// disk is full whatever the budget says, so a reclaim evicts even when
// occupancy is nowhere near the high watermark.
func TestReclaimFreesSpaceRegardlessOfTheWatermark(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	i := newBudgetIndex(t, root, BudgetConfig{Bytes: 1 << 30}, &clock)
	addChunks(t, i, root, "aaa", 200, 100)
	i.sync()

	before := usedBytesOf(i.Stats())
	if freed := i.Reclaim(); freed == 0 {
		t.Fatal("Reclaim freed nothing although the cache holds evictable chunks")
	}
	i.sync()
	if after := usedBytesOf(i.Stats()); after >= before {
		t.Errorf("occupancy did not fall: %d bytes before, %d after", before, after)
	}
}

// TestReclaimIsRateLimited keeps an exhausted disk from turning every failing
// cache write into a full index scan.
func TestReclaimIsRateLimited(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	i := newBudgetIndex(t, root, BudgetConfig{Bytes: 1 << 30}, &clock)
	addChunks(t, i, root, "aaa", 200, 100)
	i.sync()

	if freed := i.Reclaim(); freed == 0 {
		t.Fatal("the first Reclaim freed nothing")
	}
	i.sync()
	evictedAfterFirst := evictedChunks(i.Stats())
	for k := 0; k < 5; k++ {
		i.Reclaim()
	}
	i.sync()
	if got := evictedChunks(i.Stats()); got != evictedAfterFirst {
		t.Errorf("reclaims inside the rate limit evicted more chunks: %d, want %d",
			got, evictedAfterFirst)
	}
}

// TestEvictionSkipsCandidatesThatBecameHot checks the staleness guard: a
// victim list is chosen once and consumed over several cycles, so a chunk that
// was read since it was chosen must not be evicted on the strength of a stale
// ranking.
func TestEvictionSkipsCandidatesThatBecameHot(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	i := newBudgetIndex(t, root, BudgetConfig{Bytes: 1 << 30}, &clock)
	addChunks(t, i, root, "aaa", 10, 100)
	i.sync()

	// Choose victims now...
	tot, err := i.scanTotals(nil)
	if err != nil {
		t.Fatalf("failed to scan the index: %v", err)
	}
	cycle := i.policy.Start(tot)
	cand, err := i.scanCandidates(cycle, nil)
	if err != nil {
		t.Fatalf("failed to select candidates: %v", err)
	}
	if len(cand) != 10 {
		t.Fatalf("got %d candidates; want 10", len(cand))
	}

	// ...then read one of them, which is exactly what the guard is for.
	clock.Add(120)
	hot := cand[0]
	i.Accessed(filepath.Join(root, filepath.FromSlash(hot.Key)))
	i.sync()

	if freed := i.removeChunks(cand); freed == 0 {
		t.Fatal("nothing was evicted")
	}
	p := filepath.Join(root, filepath.FromSlash(hot.Key))
	if !exists(t, p) {
		t.Error("a chunk that was read after being chosen as a victim was evicted anyway")
	}
}

// TestBudgetConfigDefaults pins the defaults and the clamping of nonsense.
func TestBudgetConfigDefaults(t *testing.T) {
	tests := []struct {
		name                       string
		in                         BudgetConfig
		wantHigh, wantLow          float64
		wantPolicy                 string
		wantPromotionWindowSeconds int64
	}{
		{
			name:     "zero value takes the documented defaults",
			in:       BudgetConfig{},
			wantHigh: 0.95, wantLow: 0.85,
			wantPolicy: "lru", wantPromotionWindowSeconds: 600,
		},
		{
			name:     "explicit values are kept",
			in:       BudgetConfig{HighWatermark: 0.8, LowWatermark: 0.4, Policy: "lru", PromotionWindow: time.Minute},
			wantHigh: 0.8, wantLow: 0.4,
			wantPolicy: "lru", wantPromotionWindowSeconds: 60,
		},
		{
			name:     "watermarks the wrong way round are clamped",
			in:       BudgetConfig{HighWatermark: 0.5, LowWatermark: 0.9},
			wantHigh: 0.5, wantLow: 0.5,
			wantPolicy: "lru", wantPromotionWindowSeconds: 600,
		},
		{
			name:     "out of range watermarks fall back",
			in:       BudgetConfig{HighWatermark: 3, LowWatermark: -1},
			wantHigh: 0.95, wantLow: 0.85,
			wantPolicy: "lru", wantPromotionWindowSeconds: 600,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.in
			got.fillDefaults()
			if got.HighWatermark != tt.wantHigh || got.LowWatermark != tt.wantLow {
				t.Errorf("got watermarks high=%v low=%v; want high=%v low=%v",
					got.HighWatermark, got.LowWatermark, tt.wantHigh, tt.wantLow)
			}
			if got.Policy != tt.wantPolicy {
				t.Errorf("got policy %q; want %q", got.Policy, tt.wantPolicy)
			}
			if got := int64(got.PromotionWindow / time.Second); got != tt.wantPromotionWindowSeconds {
				t.Errorf("got promotion window %ds; want %ds", got, tt.wantPromotionWindowSeconds)
			}
		})
	}
}
