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
)

// The C4 regression: a full accounting queue must not be able to defeat the
// budget.
//
// This cannot be written as an ordinary unit test of one function. The failure
// needs a real cache tree on disk, a queue small enough to overflow, a producer
// fast enough to overflow it, and an eviction engine deciding what to do with
// the result — the interaction is the bug. So these tests drive the whole index
// with its own writer goroutine, against files that really exist, and read the
// outcome from the filesystem rather than from the index that is being
// mistrusted.
//
// The filesystem's *size* is injected rather than mounted. A loopback or tmpfs
// mount needs privileges the test suite does not have on every machine, and the
// thing under test is the decision the engine makes from a usage reading, not
// the kernel's ability to report one. `fsUsage` below reports the true on-disk
// size of the cache tree, so the numbers the engine sees are real measurements
// of real files; only the partition's capacity is synthetic.

// treeUsage measures the cache trees the way statfs would see them, and adds a
// fixed quantity of non-cache occupancy so that the baseline correction in
// reconcile() is exercised rather than being trivially zero.
func treeUsage(root string, nonCache int64) usageFunc {
	return func(string) (used, size int64, err error) {
		var total int64
		for _, t := range CacheTypes() {
			_ = filepath.WalkDir(filepath.Join(root, t.String()), func(p string, d os.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return nil
				}
				if fi, err := d.Info(); err == nil {
					total += fi.Size()
				}
				return nil
			})
		}
		return total + nonCache, 1 << 40, nil
	}
}

// floodAdds writes n chunks and reports every one of them to the index as fast
// as it can, which is what makes the queue overflow. It returns how many bytes
// really landed on disk.
func floodAdds(t *testing.T, i *Index, root, dir string, n int, size int64) int64 {
	t.Helper()
	buf := make([]byte, size)
	var onDisk int64
	d := filepath.Join(root, CacheTypeHTTP.String(), dir)
	if err := os.MkdirAll(d, 0700); err != nil {
		t.Fatal(err)
	}
	for k := 0; k < n; k++ {
		p := filepath.Join(d, fmt.Sprintf("%08x", k))
		if err := os.WriteFile(p, buf, 0600); err != nil {
			t.Fatal(err)
		}
		onDisk += size
		i.Added(p, size)
	}
	return onDisk
}

func cacheBytesOnDisk(t *testing.T, root string) int64 {
	t.Helper()
	var total int64
	for _, ct := range CacheTypes() {
		_ = filepath.WalkDir(filepath.Join(root, ct.String()), func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			if fi, err := d.Info(); err == nil {
				total += fi.Size()
			}
			return nil
		})
	}
	return total
}

// newIndexWithUsage is newBudgetIndex with an injected filesystem reading.
func newIndexWithUsage(t *testing.T, root string, budget BudgetConfig, clock *atomic.Int64, u usageFunc) *Index {
	t.Helper()
	if clock.Load() == 0 {
		clock.Store(1_700_000_000)
	}
	i, err := New(Config{Root: root, FlushInterval: time.Hour, Budget: budget, usage: u})
	if err != nil {
		t.Fatalf("failed to open index: %v", err)
	}
	i.now = clock.Load
	t.Cleanup(func() { i.Close() })
	i.sync()
	return i
}

// TestBudgetHoldsWhenTheQueueOverflows is the C4 regression.
//
// On the parent commit — eviction triggered from the index's own total — this
// fails: the queue drops most of the flood, the index believes it is holding
// far less than it is, occupancy reads comfortably inside the budget, and the
// bytes on disk run past it without a single eviction cycle. Spike v6 watched
// exactly that happen on a 92 GB partition and then watched the snapshotter
// die on the next start.
func TestBudgetHoldsWhenTheQueueOverflows(t *testing.T) {
	root := t.TempDir()
	const (
		chunk = 64 << 10
		// Enough to overflow a 16-deep queue many times over and to
		// exceed the budget by 2.4x, without making convergence take so
		// long that a saturated machine cannot finish it. The earlier
		// 4000 was comfortably over budget and also slow enough to miss
		// a 60 s deadline when the whole tree runs under -race.
		chunks   = 1500
		budget   = 40 << 20 // 40 MiB, far below what the flood writes
		nonCache = 7 << 20  // something else lives on this partition
	)

	i, err := New(Config{
		Root:          root,
		FlushInterval: 20 * time.Millisecond,
		QueueSize:     16, // deliberately tiny: the flood must overflow it
		Budget: BudgetConfig{
			Bytes:         budget,
			HighWatermark: 0.95,
			LowWatermark:  0.85,
			Policy:        "lru",
		},
		usage: treeUsage(root, nonCache),
		// The production rate limit is 30 s; this test cannot afford to
		// wait it out several times over, and what it is testing is the
		// recovery, not the spacing.
		reconcileInterval: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { i.Close() })
	i.sync()

	wrote := floodAdds(t, i, root, "aaa", chunks, chunk)
	t.Logf("wrote %d bytes across %d chunks into a %d byte budget", wrote, chunks, budget)

	// Give the writer time to drain, commit and evict. The flood is over, so
	// this converges rather than racing.
	// Convergence, not a fixed wait: the writer has to drain, commit, rescan
	// and evict, and how long that takes depends on how much CPU it gets.
	// The failure message distinguishes "never converged" from "still on its
	// way down", because those call for different responses.
	deadline := time.Now().Add(120 * time.Second)
	var onDisk, prevOnDisk int64
	prevOnDisk = -1
	falling := 0
	for time.Now().Before(deadline) {
		i.sync()
		onDisk = cacheBytesOnDisk(t, root)
		if onDisk <= int64(budget) {
			break
		}
		if prevOnDisk >= 0 && onDisk < prevOnDisk {
			falling++
		}
		prevOnDisk = onDisk
		time.Sleep(100 * time.Millisecond)
	}

	s := i.Stats()
	dropped := s.Dropped
	indexTotal := usedBytesOf(s)
	t.Logf("dropped=%d index_total=%d pressure=%d on_disk=%d budget=%d",
		dropped, indexTotal, s.Pressure, onDisk, int64(budget))

	if dropped == 0 {
		t.Fatal("the queue never overflowed, so this run does not exercise C4 at all; " +
			"lower QueueSize or raise the chunk count")
	}
	if onDisk > int64(budget) {
		t.Errorf("the cache holds %d bytes on disk against a %d byte budget: the budget did not hold.\n"+
			"index believed %d, pressure was %d, %d updates were dropped, "+
			"occupancy fell on %d of the sampled intervals",
			onDisk, int64(budget), indexTotal, s.Pressure, dropped, falling)
	}
}

// TestPressureExceedsTheIndexWhenUpdatesAreDropped states the mechanism on its
// own, so that a failure of the test above can be told apart from a failure of
// the signal it depends on.
func TestPressureExceedsTheIndexWhenUpdatesAreDropped(t *testing.T) {
	root := t.TempDir()
	i, err := New(Config{
		Root:          root,
		FlushInterval: time.Hour, // nothing drains unless the test says so
		QueueSize:     8,
		Budget:        BudgetConfig{Bytes: 1 << 30, Policy: "lru"},
		usage:         treeUsage(root, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { i.Close() })
	i.sync()

	floodAdds(t, i, root, "bbb", 500, 32<<10)
	i.sync()

	s := i.Stats()
	onDisk := cacheBytesOnDisk(t, root)
	if s.Dropped == 0 {
		t.Skip("the queue did not overflow on this machine; the mechanism is covered by the budget test")
	}
	if s.Pressure < onDisk {
		t.Errorf("pressure %d is below what is actually on disk (%d); "+
			"the budget would be enforced against a number that is too small", s.Pressure, onDisk)
	}
	if s.Pressure <= usedBytesOf(s) {
		t.Errorf("pressure %d did not exceed the index total %d even though %d updates were dropped",
			s.Pressure, usedBytesOf(s), s.Dropped)
	}
}

// TestPressureFallsBackToTheIndexWithoutStatfs: a filesystem whose usage cannot
// be read must not disable the budget. The dropped-bytes estimate is what keeps
// it conservative there, and it is the reason that estimate exists at all.
func TestPressureFallsBackToTheIndexWithoutStatfs(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	i := newIndexWithUsage(t, root, BudgetConfig{Bytes: 1 << 30, Policy: "lru"}, &clock,
		func(string) (int64, int64, error) { return 0, 0, os.ErrPermission })

	addChunks(t, i, root, "ccc", 8, 1<<20)
	i.sync()

	s := i.Stats()
	if s.Pressure < usedBytesOf(s) {
		t.Errorf("with statfs unavailable, pressure %d fell below the index total %d",
			s.Pressure, usedBytesOf(s))
	}
	if s.Pressure == 0 {
		t.Error("pressure collapsed to zero when statfs was unavailable, which would disable the budget")
	}
}

// TestReconcileMeasuresNonCacheOccupancy: the partition holds things that are
// not cache — the snapshotter's own layer tree, the index database — and the
// budget must not be charged for them.
func TestReconcileMeasuresNonCacheOccupancy(t *testing.T) {
	root := t.TempDir()
	const nonCache = 11 << 20
	var clock atomic.Int64
	i := newIndexWithUsage(t, root, BudgetConfig{Bytes: 1 << 30, Policy: "lru"}, &clock,
		treeUsage(root, nonCache))

	addChunks(t, i, root, "ddd", 4, 1<<20)
	i.sync()
	i.reconcile(i.dropped.Load())

	if got := i.nonCacheBytes.Load(); got < nonCache-(1<<20) || got > nonCache+(1<<20) {
		t.Errorf("measured non-cache occupancy %d; want about %d", got, int64(nonCache))
	}
	fs, ok := i.fsCacheBytes()
	if !ok {
		t.Fatal("filesystem usage unavailable")
	}
	onDisk := cacheBytesOnDisk(t, root)
	if fs > onDisk+(1<<20) {
		t.Errorf("filesystem-derived cache occupancy %d exceeds what is on disk (%d): "+
			"non-cache data is being charged to the budget", fs, onDisk)
	}
}

// TestReconcileIsReachableAfterEvictionAbsorbsAStaleBaseline is the campaign
// VIII regression.
//
// Non-cache data written to the cache partition while the index is lossy is
// charged to the cache. If eviction can cover the charge before the rescan rate
// limit expires, the filesystem reading ends up between the watermarks: under
// high, because eviction has just run, and far above the index total, because
// the excess is not cache. On the parent commit needsReconcile required the
// reading to be above the high watermark, so in that state it returned false
// for ever and the cache stayed short by the size of the charge.
func TestReconcileIsReachableAfterEvictionAbsorbsAStaleBaseline(t *testing.T) {
	root := t.TempDir()
	var clock atomic.Int64
	var used atomic.Int64
	budget := BudgetConfig{Bytes: 1 << 30, Policy: "lru"}
	i := newIndexWithUsage(t, root, budget, &clock,
		func(string) (int64, int64, error) { return used.Load(), 1 << 40, nil })

	addChunks(t, i, root, "eee", 4, 1<<20)
	i.sync()
	i.reconcileInterval = 50 * time.Millisecond
	high, low := i.cfg.Budget.HighBytes(), i.cfg.Budget.LowBytes()
	band := high - low

	// The index agrees with the tree and the baseline is fresh.
	used.Store(i.usedBytes())
	i.reconcile(i.dropped.Load())
	// One update is then lost, and a neighbour writes more than the band.
	i.dropped.Add(1)
	between := low + band/2
	used.Store(between)

	if i.needsReconcile() {
		t.Fatal("a rescan was allowed inside the rate limit")
	}
	time.Sleep(2 * i.reconcileInterval)
	if !i.needsReconcile() {
		t.Fatalf("filesystem reading %d sits between the watermarks (%d, %d) and exceeds the "+
			"index total %d by more than the band %d, but no rescan is considered: "+
			"a charge that eviction absorbed would never be corrected",
			between, low, high, i.usedBytes(), band)
	}

	// Below the low watermark eviction is not being driven by the reading,
	// so there is nothing for a rescan to give back.
	used.Store(low - 1)
	if i.needsReconcile() {
		t.Error("a rescan is considered although the filesystem reading is below the low watermark")
	}
	// A gap inside the band is noise.
	used.Store(i.usedBytes() + band/2)
	if i.needsReconcile() {
		t.Error("a rescan is considered for a gap smaller than the watermark band")
	}
	// Without drops the filesystem reading is not consulted at all.
	used.Store(between)
	i.droppedAtReconcile.Store(i.dropped.Load())
	if i.needsReconcile() {
		t.Error("a rescan is considered although the index is not lossy")
	}
}
