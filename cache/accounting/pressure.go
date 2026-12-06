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
	"time"

	"github.com/containerd/log"
	"golang.org/x/sys/unix"
)

// Why the budget is not keyed to the index
//
// The index is a bounded queue with a drop policy: an update that arrives when
// the queue is full is discarded rather than waited on, because accounting must
// never block a cache write. That is a deliberate and correct trade for
// *reporting*. It is not a safe basis for *containment*.
//
// Spike v6 measured what happens when it is. Under a 140 GB sweep against an
// 80 GB budget on a 92 GB partition, the index dropped 127,337 updates and
// under-counted by 12.8 GB; eviction acted on the under-count, held occupancy at
// a reported 0.947 of budget, and let the partition reach 100%. The snapshotter
// then refused to start - `mkdir ... no space left on device`, fatal - turning a
// degraded node into a dead one. Drift tracked drops linearly at ~100 KB each,
// which is one ~50 KB chunk landing in both cache trees.
//
// So pressure - the answer to "is it time to evict, and down to what" - is taken
// from the filesystem, which cannot drift because it is the thing being
// protected. The index keeps its job of deciding *which* chunks go: that is
// what it is good at, and being slightly stale about victim ranking costs
// accuracy, not the node.
//
// Both estimates are combined by taking the larger. Over-estimating pressure
// evicts a little too eagerly; under-estimating it fills the disk. Those are not
// symmetric, and the asymmetry decides the direction of every rounding here.

const (
	// defaultMeanChunkBytes is used to price dropped updates before the
	// index has enough content to measure a mean from. The value is the
	// mean chunk size measured on the v6 rig over 200,000 cache files
	// (50,000 bytes), which is also the shipped chunk size.
	defaultMeanChunkBytes = 50000

	// reconcileInterval rate-limits the rescan that runs when eviction has
	// given up everything it knows about and the filesystem still says the
	// cache is over budget. The scan is the only way back to an accurate
	// index, and it is expensive - 1.3 s for 300k files, ~13 s for 1.5 M on
	// the v6 rig - so it must not be able to run back to back.
	//
	// Thirty seconds, not minutes, and the reason is a rate rather than a
	// feeling: the v6 sweep filled the cache at roughly 15 GB a minute, so
	// every 30 s of delay is ~7.5 GB of overshoot before containment is
	// regained. The shipped geometry - an 80 GB budget on a 92 GB partition
	// - has 12 GB of headroom, which survives one such window and does not
	// survive four.
	reconcileInterval = 30 * time.Second
)

// usageFunc reports the used and total bytes of the filesystem holding path.
// It is a field on Index so that tests can drive pressure directly instead of
// having to mount a filesystem of a chosen size.
type usageFunc func(path string) (used, size int64, err error)

// statfsUsage is the production implementation.
//
// Bavail rather than Bfree: the blocks reserved for root are not available to
// the snapshotter, so counting them as free would overstate the headroom by
// whatever the reserve is - 5% of the partition by default on ext4, which on a
// 92 GB partition is 4.6 GB of headroom that does not exist.
func statfsUsage(path string) (used, size int64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	bs := int64(st.Bsize)
	size = int64(st.Blocks) * bs
	used = (int64(st.Blocks) - int64(st.Bavail)) * bs
	return used, size, nil
}

// fsCacheBytes is the filesystem's answer to "how much are the cache trees
// holding", which is the partition's used bytes less whatever else lives on it.
//
// The correction is measured, not assumed: at every reconciliation the
// difference between the partition's usage and the index's total is recorded as
// non-cache occupancy. It covers the snapshotter's own layer tree, the index
// database, lost+found, and anything else sharing the partition. If that
// baseline goes stale because non-cache data grew, this over-estimates cache
// occupancy, which is the safe direction.
func (i *Index) fsCacheBytes() (int64, bool) {
	if i.usage == nil {
		return 0, false
	}
	used, _, err := i.usage(i.cfg.Root)
	if err != nil {
		return 0, false
	}
	v := used - i.nonCacheBytes.Load()
	if v < 0 {
		v = 0
	}
	return v, true
}

// droppedBytesEstimate prices the updates the queue discarded since the index
// was last reconciled with the tree.
//
// Every dropped update is priced as a whole chunk, including the ones that were
// touches and carried no bytes at all. That over-counts, deliberately: this term
// exists to keep the budget honest on a filesystem whose usage cannot be read,
// and an over-estimate there costs some early eviction while an under-estimate
// costs the partition.
func (i *Index) droppedBytesEstimate() int64 {
	d := i.dropped.Load() - i.droppedAtReconcile.Load()
	if d <= 0 {
		return 0
	}
	return d * i.meanChunkBytes()
}

func (i *Index) meanChunkBytes() int64 {
	var b, n int64
	for t := range i.agg {
		b += i.agg[t].bytes
		n += i.agg[t].count
	}
	if n <= 0 || b <= 0 {
		return defaultMeanChunkBytes
	}
	return b / n
}

// pressureBytes is what the budget is enforced against. Writer goroutine only.
//
// The filesystem reading is used to correct for loss, not as a standalone truth,
// and that distinction is load-bearing. The partition's usage is the cache's
// usage only on a partition the cache has to itself, which is the documented
// deployment but not the only one anybody will produce. Where it is shared -
// someone points the snapshotter root at a filesystem that also holds other
// things - unrelated growth would be charged to the cache, and eviction would
// answer by throwing away cache that was never the problem. Emptying a healthy
// cache because a neighbour wrote a large file is not a safe failure.
//
// So: the index's own total is the baseline, raised by a conservative price for
// the updates it is known to have dropped, and raised further to meet the
// filesystem only when there were such drops. No drops means nothing was missed,
// which means any excess the filesystem reports is not cache.
func (i *Index) pressureBytes() int64 {
	p := i.usedBytes() + i.droppedBytesEstimate()
	if !i.lossy() {
		return p
	}
	if fs, ok := i.fsCacheBytes(); ok && fs > p {
		p = fs
	}
	return p
}

// lossy reports whether the index is known to have missed updates since it was
// last reconciled with the tree, which is the only condition under which the
// filesystem can tell us something the index cannot.
func (i *Index) lossy() bool {
	return i.dropped.Load() > i.droppedAtReconcile.Load()
}

// reconcile records the non-cache occupancy of the partition and forgives the
// drops the scan has now accounted for. Called after a load or a rebuild scan,
// which are the two moments the index is known to agree with the tree.
//
// droppedBefore must be the drop count as it stood when the scan STARTED, not
// as it stands now. A chunk written while the walk is in progress can be missed
// by the walk and have its update dropped, and forgiving that drop would leave
// the index quietly short with nothing recording that it is - which is the
// original defect wearing a different hat.
func (i *Index) reconcile(droppedBefore int64) {
	i.droppedAtReconcile.Store(droppedBefore)
	i.lastReconcile = time.Now()
	if i.usage == nil {
		return
	}
	used, _, err := i.usage(i.cfg.Root)
	if err != nil {
		log.L.WithError(err).Debug("cache accounting: cannot read filesystem usage; " +
			"pressure will be estimated from the index alone")
		return
	}
	nc := used - i.usedBytes()
	if nc < 0 {
		nc = 0
	}
	i.nonCacheBytes.Store(nc)
	log.L.WithField("partition_used", used).
		WithField("index_total", i.usedBytes()).
		WithField("non_cache", nc).
		Debug("cache accounting: reconciled against the filesystem")
}

// reconcileEvery is the rate limit on rescans, overridable by tests that cannot
// afford to wait out the production interval.
func (i *Index) reconcileEvery() time.Duration {
	if i.reconcileInterval > 0 {
		return i.reconcileInterval
	}
	return reconcileInterval
}

// needsReconcile reports whether the filesystem holds materially more than the
// index accounts for while the filesystem reading is what eviction is being
// driven by. That combination means the index or the non-cache baseline, not
// the cache, is what is wrong, and only a rescan fixes it.
//
// The filesystem reading is compared with the low watermark, not the high one.
// This is called after an eviction cycle, and a cycle that is allowed to free
// maxEvictPerCycle chunks routinely leaves the reading just under the high
// watermark. Requiring it to still be above high meant that a stale baseline
// which eviction could absorb inside one rate-limit window was never
// corrected: campaign VIII wrote 8 GB of non-cache data to the cache partition
// 7 s after a reconciliation, eviction gave up 8 GB of cache to cover it, the
// reading fell under high, and the cache then sat 8 GB below its watermarks for
// the remaining 480 s of the read. Eviction never takes the reading below the
// low watermark, so comparing against low keeps the rescan reachable for as
// long as the excess is being paid for in cache.
func (i *Index) needsReconcile() bool {
	if i.usage == nil || i.rebuilding.Load() {
		return false
	}
	if time.Since(i.lastReconcile) < i.reconcileEvery() {
		return false
	}
	if !i.lossy() {
		return false
	}
	fs, ok := i.fsCacheBytes()
	if !ok {
		return false
	}
	// Only interesting when the filesystem and the index disagree by enough
	// to matter: a gap smaller than the hysteresis band is noise, and block
	// rounding alone accounts for a few percent.
	gap := fs - i.usedBytes()
	return fs > i.cfg.Budget.LowBytes() &&
		gap > (i.cfg.Budget.HighBytes()-i.cfg.Budget.LowBytes())
}
