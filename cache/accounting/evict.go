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
	"container/heap"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/containerd/log"
	bolt "go.etcd.io/bbolt"
)

const (
	// maxEvictPerCycle bounds how many chunks one eviction cycle removes.
	// Eviction runs on the writer goroutine, which is also what commits
	// index updates and refreshes the reported occupancy, so a cycle that
	// took seconds would stop the node reporting for seconds. Whatever
	// pressure is left over is handled by the next cycle.
	maxEvictPerCycle = 4096

	// maxCandidates bounds the victim list one index scan produces. The
	// list is consumed across several cycles, so this is what decides how
	// often a large eviction has to walk the index again: at the shipped
	// 50 KB chunk size it is about 1.6 GB of cache per scan. At ~170 bytes
	// per retained entry it costs about 5.5 MiB of transient memory, on a
	// daemon whose whole complaint is that the node is short of space.
	maxCandidates = 1 << 15

	// minEmergencyBytes is the least an emergency cycle tries to free. A
	// write has just failed for want of space, so freeing exactly one
	// chunk would only fail again on the next one.
	minEmergencyBytes = 64 << 20

	// reclaimInterval rate-limits emergency cycles. Under sustained
	// exhaustion every cache write fails, and running a cycle for each of
	// them would turn the writer goroutine into a scan loop.
	reclaimInterval = time.Second

	// reclaimTimeout bounds how long a cache write waits for space. It is
	// on the read path, so the trade is a bounded stall against an
	// uncached read; both are much better than the failed read that this
	// whole path exists to prevent.
	reclaimTimeout = 2 * time.Second
)

// reclaimReq is one emergency eviction request.
type reclaimReq struct {
	freed int64
	done  chan struct{}
}

// usedBytes is the accounted occupancy of both cache trees. It reads the
// writer goroutine's aggregates, so it may only be called from there.
func (i *Index) usedBytes() int64 {
	var n int64
	for t := range i.agg {
		n += i.agg[t].bytes
	}
	return n
}

// evictIfNeeded runs one eviction cycle if the cache is over its high
// watermark. It is called by the writer goroutine after a batch of updates has
// been committed, which is the only moment occupancy can have grown.
//
// Running here rather than on a timer of its own is what keeps the whole
// component single-writer: eviction reads the aggregates the writer owns,
// writes the index through the writer's transaction, and needs no lock that
// the cache data path can contend on.
func (i *Index) evictIfNeeded() {
	if !i.cfg.Budget.enabled() || i.rebuilding.Load() {
		return
	}
	// Pressure, not the index total. See pressure.go for why the difference
	// is the whole of finding C4.
	if i.pressureBytes() <= i.cfg.Budget.HighBytes() {
		return
	}
	i.evictTo(i.cfg.Budget.LowBytes(), maxEvictPerCycle)

	// Still over after giving up everything it knows about: the index is
	// what is wrong, and a rescan is the only way back to an accurate one.
	if i.needsReconcile() {
		fs, _ := i.fsCacheBytes()
		log.L.WithField("filesystem_bytes", fs).
			WithField("index_bytes", i.usedBytes()).
			WithField("dropped", i.dropped.Load()).
			Warn("cache accounting: the filesystem holds materially more than the index " +
				"accounts for; rescanning the cache tree to regain an accurate index")
		i.rescan()
		// The rescan is only half the recovery. Evict again immediately,
		// with an index that now knows what is there, instead of waiting
		// for the next flush to notice.
		if i.pressureBytes() > i.cfg.Budget.HighBytes() {
			i.evictTo(i.cfg.Budget.LowBytes(), maxEvictPerCycle)
		}
	}
}

// Reclaim asks for cached bytes to be given up now, because a cache write has
// just failed for want of space. It reports how many bytes were freed.
//
// Unlike the write-through hooks this blocks, for at most reclaimTimeout: it
// is called only on the error path of a cache write, where the caller is about
// to either retry or give up on caching this chunk. It is rate-limited, and
// callers arriving inside that window are told what the last cycle freed
// rather than being made to queue for one of their own.
func (i *Index) Reclaim() int64 {
	if !i.cfg.Budget.enabled() {
		// Nothing was asked to be bounded, so nothing may be removed.
		// The caller still gets to carry on without caching, which is
		// the half of this that does not need a budget.
		return 0
	}

	i.reclaimMu.Lock()
	if since := time.Since(i.reclaimLast); since < reclaimInterval {
		freed := i.reclaimGot
		i.reclaimMu.Unlock()
		return freed
	}
	i.reclaimLast = time.Now()
	i.reclaimMu.Unlock()

	req := &reclaimReq{done: make(chan struct{})}
	timer := time.NewTimer(reclaimTimeout)
	defer timer.Stop()
	select {
	case i.reclaim <- req:
	case <-timer.C:
		return 0
	case <-i.closed:
		return 0
	case <-i.done:
		return 0
	}
	select {
	case <-req.done:
	case <-timer.C:
		return 0
	case <-i.done:
		return 0
	}

	i.reclaimMu.Lock()
	i.reclaimGot = req.freed
	i.reclaimMu.Unlock()
	return req.freed
}

// serveReclaim runs an emergency eviction cycle on the writer goroutine.
//
// It ignores the watermarks. The disk is full whatever the budget says, so the
// question is not whether the cache is over its share but whether it can give
// anything back at all.
func (i *Index) serveReclaim(req *reclaimReq) {
	defer close(req.done)
	if i.rebuilding.Load() {
		return
	}
	want := i.cfg.Budget.HighBytes() - i.cfg.Budget.LowBytes()
	if want < minEmergencyBytes {
		want = minEmergencyBytes
	}
	target := i.pressureBytes() - want
	if target < 0 {
		target = 0
	}
	freed := i.evictTo(target, maxEvictPerCycle)
	req.freed = freed
	if freed > 0 {
		// An emergency cycle is not followed by a batch commit, so the
		// occupancy it changed has to be republished here or nothing
		// would report it until the next cache operation.
		i.publishNow()
		log.L.WithField("bytes", freed).Info("cache accounting: emergency eviction freed cache space")
	}
}

// evictTo removes chunks until the accounted occupancy is at or below target,
// giving up after maxChunks of them. It returns the bytes freed.
func (i *Index) evictTo(target int64, maxChunks int) int64 {
	var freed int64
	for maxChunks > 0 {
		// The target is in pressure space too, so that "evict down to the
		// low watermark" means the filesystem gets there, not the index.
		need := i.pressureBytes() - target
		if need <= 0 {
			break
		}
		if len(i.pending) == 0 && !i.refill(need) {
			break // nothing left that may be evicted
		}
		n := min(len(i.pending), maxChunks)
		batch := i.pending[:n:n]
		i.pending = i.pending[n:]
		maxChunks -= n
		freed += i.removeChunks(batch)
	}
	if len(i.pending) == 0 {
		i.pending = nil // let the scan's keys go
	}
	return freed
}

// refill scans the index and asks the policy for the next set of victims. It
// reports whether it found any.
//
// The list is deliberately built once and consumed over several cycles: a
// cache holding two million chunks takes a while to walk, and rescanning it
// for every 4096 evictions would make the cost of shrinking a cache quadratic
// in how much has to go.
func (i *Index) refill(need int64) bool {
	pinned := i.pinnedSet()

	tot, err := i.scanTotals(pinned)
	if err != nil {
		log.L.WithError(err).Warn("cache accounting: failed to read the index for eviction")
		return false
	}
	tot.Target = i.usedBytes() - need

	cycle := i.policy.Start(tot)
	cand, err := i.scanCandidates(cycle, pinned)
	if err != nil {
		log.L.WithError(err).Warn("cache accounting: failed to select eviction candidates")
		return false
	}
	i.noteEffectivePolicy(cycle)
	i.pending = cycle.Select(cand, need)
	return len(i.pending) > 0
}

// effectiveNamer is a Cycle that has just ranked the whole index and knows that
// what it did is not what its policy is called. Only 2q implements it, and only
// because a rebuilt index leaves it nothing to be scan-resistant with.
type effectiveNamer interface {
	effectiveName() string
}

// noteEffectivePolicy records what the cycle that has just run actually ranked
// by, which is what the eviction counters are labelled with and what Stats
// reports as the policy. It runs after scanCandidates, because that is what
// shows the cycle every entry in the index.
func (i *Index) noteEffectivePolicy(cycle Cycle) {
	name := i.policy.Name()
	if e, ok := cycle.(effectiveNamer); ok {
		name = e.effectiveName()
	}
	if name == i.effective {
		return
	}
	log.L.WithField("configured", i.policy.Name()).WithField("effective", name).
		Info("cache accounting: the effective eviction policy changed")
	i.effective = name
}

// pinnedSet copies the pins so that a scan of millions of index entries does
// not take the pin lock, which is on the cache data path, millions of times.
// The copy is only a filter: the authoritative check happens under the lock,
// immediately before the file is unlinked (see unlink).
func (i *Index) pinnedSet() map[string]struct{} {
	i.pinMu.Lock()
	defer i.pinMu.Unlock()
	if len(i.pins) == 0 {
		return nil
	}
	s := make(map[string]struct{}, len(i.pins))
	for k := range i.pins {
		s[k] = struct{}{}
	}
	return s
}

// scanTotals walks the index and sums it up per layer, so that a policy which
// divides the budget between layers has the denominator it needs.
func (i *Index) scanTotals(pinned map[string]struct{}) (Totals, error) {
	t := Totals{ByLayer: make(map[string]LayerTotals)}
	err := i.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketChunks)
		if b == nil {
			return errors.New("index buckets are missing")
		}
		return b.ForEach(func(k, v []byte) error {
			r, ok := decodeRecord(v)
			if !ok {
				return nil
			}
			if _, ok := pinned[string(k)]; ok {
				return nil
			}
			t.Bytes += r.size
			t.Count++
			if layer, ok := dirKeyOf(string(k)); ok {
				lt := t.ByLayer[layer]
				lt.Bytes += r.size
				lt.Count++
				t.ByLayer[layer] = lt
			}
			return nil
		})
	})
	return t, err
}

// candidate is an entry together with the order the policy gave it, so that
// Order is called once per chunk rather than once per comparison.
type candidate struct {
	Entry
	ord int64
}

// candHeap is a max-heap of candidates: the engine keeps the maxCandidates
// entries the policy most wants gone, which means repeatedly discarding the
// worst one it is holding.
type candHeap []candidate

func (h candHeap) Len() int      { return len(h) }
func (h candHeap) Swap(a, b int) { h[a], h[b] = h[b], h[a] }
func (h candHeap) Less(a, b int) bool {
	if h[a].ord != h[b].ord {
		return h[a].ord > h[b].ord
	}
	return h[a].Key > h[b].Key
}
func (h *candHeap) Push(x any) { *h = append(*h, x.(candidate)) }
func (h *candHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

// scanCandidates walks the index and returns, in eviction order, the entries
// the policy ranks highest, at most maxCandidates of them.
func (i *Index) scanCandidates(cycle Cycle, pinned map[string]struct{}) ([]Entry, error) {
	h := make(candHeap, 0, min(maxCandidates, 1024))
	err := i.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketChunks)
		if b == nil {
			return errors.New("index buckets are missing")
		}
		return b.ForEach(func(k, v []byte) error {
			r, ok := decodeRecord(v)
			if !ok {
				return nil
			}
			if _, ok := pinned[string(k)]; ok {
				return nil // I1: a pinned chunk is not a candidate
			}
			e := Entry{
				Key:        string(k), // bolt's key is only valid inside the transaction
				Size:       r.size,
				At:         r.at,
				AddedAt:    r.addedAt,
				FirstHitAt: r.firstHitAt,
				CacheType:  r.cacheType,
			}
			ord := cycle.Order(e)
			if ord == NeverEvict {
				return nil
			}
			c := candidate{Entry: e, ord: ord}
			if len(h) < maxCandidates {
				heap.Push(&h, c)
				return nil
			}
			if h[0].ord > ord || (h[0].ord == ord && h[0].Key > e.Key) {
				h[0] = c
				heap.Fix(&h, 0)
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(h, func(a, b int) bool {
		if h[a].ord != h[b].ord {
			return h[a].ord < h[b].ord
		}
		return h[a].Key < h[b].Key
	})
	out := make([]Entry, len(h))
	for n, c := range h {
		out[n] = c.Entry
	}
	return out, nil
}

// removeChunks unlinks the given chunks and takes them out of the index. It
// returns the bytes freed.
//
// The order is load-bearing: the file goes first, the index entry second, both
// index deletions of one batch in a single transaction. A crash in between
// leaves a dangling index entry, which the next read of that chunk corrects by
// missing and a rebuild scan corrects completely. The opposite order would
// leave a file nothing accounts for, which is the failure this component
// exists to stop.
func (i *Index) removeChunks(victims []Entry) int64 {
	if len(victims) == 0 {
		return 0
	}

	// The victim list may have been chosen several cycles ago, so drop
	// anything that has been read, replaced or removed since: evicting a
	// chunk that has just become hot is not what the policy asked for.
	i.evictBuf = i.evictBuf[:0]
	if err := i.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketChunks)
		if b == nil {
			return errors.New("index buckets are missing")
		}
		for _, e := range victims {
			r, ok := decodeRecord(b.Get([]byte(e.Key)))
			if !ok || r.at != e.At || r.addedAt != e.AddedAt {
				continue
			}
			i.evictBuf = append(i.evictBuf, e)
		}
		return nil
	}); err != nil {
		log.L.WithError(err).Warn("cache accounting: failed to re-read eviction candidates")
		return 0
	}

	// Filter in place: the write index never runs ahead of the read index.
	kept := 0
	for _, e := range i.evictBuf {
		if i.unlink(e) {
			i.evictBuf[kept] = e
			kept++
		}
	}
	unlinked := i.evictBuf[:kept]
	if len(unlinked) == 0 {
		return 0
	}

	var (
		deltas []aggDelta
		freed  int64
		count  int64
	)
	err := i.db.Update(func(tx *bolt.Tx) error {
		chunks := tx.Bucket(bucketChunks)
		if chunks == nil {
			return errors.New("index buckets are missing")
		}
		deltas, freed, count = deltas[:0], 0, 0
		for _, e := range unlinked {
			key := []byte(e.Key)
			r, ok := decodeRecord(chunks.Get(key))
			if !ok {
				continue
			}
			if err := chunks.Delete(key); err != nil {
				return err
			}
			deltas = append(deltas, aggDelta{r.cacheType, r.size, i.bucketOf(r.at), -1})
			k := EvictKey{Policy: i.effective, CacheType: r.cacheType}
			i.evicted[k] = EvictStats{
				Chunks: i.evicted[k].Chunks + 1,
				Bytes:  i.evicted[k].Bytes + r.size,
			}
			freed += r.size
			count++
		}
		return putInt64(tx.Bucket(bucketMeta), keyFlushed, time.Now().Unix())
	})
	if err != nil {
		// The files are gone but the index still lists them. That is
		// the same drift a crash here would leave, and it is corrected
		// the same way: by the next read missing, and by a rebuild.
		log.L.WithError(err).Warn("cache accounting: evicted chunks but failed to update the index")
		return 0
	}
	for _, d := range deltas {
		i.addAgg(d.cacheType, d.size, d.bucket, d.delta)
	}
	log.L.WithField("chunks", count).WithField("bytes", freed).
		WithField("policy", i.effective).Debug("cache accounting: evicted cached chunks")
	return freed
}

// unlink removes one cached chunk from disk, and reports whether the file is
// now gone.
//
// The pin lock is held across the check and the unlink so that a fetch which
// pins this key cannot slip in between them (I1). It is taken per victim
// rather than for the whole batch because Pin is on the cache data path: a
// concurrent cache write waits for one unlink, not for four thousand.
func (i *Index) unlink(e Entry) bool {
	p := filepath.Join(i.cfg.Root, filepath.FromSlash(e.Key))

	i.pinMu.Lock()
	pinned := i.pins[e.Key] > 0
	var err error
	if !pinned {
		err = os.Remove(p)
	}
	i.pinMu.Unlock()

	if pinned {
		return false
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		// Anything other than "it was already gone" leaves a file we
		// cannot account for having removed, so the index keeps it.
		log.L.WithError(err).WithField("path", p).
			Warn("cache accounting: failed to evict a cached chunk")
		return false
	}
	// A chunk that had already vanished is not an error: the file is gone,
	// which is what was wanted, and the index is now being corrected.
	return true
}
