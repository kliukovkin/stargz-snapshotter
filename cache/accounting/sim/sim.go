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

package sim

import (
	"fmt"
	"sort"
	"time"

	"github.com/containerd/stargz-snapshotter/cache/accounting"
)

// Config is a simulated node's cache configuration. The budget fields mean
// exactly what they mean in [cache_accounting.budget].
type Config struct {
	Budget accounting.BudgetConfig

	// AccessBucket is the granularity at which the index records last
	// access, and therefore also the resolution below which repeat reads
	// of one chunk are invisible to a policy. Default is one minute, which
	// is what the index uses.
	AccessBucket time.Duration
}

func (c *Config) fillDefaults() {
	if c.AccessBucket <= 0 {
		c.AccessBucket = time.Minute
	}
}

// LayerResult is what happened to one cache directory.
type LayerResult struct {
	Hits          int64
	Misses        int64
	EvictedChunks int64
	EvictedBytes  int64
	FinalBytes    int64
}

// Result is the outcome of one replay.
type Result struct {
	Policy string

	Events int
	Hits   int64
	Misses int64

	// BytesFetched is what had to come from the registry: every miss, plus
	// every chunk admitted by an explicit add.
	BytesFetched int64

	Evictions    int64
	EvictedBytes int64
	FinalBytes   int64
	PeakBytes    int64

	ByLayer map[string]LayerResult
}

// HitRate is the fraction of reads served from the cache.
func (r Result) HitRate() float64 {
	if n := r.Hits + r.Misses; n > 0 {
		return float64(r.Hits) / float64(n)
	}
	return 0
}

// LayerHitRate is the fraction of reads of one cache directory served from the
// cache. It is the number the sweep scenario turns on: two policies can agree
// on the total hit rate and disagree completely about whose hits they are.
func (r Result) LayerHitRate(layer string) float64 {
	l := r.ByLayer[layer]
	if n := l.Hits + l.Misses; n > 0 {
		return float64(l.Hits) / float64(n)
	}
	return 0
}

func (r Result) String() string {
	return fmt.Sprintf("policy=%s hits=%d misses=%d hit_rate=%.3f fetched=%d evicted=%d chunks/%d bytes final=%d peak=%d",
		r.Policy, r.Hits, r.Misses, r.HitRate(), r.BytesFetched, r.Evictions, r.EvictedBytes, r.FinalBytes, r.PeakBytes)
}

// Run replays a trace against one policy and reports what the cache did.
func Run(cfg Config, events []Event) Result {
	cfg.fillDefaults()
	cfg.Budget.FillDefaults()

	s := &sim{
		cfg:        cfg,
		policy:     accounting.NewPolicy(cfg.Budget),
		bucketSecs: int64(cfg.AccessBucket / time.Second),
		entries:    make(map[string]accounting.Entry),
		lastSeen:   make(map[string]int64),
		byLayer:    make(map[string]LayerResult),
	}
	if s.bucketSecs <= 0 {
		s.bucketSecs = 1
	}

	for _, e := range events {
		s.apply(e)
	}

	res := Result{
		Policy:       s.policy.Name(),
		Events:       len(events),
		Hits:         s.hits,
		Misses:       s.misses,
		BytesFetched: s.fetched,
		Evictions:    s.evictions,
		EvictedBytes: s.evictedBytes,
		FinalBytes:   s.used,
		PeakBytes:    s.peak,
		ByLayer:      s.byLayer,
	}
	for key, e := range s.entries {
		layer := layerOf(key)
		l := res.ByLayer[layer]
		l.FinalBytes += e.Size
		res.ByLayer[layer] = l
	}
	return res
}

type sim struct {
	cfg        Config
	policy     accounting.Policy
	bucketSecs int64

	entries map[string]accounting.Entry
	// lastSeen is the access bucket in which each chunk was last reported
	// to the index. It reproduces the repeat-access filter: a second read
	// inside one bucket never reaches the index, so a policy cannot see it.
	lastSeen map[string]int64

	used, peak              int64
	hits, misses, fetched   int64
	evictions, evictedBytes int64
	byLayer                 map[string]LayerResult
}

func (s *sim) bucketOf(at int64) int64 { return at / s.bucketSecs }

func layerOf(key string) string {
	return accounting.Entry{Key: key}.Layer()
}

func (s *sim) note(layer string, f func(*LayerResult)) {
	l := s.byLayer[layer]
	f(&l)
	s.byLayer[layer] = l
}

func (s *sim) apply(e Event) {
	layer := layerOf(e.Key)
	switch e.Op {
	case OpGet:
		if cur, ok := s.entries[e.Key]; ok {
			s.hits++
			s.note(layer, func(l *LayerResult) { l.Hits++ })
			s.touch(cur, e.At)
			return
		}
		s.misses++
		s.note(layer, func(l *LayerResult) { l.Misses++ })
		size := e.Size
		if size == 0 {
			// A get for a chunk we have never seen and whose size
			// the trace does not give: nothing to admit.
			return
		}
		s.add(e.Key, size, e.At)
	case OpAdd:
		s.add(e.Key, e.Size, e.At)
	}
}

// touch records a read, subject to the same filter the index applies: a repeat
// read inside one last-access bucket cannot change anything the index holds, so
// it is dropped before the index ever sees it.
func (s *sim) touch(cur accounting.Entry, at int64) {
	bucket := s.bucketOf(at)
	if s.lastSeen[cur.Key] == bucket {
		return
	}
	s.lastSeen[cur.Key] = bucket
	cur.At = at
	if cur.FirstHitAt == 0 && at > cur.AddedAt {
		cur.FirstHitAt = at
	}
	s.entries[cur.Key] = cur
}

// add admits a chunk, which is what happens after a miss has been fetched.
func (s *sim) add(key string, size, at int64) {
	s.fetched += size
	if old, ok := s.entries[key]; ok {
		s.used -= old.Size
	}
	s.entries[key] = accounting.Entry{
		Key:       key,
		Size:      size,
		At:        at,
		AddedAt:   at,
		CacheType: accounting.CacheTypeHTTP,
	}
	s.lastSeen[key] = s.bucketOf(at)
	s.used += size
	if s.used > s.peak {
		s.peak = s.used
	}
	if s.cfg.Budget.Bytes > 0 && s.used > s.cfg.Budget.HighBytes() {
		s.evict(s.cfg.Budget.LowBytes())
	}
}

// evict is the engine's cycle without its bounds: the simulator ranks every
// entry rather than the best few thousand, and keeps going until it reaches the
// low watermark, because the point of a simulation is the policy's decisions
// rather than the engine's pacing.
func (s *sim) evict(target int64) {
	for s.used > target {
		tot := accounting.Totals{
			Bytes:   s.used,
			Count:   int64(len(s.entries)),
			ByLayer: make(map[string]accounting.LayerTotals, len(s.byLayer)),
			Target:  target,
		}
		for key, e := range s.entries {
			l := tot.ByLayer[layerOf(key)]
			l.Bytes += e.Size
			l.Count++
			tot.ByLayer[layerOf(key)] = l
		}

		cycle := s.policy.Start(tot)
		type ranked struct {
			e   accounting.Entry
			ord int64
		}
		cand := make([]ranked, 0, len(s.entries))
		for _, e := range s.entries {
			if ord := cycle.Order(e); ord != accounting.NeverEvict {
				cand = append(cand, ranked{e, ord})
			}
		}
		sort.Slice(cand, func(a, b int) bool {
			if cand[a].ord != cand[b].ord {
				return cand[a].ord < cand[b].ord
			}
			return cand[a].e.Key < cand[b].e.Key
		})
		flat := make([]accounting.Entry, len(cand))
		for n, c := range cand {
			flat[n] = c.e
		}

		victims := cycle.Select(flat, s.used-target)
		if len(victims) == 0 {
			// The policy refuses to give up anything more. That is
			// a legitimate answer - the engine stops too - and it
			// shows up as an occupancy above the low watermark.
			return
		}
		for _, v := range victims {
			delete(s.entries, v.Key)
			delete(s.lastSeen, v.Key)
			s.used -= v.Size
			s.evictions++
			s.evictedBytes += v.Size
			layer := layerOf(v.Key)
			s.note(layer, func(l *LayerResult) {
				l.EvictedChunks++
				l.EvictedBytes += v.Size
			})
		}
	}
}
