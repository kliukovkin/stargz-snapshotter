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

package cachemetrics

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/containerd/stargz-snapshotter/cache/accounting"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func TestErrnoLabel(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "a_full_cache_volume_is_reported_as_such",
			err:  fmt.Errorf("failed to commit cache: %w", syscall.ENOSPC),
			want: "ENOSPC",
		},
		{
			name: "an_unwrapped_errno",
			err:  syscall.EIO,
			want: "EIO",
		},
		{
			name: "an_errno_outside_the_reported_set_stays_low_cardinality",
			err:  syscall.Errno(0x7fff),
			want: "other",
		},
		{
			name: "an_error_carrying_no_errno",
			err:  fmt.Errorf("unexpected status code 503"),
			want: "none",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ErrnoLabel(tt.err); got != tt.want {
				t.Errorf("got %q; want %q", got, tt.want)
			}
		})
	}
}

func TestAgeHistogram(t *testing.T) {
	// Last access is recorded per bucket, so an age that is a whole number
	// of buckets is reproduced exactly. "now" is placed on a bucket
	// boundary and the ages below are whole buckets, so that the expected
	// sum is exact rather than rounded up by up to one bucket.
	const bucketSec = 60
	now := int64(16667 * bucketSec)

	tests := []struct {
		name string
		// ages of the cached chunks, in seconds before now
		ages []int64
		// wantLE is the expected cumulative count at each bound that is
		// checked; bounds not listed are not checked.
		wantLE map[float64]uint64
	}{
		{
			name:   "no_chunks",
			ages:   nil,
			wantLE: map[float64]uint64{60: 0, 2592000: 0},
		},
		{
			name: "chunks_land_in_every_bound_at_or_above_their_age",
			ages: []int64{0, 600, 7200},
			wantLE: map[float64]uint64{
				60:      1, // the fresh one
				300:     1,
				900:     2, // + the ten minute old one
				3600:    2,
				21600:   3, // + the two hour old one
				2592000: 3,
			},
		},
		{
			name: "a_chunk_older_than_the_last_bound_is_counted_only_in_the_total",
			ages: []int64{60 * 60 * 24 * 60},
			wantLE: map[float64]uint64{
				2592000: 0,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			access := map[int64]int64{}
			var wantSum float64
			for _, age := range tt.ages {
				access[(now-age)/bucketSec]++
				wantSum += float64(age)
			}
			count, sum, buckets := ageHistogram(access, now, bucketSec)
			if count != uint64(len(tt.ages)) {
				t.Errorf("got %d chunks in the histogram; want %d", count, len(tt.ages))
			}
			if sum != wantSum {
				t.Errorf("got age sum %v; want %v", sum, wantSum)
			}
			for le, want := range tt.wantLE {
				if got := buckets[le]; got != want {
					t.Errorf("bucket le=%v: got %d; want %d", le, got, want)
				}
			}
		})
	}
}

func TestCollector(t *testing.T) {
	stats := accounting.Stats{
		ByType: map[accounting.CacheType]accounting.TypeStats{
			accounting.CacheTypeHTTP: {Bytes: 4096, Count: 2, AgeBuckets: map[int64]int64{100: 2}},
			accounting.CacheTypeFS:   {Bytes: 1024, Count: 1, AgeBuckets: map[int64]int64{100: 1}},
		},
		AccessBucket: time.Minute,
		Rebuilds:     3,
		Dropped:      7,
		Pinned:       1,
		Rebuilding:   true,
		Budget:       10240,
		Pressure:     5120,
		Policy:       "2q",
		Evicted: map[accounting.EvictKey]accounting.EvictStats{
			{Policy: "2q", CacheType: accounting.CacheTypeHTTP}: {Chunks: 5, Bytes: 500},
			{Policy: "2q", CacheType: accounting.CacheTypeFS}:   {Chunks: 2, Bytes: 200},
		},
	}
	// Pin "now" to the top of the last access bucket, so every chunk is
	// exactly zero seconds old and the histogram is deterministic.
	now := time.Unix(100*60, 0)

	c := newTestCollector(func() accounting.Stats { return stats }, func() time.Time { return now })
	reg := prometheus.NewPedanticRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatalf("failed to register collector: %v", err)
	}

	got := gather(t, reg)

	for name, want := range map[string]float64{
		`stargz_cache_bytes_used{cache_type="httpcache"}`:  4096,
		`stargz_cache_bytes_used{cache_type="fscache"}`:    1024,
		`stargz_cache_chunk_count{cache_type="httpcache"}`: 2,
		`stargz_cache_chunk_count{cache_type="fscache"}`:   1,
		"stargz_cache_index_rebuilds_total":                3,
		"stargz_cache_index_dropped_events_total":          7,
		"stargz_cache_index_rebuild_in_progress":           1,
		"stargz_cache_pinned_chunks":                       1,

		`stargz_fs_cache_evictions_total{cache_type="httpcache",policy="2q"}`:     5,
		`stargz_fs_cache_evictions_total{cache_type="fscache",policy="2q"}`:       2,
		`stargz_fs_cache_evicted_bytes_total{cache_type="httpcache",policy="2q"}`: 500,
		`stargz_fs_cache_evicted_bytes_total{cache_type="fscache",policy="2q"}`:   200,
		"stargz_fs_cache_budget_bytes":                                            10240,
		// 4096 + 1024 bytes held against a 10240 byte budget.
		"stargz_fs_cache_occupancy_ratio": 0.5,
	} {
		if v, ok := got[name]; !ok {
			t.Errorf("%s was not exported", name)
		} else if v != want {
			t.Errorf("%s: got %v; want %v", name, v, want)
		}
	}

	// Every chunk was last accessed at the instant "now" falls on, so the
	// whole population must sit in the first age bucket.
	for _, cacheType := range []string{"httpcache", "fscache"} {
		h := gatherHistogram(t, reg, "stargz_cache_chunk_age_seconds", cacheType)
		if h == nil {
			t.Fatalf("no chunk age histogram for %s", cacheType)
		}
		want := uint64(stats.ByType[map[string]accounting.CacheType{
			"httpcache": accounting.CacheTypeHTTP,
			"fscache":   accounting.CacheTypeFS,
		}[cacheType]].Count)
		if h.GetSampleCount() != want {
			t.Errorf("%s: histogram counts %d chunks; want %d", cacheType, h.GetSampleCount(), want)
		}
		if h.GetSampleSum() != 0 {
			t.Errorf("%s: histogram sums ages to %v; want 0", cacheType, h.GetSampleSum())
		}
		if b := h.GetBucket(); len(b) == 0 || b[0].GetCumulativeCount() != want {
			t.Errorf("%s: first age bucket holds %v; want all %d chunks", cacheType, b, want)
		}
	}
}

// gather flattens the registry into "name{labels}" -> value for the simple
// gauge and counter assertions above.
func gather(t *testing.T, g prometheus.Gatherer) map[string]float64 {
	t.Helper()
	families, err := g.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}
	out := map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			var v float64
			switch {
			case m.GetGauge() != nil:
				v = m.GetGauge().GetValue()
			case m.GetCounter() != nil:
				v = m.GetCounter().GetValue()
			default:
				continue
			}
			name := f.GetName()
			if labels := m.GetLabel(); len(labels) > 0 {
				pairs := make([]string, 0, len(labels))
				for _, l := range labels {
					pairs = append(pairs, fmt.Sprintf("%s=%q", l.GetName(), l.GetValue()))
				}
				name = fmt.Sprintf("%s{%s}", name, strings.Join(pairs, ","))
			}
			out[name] = v
		}
	}
	return out
}

func gatherHistogram(t *testing.T, g prometheus.Gatherer, name, cacheType string) *dto.Histogram {
	t.Helper()
	families, err := g.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "cache_type" && l.GetValue() == cacheType {
					return m.GetHistogram()
				}
			}
		}
	}
	return nil
}

func TestSkipReason(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"nothing was skipped", nil, "none"},
		{"out of space", syscall.ENOSPC, "enospc"},
		{
			name: "out of space, wrapped the way the cache reports it",
			err:  fmt.Errorf("failed to commit chunk: %w", &os.PathError{Op: "rename", Path: "/x", Err: syscall.ENOSPC}),
			want: "enospc",
		},
		{"over quota", syscall.EDQUOT, "edquot"},
		{"some other errno", syscall.EIO, "other"},
		{"not an errno at all", errors.New("broken"), "other"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := SkipReason(tt.err); got != tt.want {
				t.Errorf("SkipReason(%v) = %q; want %q", tt.err, got, tt.want)
			}
		})
	}
}

// TestCollectorWithoutABudget covers the default configuration: an unbounded
// cache has no occupancy ratio, and reporting one anyway would make any alert
// written against it silently wrong on every node that never set a budget.
func TestCollectorWithoutABudget(t *testing.T) {
	stats := accounting.Stats{
		ByType: map[accounting.CacheType]accounting.TypeStats{
			accounting.CacheTypeHTTP: {Bytes: 4096, Count: 2},
		},
		AccessBucket: time.Minute,
		Policy:       "lru",
		// As a real index reports it before anything has been evicted:
		// the counters exist at zero so that the policy label is
		// readable on a healthy node.
		Evicted: map[accounting.EvictKey]accounting.EvictStats{
			{Policy: "lru", CacheType: accounting.CacheTypeHTTP}: {},
		},
	}
	c := newTestCollector(func() accounting.Stats { return stats }, time.Now)
	reg := prometheus.NewPedanticRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatalf("failed to register collector: %v", err)
	}
	got := gather(t, reg)

	if v, ok := got["stargz_fs_cache_budget_bytes"]; !ok || v != 0 {
		t.Errorf("stargz_fs_cache_budget_bytes: got %v, present=%v; want 0", v, ok)
	}
	if _, ok := got["stargz_fs_cache_occupancy_ratio"]; ok {
		t.Error("stargz_fs_cache_occupancy_ratio was exported for an unbounded cache")
	}
	for _, name := range []string{
		`stargz_fs_cache_evictions_total{cache_type="httpcache",policy="lru"}`,
		`stargz_fs_cache_evicted_bytes_total{cache_type="httpcache",policy="lru"}`,
	} {
		if v, ok := got[name]; !ok {
			t.Errorf("%s was not exported", name)
		} else if v != 0 {
			t.Errorf("%s: got %v; want 0", name, v)
		}
	}
}

// TestRegisterReadPathExportsTheReadPathCounters pins the names of the two
// counters that are exported whether or not accounting is enabled, since an
// alert rule is written against the name rather than against the variable.
func TestRegisterReadPathExportsTheReadPathCounters(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	for _, c := range []prometheus.Collector{blobFetchErrors, cacheWritesSkipped} {
		if err := reg.Register(c); err != nil {
			t.Fatalf("failed to register: %v", err)
		}
	}
	IncCacheWriteSkipped(syscall.ENOSPC)
	IncBlobFetchError(syscall.EIO)

	got := gather(t, reg)
	for _, name := range []string{
		`stargz_fs_cache_writes_skipped_total{reason="enospc"}`,
		`stargz_fs_blob_fetch_errors_total{errno="EIO"}`,
	} {
		if v, ok := got[name]; !ok {
			t.Errorf("%s was not exported", name)
		} else if v < 1 {
			t.Errorf("%s: got %v; want at least 1", name, v)
		}
	}
}

// newTestCollector builds a collector bound to one stats function. Production
// code goes through Register, which rebinds the single registered collector;
// the tests want an isolated one per registry.
func newTestCollector(stats func() accounting.Stats, now func() time.Time) *collector {
	c := &collector{now: now}
	c.stats.Store(&stats)
	return c
}

// TestRegisterRebindsToTheCurrentIndex is the regression test for
// RUN-REPORT-v5 F12.
//
// With [fuse_manager] enabled, the snapshotter re-Inits the manager on every
// restart and the manager builds a fresh filesystem, and therefore a fresh
// accounting index, from the config that reconnect carried. Register used to
// bind the collector to the first index the process ever built and ignore every
// later one, because the registration was wrapped in a sync.Once and the stats
// function was captured inside it. The visible symptom on the rig was an
// eviction counter still labelled with the OLD policy after the operator had
// changed it, restarted, and seen the unit come back healthy.
func TestRegisterRebindsToTheCurrentIndex(t *testing.T) {
	first := accounting.Stats{
		ByType:  map[accounting.CacheType]accounting.TypeStats{accounting.CacheTypeHTTP: {Bytes: 111}},
		Budget:  1000,
		Policy:  "lru",
		Evicted: map[accounting.EvictKey]accounting.EvictStats{{Policy: "lru", CacheType: accounting.CacheTypeHTTP}: {Chunks: 7, Bytes: 70}},
	}
	second := accounting.Stats{
		ByType:  map[accounting.CacheType]accounting.TypeStats{accounting.CacheTypeHTTP: {Bytes: 222}},
		Budget:  2000,
		Policy:  "2q",
		Evicted: map[accounting.EvictKey]accounting.EvictStats{{Policy: "2q", CacheType: accounting.CacheTypeHTTP}: {Chunks: 9, Bytes: 90}},
	}

	// Stand in for the process-wide collector without touching the default
	// registry, which other tests in this package also use.
	c := &collector{now: time.Now}
	reg := prometheus.NewPedanticRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatalf("failed to register: %v", err)
	}

	bind := func(s accounting.Stats) { f := func() accounting.Stats { return s }; c.stats.Store(&f) }

	bind(first)
	got := gather(t, reg)
	if v := got[`stargz_fs_cache_evictions_total{cache_type="httpcache",policy="lru"}`]; v != 7 {
		t.Fatalf("first index: got %v evictions under policy=lru; want 7", v)
	}
	if v := got["stargz_fs_cache_budget_bytes"]; v != 1000 {
		t.Fatalf("first index: budget %v; want 1000", v)
	}

	// The manager rebuilds the filesystem; a new index takes over.
	bind(second)
	got = gather(t, reg)
	if v, ok := got[`stargz_fs_cache_evictions_total{cache_type="httpcache",policy="2q"}`]; !ok || v != 9 {
		t.Errorf("after rebind: policy=2q evictions %v (present=%v); want 9", v, ok)
	}
	if _, stale := got[`stargz_fs_cache_evictions_total{cache_type="httpcache",policy="lru"}`]; stale {
		t.Error("after rebind: the superseded index's policy label is still being exported")
	}
	if v := got["stargz_fs_cache_budget_bytes"]; v != 2000 {
		t.Errorf("after rebind: budget %v; want 2000", v)
	}
}

// TestRegisterIsIdempotentOnTheDefaultRegistry guards the other half: Register
// may be called repeatedly in one process (once per manager Init) and must not
// panic on a duplicate Prometheus registration.
func TestRegisterIsIdempotentOnTheDefaultRegistry(t *testing.T) {
	for i := 0; i < 3; i++ {
		i := i
		Register(func() accounting.Stats { return accounting.Stats{Policy: "lru", Budget: int64(i)} })
	}
	if got := theCollector.statsFunc()().Budget; got != 2 {
		t.Errorf("the collector reports budget %d; want 2, the last binding", got)
	}
}

// TestIndexLockLostIsExportedAtZero is the F3 regression on the metrics side.
// The counter is reported precisely when there is no accounting index, so every
// other series in this package is silent in exactly the case it describes. A
// CounterVec would have exported nothing at all until the first occurrence,
// which is the opposite of what an alert rule needs; a plain counter reads zero
// on a healthy node and is therefore a series you can write a rule against.
func TestIndexLockLostIsExportedAtZero(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	c := prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: namespace, Subsystem: subsystem,
		Name: "index_lock_lost_total", Help: indexLockLostHelp,
	})
	if err := reg.Register(c); err != nil {
		t.Fatalf("failed to register: %v", err)
	}

	got := gather(t, reg)
	if v, ok := got["stargz_cache_index_lock_lost_total"]; !ok {
		t.Fatal("stargz_cache_index_lock_lost_total was not exported on a healthy node")
	} else if v != 0 {
		t.Errorf("stargz_cache_index_lock_lost_total: got %v; want 0", v)
	}

	c.Inc()
	if v := gather(t, reg)["stargz_cache_index_lock_lost_total"]; v != 1 {
		t.Errorf("after one lost race: got %v; want 1", v)
	}
}

// TestIncIndexLockLostReachesTheRegisteredCounter checks the wiring the layer
// package actually calls, rather than only the shape of the counter.
func TestIncIndexLockLostReachesTheRegisteredCounter(t *testing.T) {
	before := counterValue(t, indexLockLost)
	IncIndexLockLost()
	if after := counterValue(t, indexLockLost); after != before+1 {
		t.Errorf("IncIndexLockLost moved the counter from %v to %v; want +1", before, after)
	}
}

// TestRegisterReadPathExportsTheIndexLockCounter goes through the function the
// snapshotter actually calls, onto the registry it actually serves. A counter
// that is incremented but never registered is a metric that does not exist, and
// this one describes the case where nothing else in this package reports at all.
func TestRegisterReadPathExportsTheIndexLockCounter(t *testing.T) {
	RegisterReadPath()

	got := gather(t, prometheus.DefaultGatherer)
	if _, ok := got["stargz_cache_index_lock_lost_total"]; !ok {
		t.Error("RegisterReadPath did not expose stargz_cache_index_lock_lost_total")
	}
}

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatalf("failed to read the counter: %v", err)
	}
	return m.GetCounter().GetValue()
}

// TestEvictionCountersAreReportedPerEffectivePolicy. The effective policy can
// change under a running process - a rebuilt index leaves 2q nothing to protect,
// so it ranks as lru until something is read twice - and each name has to carry
// its own cumulative counter. One running total wearing whichever label is
// current would look like a reset to anything computing a rate over it.
func TestEvictionCountersAreReportedPerEffectivePolicy(t *testing.T) {
	stats := accounting.Stats{
		ByType:       map[accounting.CacheType]accounting.TypeStats{accounting.CacheTypeHTTP: {Bytes: 4096, Count: 2}},
		AccessBucket: time.Minute,
		Budget:       10240,
		Policy:       "2q",
		Evicted: map[accounting.EvictKey]accounting.EvictStats{
			{Policy: "2q-unpromoted", CacheType: accounting.CacheTypeHTTP}: {Chunks: 11, Bytes: 1100},
			{Policy: "2q", CacheType: accounting.CacheTypeHTTP}:            {Chunks: 4, Bytes: 400},
		},
	}
	c := newTestCollector(func() accounting.Stats { return stats }, time.Now)
	reg := prometheus.NewPedanticRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatalf("failed to register collector: %v", err)
	}
	got := gather(t, reg)

	for name, want := range map[string]float64{
		`stargz_fs_cache_evictions_total{cache_type="httpcache",policy="2q-unpromoted"}`:     11,
		`stargz_fs_cache_evicted_bytes_total{cache_type="httpcache",policy="2q-unpromoted"}`: 1100,
		`stargz_fs_cache_evictions_total{cache_type="httpcache",policy="2q"}`:                4,
		`stargz_fs_cache_evicted_bytes_total{cache_type="httpcache",policy="2q"}`:            400,
	} {
		if v, ok := got[name]; !ok {
			t.Errorf("%s was not exported", name)
		} else if v != want {
			t.Errorf("%s: got %v; want %v", name, v, want)
		}
	}
}
