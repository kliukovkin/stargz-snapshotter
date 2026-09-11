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

// Package cachemetrics exposes the blob cache occupancy tracked by the
// accounting index, plus a count of blob fetch failures broken down by errno.
package cachemetrics

import (
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/containerd/stargz-snapshotter/cache/accounting"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

const (
	namespace = "stargz"
	subsystem = "cache"

	// fsSubsystem is the subsystem the filesystem metrics use. The blob
	// fetch error counter below belongs with those rather than with cache
	// occupancy: it counts failed reads, not what the cache holds.
	fsSubsystem = "fs"
)

// ageBuckets are the upper bounds, in seconds, of the chunk age histogram:
// a minute, five minutes, a quarter hour, an hour, six hours, a day, three
// days, a week, a month.
var ageBuckets = []float64{60, 300, 900, 3600, 21600, 86400, 259200, 604800, 2592000}

var (
	bytesUsedDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "bytes_used"),
		"Total size in bytes of the chunks currently held by the on-disk blob cache, as accounted by the index.",
		[]string{"cache_type"}, nil)

	chunkCountDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "chunk_count"),
		"Number of chunks currently held by the on-disk blob cache, as accounted by the index.",
		[]string{"cache_type"}, nil)

	chunkAgeDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "chunk_age_seconds"),
		"Time since the last observed access to each cached chunk. Recency is taken from the index, not from file atime.",
		[]string{"cache_type"}, nil)

	rebuildsDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "index_rebuilds_total"),
		"Number of times the accounting index has been rebuilt by scanning the cache tree.",
		nil, nil)

	droppedDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "index_dropped_events_total"),
		"Number of cache updates discarded because the accounting queue was full. Non-zero means the reported occupancy understates the truth until the next rebuild.",
		nil, nil)

	rebuildingDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "index_rebuild_in_progress"),
		"1 while the accounting index is being loaded or rebuilt, when the reported occupancy is still incomplete.",
		nil, nil)

	pinnedDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "pinned_chunks"),
		"Number of cache chunks currently held by an in-flight fetch.",
		nil, nil)

	// The eviction metrics carry the fs subsystem, like the read-path
	// counters above: they describe what the snapshotter is doing to the
	// cache rather than what the cache holds.
	evictionsDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, fsSubsystem, "cache_evictions_total"),
		"Number of chunks removed from the on-disk blob cache to stay inside its byte budget.",
		[]string{"policy", "cache_type"}, nil)

	evictedBytesDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, fsSubsystem, "cache_evicted_bytes_total"),
		"Total size in bytes of the chunks removed from the on-disk blob cache to stay inside its byte budget.",
		[]string{"policy", "cache_type"}, nil)

	budgetDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, fsSubsystem, "cache_budget_bytes"),
		"Configured byte budget across both on-disk cache trees. Zero means the cache is unbounded and nothing is ever evicted.",
		nil, nil)

	occupancyDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, fsSubsystem, "cache_occupancy_ratio"),
		"Cache occupancy as a fraction of the byte budget, measured the way eviction measures it. Not reported when the cache is unbounded.",
		nil, nil)

	// The number the budget is actually enforced against. It is reported
	// separately from stargz_cache_bytes_used because the two can disagree,
	// and the disagreement is the interesting part: bytes_used is what the
	// index has managed to account for, pressure is what the filesystem
	// says is there. A persistent gap means the accounting queue is
	// dropping updates faster than they can be committed.
	pressureDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, fsSubsystem, "cache_pressure_bytes"),
		"Cache occupancy the byte budget is enforced against: the larger of the index total plus a conservative price for dropped updates, and the filesystem's own measurement.",
		nil, nil)
)

// blobFetchErrors counts blob fetch failures. The errno label is drawn from a
// fixed set so that a storm of failures cannot blow up metric cardinality.
var blobFetchErrors = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Namespace: namespace,
		Subsystem: fsSubsystem,
		Name:      "blob_fetch_errors_total",
		Help:      "Number of failed blob reads, broken down by the errno the failure carried.",
	},
	[]string{"errno"},
)

// cacheWritesSkipped counts chunks that were fetched and served to the reader
// but not cached, so that a node degrading into an uncached read path is
// visible rather than silent.
var cacheWritesSkipped = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Namespace: namespace,
		Subsystem: fsSubsystem,
		Name:      "cache_writes_skipped_total",
		Help:      "Number of fetched chunks served to the reader without being cached, by the reason caching was skipped.",
	},
	[]string{"reason"},
)

// indexLockLost counts the times this process found the accounting index held
// by another one and gave up on it.
//
// It is a counter rather than a log line alone because of what it implies: the
// process that lost the race is running without accounting, so every other
// metric in this package is silent for it, and the loudest possible signal is a
// series that only exists when something is wrong. Spike v5 (F3) saw the race
// twice without either occurrence being visible anywhere.
var indexLockLost = prometheus.NewCounter(
	prometheus.CounterOpts{
		Namespace: namespace,
		Subsystem: subsystem,
		Name:      "index_lock_lost_total",
		Help:      indexLockLostHelp,
	},
)

const indexLockLostHelp = "Number of times the cache accounting index could not be opened because another process holds it. Non-zero means this process is running without accounting or eviction."

// IncIndexLockLost records that the accounting index was already held.
func IncIndexLockLost() { indexLockLost.Inc() }

// indexLockRetry counts attempts to open the index that had to be retried
// because another process still held it. Distinct from indexLockLost, which
// counts giving up: a retry that succeeded left accounting working, so the two
// call for different responses and must not share a series.
var indexLockRetry = prometheus.NewCounter(
	prometheus.CounterOpts{
		Namespace: namespace,
		Subsystem: subsystem,
		Name:      "index_lock_retry_total",
		Help:      "Number of retried attempts to open the cache accounting index because another process held it. Non-zero means index handover is racing, even where it eventually succeeded.",
	},
)

// IncIndexLockRetry records one retried attempt at opening the index.
func IncIndexLockRetry() { indexLockRetry.Inc() }

// IndexLockLostForTest reads the counter back. It exists so that the layer
// package, which is what decides to increment it, can test that it does.
func IndexLockLostForTest() float64 {
	var m dto.Metric
	if err := indexLockLost.Write(&m); err != nil {
		return -1
	}
	return m.GetCounter().GetValue()
}

// SkipReason classifies why a chunk could not be cached. The label set is
// fixed so that a storm of failures cannot blow up metric cardinality.
func SkipReason(err error) string {
	switch {
	case err == nil:
		return "none"
	case errors.Is(err, syscall.ENOSPC):
		return "enospc"
	case errors.Is(err, syscall.EDQUOT):
		return "edquot"
	}
	return "other"
}

// IncCacheWriteSkipped records that a fetched chunk was served without being
// cached. It is safe to call whether or not the metrics have been registered.
func IncCacheWriteSkipped(err error) {
	cacheWritesSkipped.WithLabelValues(SkipReason(err)).Inc()
}

// errnoNames is the set of errnos reported under their own label. Anything
// else is reported as "other", and an error carrying no errno as "none".
var errnoNames = map[syscall.Errno]string{
	syscall.EACCES:       "EACCES",
	syscall.EAGAIN:       "EAGAIN",
	syscall.EBADF:        "EBADF",
	syscall.ECONNREFUSED: "ECONNREFUSED",
	syscall.ECONNRESET:   "ECONNRESET",
	syscall.EDQUOT:       "EDQUOT",
	syscall.EHOSTUNREACH: "EHOSTUNREACH",
	syscall.EIO:          "EIO",
	syscall.EMFILE:       "EMFILE",
	syscall.ENETUNREACH:  "ENETUNREACH",
	syscall.ENFILE:       "ENFILE",
	syscall.ENOENT:       "ENOENT",
	syscall.ENOSPC:       "ENOSPC",
	syscall.EPIPE:        "EPIPE",
	syscall.EROFS:        "EROFS",
	syscall.ESTALE:       "ESTALE",
	syscall.ETIMEDOUT:    "ETIMEDOUT",
}

// ErrnoLabel returns the label used for the given error.
func ErrnoLabel(err error) string {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return "none"
	}
	if name, ok := errnoNames[errno]; ok {
		return name
	}
	return "other"
}

// IncBlobFetchError records a failed blob read. It is safe to call whether or
// not the metrics have been registered; an unregistered counter is simply not
// exported.
func IncBlobFetchError(err error) {
	if err == nil {
		return
	}
	blobFetchErrors.WithLabelValues(ErrnoLabel(err)).Inc()
}

// collector exports the accounting index as Prometheus metrics. The index
// keeps its aggregates up to date as the cache changes, so a scrape reads
// them rather than walking the cache tree or the index.
//
// stats is swappable because the index it reads is not permanent. With
// [fuse_manager] enabled the snapshotter re-Inits the manager on every restart,
// and the manager builds a fresh filesystem - and therefore a fresh accounting
// index - each time. Binding the collector to the first index the process ever
// built, which is what a plain closure captured under a sync.Once did, made
// every later index invisible: occupancy, the eviction counters and the policy
// label all went on reporting the state of an index that had been superseded.
// See RUN-REPORT-v5 F12.
type collector struct {
	stats atomic.Pointer[func() accounting.Stats]
	now   func() time.Time
}

func (c *collector) statsFunc() func() accounting.Stats {
	if f := c.stats.Load(); f != nil {
		return *f
	}
	return func() accounting.Stats { return accounting.Stats{} }
}

func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- bytesUsedDesc
	ch <- chunkCountDesc
	ch <- chunkAgeDesc
	ch <- rebuildsDesc
	ch <- droppedDesc
	ch <- rebuildingDesc
	ch <- pinnedDesc
	ch <- evictionsDesc
	ch <- evictedBytesDesc
	ch <- budgetDesc
	ch <- occupancyDesc
	ch <- pressureDesc
}

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	s := c.statsFunc()()
	now := c.now().Unix()
	bucketSec := int64(s.AccessBucket / time.Second)
	if bucketSec <= 0 {
		bucketSec = 1
	}

	var used int64
	for _, t := range accounting.CacheTypes() {
		ts := s.ByType[t]
		label := t.String()
		used += ts.Bytes
		ch <- prometheus.MustNewConstMetric(bytesUsedDesc, prometheus.GaugeValue, float64(ts.Bytes), label)
		ch <- prometheus.MustNewConstMetric(chunkCountDesc, prometheus.GaugeValue, float64(ts.Count), label)
		count, sum, buckets := ageHistogram(ts.AgeBuckets, now, bucketSec)
		ch <- prometheus.MustNewConstHistogram(chunkAgeDesc, count, sum, buckets, label)

	}

	// One counter per policy that has actually ranked victims, not one
	// running total wearing whichever label is current. The effective policy
	// can change under a process - a rebuilt index leaves 2q nothing to
	// protect, and it ranks as lru until something is read twice - and
	// relabelling a cumulative counter in place reads as a reset to anything
	// computing a rate over it.
	for k, ev := range s.Evicted {
		ch <- prometheus.MustNewConstMetric(evictionsDesc, prometheus.CounterValue, float64(ev.Chunks), k.Policy, k.CacheType.String())
		ch <- prometheus.MustNewConstMetric(evictedBytesDesc, prometheus.CounterValue, float64(ev.Bytes), k.Policy, k.CacheType.String())
	}

	ch <- prometheus.MustNewConstMetric(budgetDesc, prometheus.GaugeValue, float64(s.Budget))
	ch <- prometheus.MustNewConstMetric(pressureDesc, prometheus.GaugeValue, float64(s.Pressure))
	if s.Budget > 0 {
		// An unbounded cache has no ratio to report, and reporting one
		// anyway - zero, or a division by zero - would make an alert on
		// it silently wrong on every node that never set a budget.
		//
		// The ratio is computed from pressure, not from the index total.
		// An operator alerting on occupancy wants to know when the cache
		// is near its budget, and spike v6 found the index reporting
		// 0.947 while the partition ran out of space. See
		// CODE-FINDINGS-v6 C4.
		ch <- prometheus.MustNewConstMetric(occupancyDesc, prometheus.GaugeValue,
			float64(s.Pressure)/float64(s.Budget))
	}

	ch <- prometheus.MustNewConstMetric(rebuildsDesc, prometheus.CounterValue, float64(s.Rebuilds))
	ch <- prometheus.MustNewConstMetric(droppedDesc, prometheus.CounterValue, float64(s.Dropped))
	ch <- prometheus.MustNewConstMetric(pinnedDesc, prometheus.GaugeValue, float64(s.Pinned))
	var rebuilding float64
	if s.Rebuilding {
		rebuilding = 1
	}
	ch <- prometheus.MustNewConstMetric(rebuildingDesc, prometheus.GaugeValue, rebuilding)
}

// ageHistogram turns the index's last-access buckets into the cumulative
// bucket counts a Prometheus histogram expects.
func ageHistogram(access map[int64]int64, now, bucketSec int64) (uint64, float64, map[float64]uint64) {
	var (
		total uint64
		sum   float64
		perLE = make(map[float64]uint64, len(ageBuckets))
	)
	for _, le := range ageBuckets {
		perLE[le] = 0
	}
	for bucket, n := range access {
		if n <= 0 {
			continue
		}
		age := float64(now - bucket*bucketSec)
		if age < 0 {
			age = 0
		}
		total += uint64(n)
		sum += age * float64(n)
		for _, le := range ageBuckets {
			if age <= le {
				perLE[le] += uint64(n)
			}
		}
	}
	// MustNewConstHistogram wants cumulative counts, which the loop above
	// already produces because every bound is tested independently.
	return total, sum, perLE
}

var (
	registerOnce     sync.Once
	registerReadOnce sync.Once

	// theCollector is the single registered collector. It is created once,
	// because Prometheus refuses a duplicate registration, but what it reads
	// is rebound every time Register is called.
	theCollector = &collector{now: time.Now}
)

// Register exposes the cache accounting metrics, and rebinds them to stats.
//
// It is safe, and expected, to call this more than once in a process: the
// collector is registered with Prometheus on the first call only (a second
// registration would panic) but every call repoints it at the index that is
// current now. Without the rebinding, restarting the snapshotter against a
// running FUSE manager left the metrics describing a dead index forever -
// including its policy label, which is the one thing that would have revealed
// the problem. See RUN-REPORT-v5 F12.
func Register(stats func() accounting.Stats) {
	theCollector.stats.Store(&stats)
	registerOnce.Do(func() {
		prometheus.MustRegister(theCollector)
	})
}

// RegisterReadPath exposes the counters that have to exist even when the
// accounting index does not, and is registered whether or not cache accounting
// is enabled.
//
// The two read-path counters belong here rather than behind the accounting
// switch because they are what makes a degraded node distinguishable from a
// healthy one: an out-of-space condition on the cache volume is otherwise
// indistinguishable from a registry problem to anything watching the
// snapshotter, and a node that has quietly stopped caching looks exactly like a
// node with a cold cache.
//
// indexLockLost is registered alongside them for the same reason turned around:
// it is reported precisely when the index failed to open, so registering it with
// the collector - which only happens on success - would be registering it in the
// one case where it has nothing to say.
func RegisterReadPath() {
	registerReadOnce.Do(func() {
		prometheus.MustRegister(blobFetchErrors)
		prometheus.MustRegister(cacheWritesSkipped)
		prometheus.MustRegister(indexLockLost)
		prometheus.MustRegister(indexLockRetry)
	})
}
