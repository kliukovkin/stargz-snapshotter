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

// Package accounting maintains a durable index of the on-disk blob cache
// contents (size and last access time of each cached chunk) so that cache
// occupancy can be reported without walking the cache tree.
//
// The index is observation-only. It never removes cached data, never changes
// whether a chunk is fetched, cached or served, and never blocks the cache
// data path: updates are handed to a background writer through a bounded
// queue and are dropped when that queue is full. Drift caused by dropped
// updates, by an unclean shutdown, or by cache directories left behind by a
// previous process is corrected by a rebuild scan of the cache tree.
package accounting

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/containerd/log"
	bolt "go.etcd.io/bbolt"
)

// CacheType identifies which of the two on-disk caches a chunk belongs to.
// The two caches live in fixed subdirectories of the filesystem root, so the
// type of a chunk is decided by the first element of its index key.
type CacheType uint8

const (
	// CacheTypeUnknown is used for paths that are under the root but not
	// under one of the known cache subdirectories.
	CacheTypeUnknown CacheType = iota

	// CacheTypeHTTP is the cache of compressed contents fetched from the
	// registry ("httpcache").
	CacheTypeHTTP

	// CacheTypeFS is the cache of uncompressed file contents ("fscache").
	CacheTypeFS

	numCacheTypes
)

// HTTPCacheDirname and FSCacheDirname are the names of the two cache
// subdirectories, as created by the layer resolver.
const (
	HTTPCacheDirname = "httpcache"
	FSCacheDirname   = "fscache"
)

func (c CacheType) String() string {
	switch c {
	case CacheTypeHTTP:
		return HTTPCacheDirname
	case CacheTypeFS:
		return FSCacheDirname
	default:
		return "unknown"
	}
}

// CacheTypes returns the cache types that are reported on.
func CacheTypes() []CacheType { return []CacheType{CacheTypeHTTP, CacheTypeFS} }

func cacheTypeOfKey(key string) CacheType {
	top, _, _ := strings.Cut(key, "/")
	switch top {
	case HTTPCacheDirname:
		return CacheTypeHTTP
	case FSCacheDirname:
		return CacheTypeFS
	default:
		return CacheTypeUnknown
	}
}

// Default tunables. None of these are exposed as configuration keys; they are
// named constants so that the trade-offs are reviewable in one place.
const (
	// DBName is the name of the index database, created directly under the
	// filesystem root (i.e. beside, not inside, the cache subdirectories
	// that are walked by a rebuild scan).
	DBName = "cache-accounting.db"

	// schemaVersion is bumped whenever the on-disk layout below changes.
	// A mismatch forces a rebuild rather than an upgrade.
	schemaVersion = 2

	// publishInterval bounds how often the snapshot that Stats returns is
	// rebuilt. Rebuilding it copies the last-access buckets, of which there
	// is one per minute of cache history, and a busy cache commits batches
	// many times a second - far faster than anything can scrape.
	publishInterval = time.Second

	defaultFlushInterval = 5 * time.Second
	// Up to two seconds of waiting for an incumbent index to let go. Long
	// enough to cover a handover that is merely slow, short enough that a
	// genuinely stuck holder does not delay the filesystem's construction
	// past the point anyone would wait for it.
	defaultOpenAttempts   = 5
	defaultOpenRetryDelay = 500 * time.Millisecond

	defaultQueueSize    = 8192
	defaultAccessBucket = time.Minute

	defaultHighWatermark   = 0.95
	defaultLowWatermark    = 0.85
	defaultPromotionWindow = 10 * time.Minute

	// maxBatch bounds how many updates are applied in a single bolt
	// transaction, so that a burst cannot hold the write lock for long.
	maxBatch = 2048

	// touchFilterSize is the number of slots in the repeat-access filter,
	// a power of two so that a slot is one mask away. At 64 KiB it stays
	// resident regardless of how large the cache grows.
	touchFilterSize = 8192

	// keyHashBytes is how much of the tail of an index key is hashed for
	// that filter.
	keyHashBytes = 24

	// maxDeferred bounds how many updates are held in memory while the
	// initial load or rebuild scan is running. A rebuild of a large cache
	// can take minutes, and buffering rather than dropping keeps the index
	// accurate across it - but this runs in a node daemon, so the buffer is
	// sized to be unnoticeable rather than to be complete.
	//
	// Peak cost of a full buffer: 64 Ki entries of 48 bytes is 3 MiB, up to
	// 6 MiB while the slice doubles, plus the cache path each entry keeps
	// alive - an index key is a substring of the path the cache passed in,
	// which is ~128 bytes - for another 8 MiB. Call it 15 MiB, transient,
	// and only for as long as a scan runs.
	//
	// Overflowing the buffer is not a correctness problem: dropped updates
	// are counted, and the scan that is running is itself what corrects the
	// resulting drift.
	maxDeferred = 1 << 16
)

// Config configures an Index.
type Config struct {
	// Root is the stargz filesystem root. The "httpcache" and "fscache"
	// subdirectories under it are the accounted cache trees, and the index
	// database is created directly under it.
	Root string

	// FlushInterval is how often queued updates are committed. Updates not
	// yet committed are lost if the process dies. Default is 5s.
	FlushInterval time.Duration

	// QueueSize is the depth of the update queue. Updates are dropped when
	// it is full, so that accounting can never block a cache operation.
	// Default is 8192.
	QueueSize int

	// AccessBucket is the granularity at which last-access times are
	// grouped for the chunk age histogram. Default is 1m.
	AccessBucket time.Duration

	// ForceRebuild skips the validity checks and always rebuilds the index
	// by scanning the cache tree at startup.
	ForceRebuild bool

	// OpenAttempts is how many times to try opening the index when another
	// process still holds it, and OpenRetryDelay is the wait between tries.
	// Defaults are 5 and 500ms, i.e. up to two seconds. See
	// openDBWithRetry for why a retry exists at all when the ordering that
	// caused the race has been fixed.
	OpenAttempts   int
	OpenRetryDelay time.Duration

	// Budget bounds how much the two cache trees together may hold. Its
	// zero value leaves the cache unbounded, which is accounting-only
	// behaviour: nothing is ever removed.
	Budget BudgetConfig

	// usage reads the cache partition's occupancy. Unexported because the
	// only reason to set it is a test that needs a filesystem of a chosen
	// size without mounting one; production always uses statfs. It is here
	// rather than assignable on the Index because the writer goroutine
	// reads it, and New starts that goroutine before it returns.
	usage usageFunc

	// reconcileInterval overrides the rate limit on reconciliation rescans.
	// Tests only, for the same reason.
	reconcileInterval time.Duration
}

// BudgetConfig bounds the on-disk blob cache.
//
// One budget spans both cache trees, because they share one partition and the
// failure being eliminated is exhaustion of that partition. The per-tree
// breakdown stays visible in the metrics.
type BudgetConfig struct {
	// Bytes is the budget. Zero (the default) means unbounded: the index
	// accounts for the cache but never removes anything from it.
	Bytes int64

	// HighWatermark is the fraction of Bytes above which eviction starts.
	// Default is 0.95.
	HighWatermark float64

	// LowWatermark is the fraction of Bytes eviction stops at. The gap
	// between the two is hysteresis: without it every write past the
	// budget would trigger a cycle. Default is 0.85.
	LowWatermark float64

	// Policy names the eviction policy. Default is "lru".
	Policy string

	// PromotionWindow is how long after a chunk is cached a second read
	// still counts as evidence that it belongs to a working set rather
	// than to a sweep. Only the "2q" policy reads it. Default is 10m.
	//
	// It cannot usefully be shorter than AccessBucket: a read in the same
	// last-access bucket as the add is dropped by the repeat-access filter
	// and never reaches the index.
	PromotionWindow time.Duration
}

func (c *Config) fillDefaults() {
	if c.FlushInterval <= 0 {
		c.FlushInterval = defaultFlushInterval
	}
	if c.QueueSize <= 0 {
		c.QueueSize = defaultQueueSize
	}
	if c.AccessBucket <= 0 {
		c.AccessBucket = defaultAccessBucket
	}
	if c.OpenAttempts <= 0 {
		c.OpenAttempts = defaultOpenAttempts
	}
	if c.OpenRetryDelay <= 0 {
		c.OpenRetryDelay = defaultOpenRetryDelay
	}
	c.Budget.FillDefaults()
}

// FillDefaults fills in unset budget fields and clamps nonsensical ones.
//
// A misconfigured budget is clamped and logged rather than refused: the index
// is also the only thing reporting occupancy, and refusing to account for a
// cache because its watermarks are the wrong way round would be a worse
// outcome than accounting for it with the defaults.
func (b *BudgetConfig) FillDefaults() {
	if b.HighWatermark <= 0 || b.HighWatermark > 1 {
		if b.HighWatermark != 0 {
			log.L.Warnf("cache accounting: high_watermark %v is out of range (0,1]; using %v",
				b.HighWatermark, defaultHighWatermark)
		}
		b.HighWatermark = defaultHighWatermark
	}
	if b.LowWatermark <= 0 || b.LowWatermark > b.HighWatermark {
		if b.LowWatermark != 0 {
			log.L.Warnf("cache accounting: low_watermark %v is out of range (0,high_watermark]; using %v",
				b.LowWatermark, min(defaultLowWatermark, b.HighWatermark))
		}
		b.LowWatermark = min(defaultLowWatermark, b.HighWatermark)
	}
	if b.Policy == "" {
		b.Policy = DefaultPolicyName
	}
	if b.PromotionWindow <= 0 {
		b.PromotionWindow = defaultPromotionWindow
	}
}

// enabled reports whether the budget bounds the cache at all.
func (b BudgetConfig) enabled() bool { return b.Bytes > 0 }

// HighBytes and LowBytes are the occupancy at which a cycle starts and the
// occupancy it evicts down to.
func (b BudgetConfig) HighBytes() int64 { return int64(float64(b.Bytes) * b.HighWatermark) }
func (b BudgetConfig) LowBytes() int64  { return int64(float64(b.Bytes) * b.LowWatermark) }

type opKind uint8

const (
	opAdd opKind = iota
	opTouch
	opRemoveAll
	opSync
)

type op struct {
	kind opKind
	key  string // index key, or index key prefix for opRemoveAll
	size int64
	at   int64 // unix seconds

	// ack, when set, is closed once this update has been committed.
	ack chan struct{}
}

// TypeStats is the accounted occupancy of one cache type.
type TypeStats struct {
	// Bytes is the total size of the indexed chunks.
	Bytes int64

	// Count is the number of indexed chunks.
	Count int64

	// AgeBuckets maps a last-access bucket index (unix seconds divided by
	// Stats.AccessBucket) to the number of chunks whose last access falls
	// in that bucket.
	AgeBuckets map[int64]int64
}

// Stats is a snapshot of the index for reporting.
type Stats struct {
	ByType map[CacheType]TypeStats

	// AccessBucket is the granularity of TypeStats.AgeBuckets.
	AccessBucket time.Duration

	// Rebuilds is the number of rebuild scans performed since start.
	Rebuilds int64

	// Dropped is the number of updates discarded because the queue was
	// full. A non-zero value means the reported occupancy has drifted
	// below the truth until the next rebuild.
	Dropped int64

	// Pinned is the number of chunks currently held by an in-flight fetch.
	Pinned int64

	// Rebuilding reports whether the initial load or a rebuild scan is
	// still running. Occupancy is incomplete while it is true.
	Rebuilding bool

	// Budget is the configured byte budget across both cache trees, or 0
	// when the cache is unbounded.
	Budget int64

	// Pressure is the occupancy the budget is actually enforced against:
	// the larger of what the index believes (plus a conservative price for
	// the updates it is known to have dropped) and what the filesystem
	// reports the cache trees are holding. It can exceed the sum of ByType,
	// and when it does, the difference is what the index has missed.
	Pressure int64

	// Policy is the eviction policy in force. It is the effective policy,
	// which is not always the configured one: see EvictKey.
	Policy string

	// Evicted is what eviction has removed since this process started, by
	// the policy that chose the chunks and the cache they came from.
	Evicted map[EvictKey]EvictStats
}

// EvictKey identifies one eviction counter.
//
// Policy is the policy that actually ranked those victims, which can differ
// from the configured name while the index has nothing for a scan-resistant
// policy to work with: a rebuild scan gives every chunk a fresh addedAt and no
// first-hit time, so 2q orders by last access alone and evicts exactly what lru
// would. That window is reported as "2q-unpromoted" rather than as "2q".
//
// Keeping the policy in the key, rather than relabelling one running total, is
// what makes the distinction usable: each name carries its own monotonic
// counter, so a label that changes mid-process does not look like a counter
// reset to anything computing a rate over it.
type EvictKey struct {
	Policy    string
	CacheType CacheType
}

// EvictStats counts what eviction has removed from one cache type.
type EvictStats struct {
	Chunks int64
	Bytes  int64
}

// Index is a durable index over the on-disk blob cache.
//
// The Added/Accessed/RemovedAll/Pin methods are the write-through hooks called
// from the cache implementation. They are safe for concurrent use, do no I/O,
// and never block.
type Index struct {
	cfg Config
	// rootPrefix is cfg.Root with a trailing separator, so that turning a
	// cache path into an index key is a prefix strip.
	rootPrefix string
	db         *bolt.DB

	ops    chan op
	wake   chan struct{}
	closed chan struct{}
	done   chan struct{}
	once   sync.Once

	// batch is the writer goroutine's scratch space.
	batch []op

	// aggregates are owned by the writer goroutine and published to
	// readers as an immutable snapshot under statsMu. published is the
	// time of the last snapshot, also writer-owned.
	agg       [numCacheTypes]typeAgg
	published time.Time
	statsMu   sync.RWMutex
	stats     Stats

	pinMu sync.Mutex
	pins  map[string]int

	// usage reads the cache partition's occupancy. The budget is enforced
	// against this rather than against the aggregates below, because a
	// bounded queue with a drop policy cannot be a basis for containment.
	// See pressure.go.
	usage              usageFunc
	nonCacheBytes      atomic.Int64
	droppedAtReconcile atomic.Int64
	lastReconcile      time.Time     // writer goroutine only
	reconcileInterval  time.Duration // zero means the package default

	// policy, effective, pending, evictBuf and evicted belong to the writer
	// goroutine; see evict.go.
	policy Policy
	// effective is the name the last eviction cycle actually ranked by. It
	// starts as the configured name, which is what an index that has not
	// evicted yet should report.
	effective string
	pending   []Entry
	evictBuf  []Entry
	evicted   map[EvictKey]EvictStats

	// reclaim carries emergency eviction requests. It is deliberately not
	// the update queue: a cache write failing for want of space is exactly
	// the moment that queue is least likely to have room.
	reclaim     chan *reclaimReq
	reclaimMu   sync.Mutex
	reclaimLast time.Time
	reclaimGot  int64

	// touched filters out repeat accesses to the same chunk within one
	// last-access bucket. See seenRecently.
	touched [touchFilterSize]atomic.Uint64

	dropped    atomic.Int64
	rebuilds   atomic.Int64
	rebuilding atomic.Bool

	// now reads the clock. It is a field so that tests can drive the
	// index's notion of recency, which is otherwise only observable by
	// waiting for it.
	now func() int64
}

type typeAgg struct {
	bytes  int64
	count  int64
	byTime map[int64]int64 // access bucket -> chunk count
}

// New opens (creating it if necessary) the index database under cfg.Root and
// starts the background writer. The initial load or rebuild scan runs
// asynchronously; the returned Index is usable immediately and reports
// Rebuilding until it completes.
func New(cfg Config) (*Index, error) {
	if !filepath.IsAbs(cfg.Root) {
		return nil, fmt.Errorf("accounting root must be an absolute path; got %q", cfg.Root)
	}
	cfg.Root = filepath.Clean(cfg.Root)
	cfg.fillDefaults()

	db, forcedRebuild, err := openDBWithRetry(filepath.Join(cfg.Root, DBName),
		cfg.OpenAttempts, cfg.OpenRetryDelay, onIndexLockRetry)
	if err != nil {
		return nil, err
	}

	i := &Index{
		cfg:        cfg,
		rootPrefix: cfg.Root + string(filepath.Separator),

		db:      db,
		ops:     make(chan op, cfg.QueueSize),
		wake:    make(chan struct{}, 1),
		closed:  make(chan struct{}),
		done:    make(chan struct{}),
		pins:    make(map[string]int),
		policy:  policyByName(cfg.Budget.Policy, cfg.Budget),
		evicted: make(map[EvictKey]EvictStats, len(CacheTypes())),
		reclaim: make(chan *reclaimReq),
		now:     func() int64 { return time.Now().Unix() },
		usage:   cfg.usage,
	}
	if i.usage == nil {
		i.usage = statfsUsage
	}
	i.reconcileInterval = cfg.reconcileInterval
	i.effective = i.policy.Name()
	// Seed the counters at zero so that the configured policy is visible on
	// the metrics endpoint from the start. Reading that label back is how an
	// operator confirms the configuration actually reached the process that
	// evicts - the question spike v5 could not answer on a live node.
	for _, t := range CacheTypes() {
		i.evicted[EvictKey{Policy: i.effective, CacheType: t}] = EvictStats{}
	}
	for t := range i.agg {
		i.agg[t].byTime = make(map[int64]int64)
	}
	i.rebuilding.Store(true)
	i.publishNow()

	go i.run(cfg.ForceRebuild || forcedRebuild)

	return i, nil
}

// Added records that a chunk of the given size has been committed to the
// cache at the given absolute path.
func (i *Index) Added(path string, size int64) {
	key, ok := i.key(path)
	if !ok {
		return
	}
	now := i.now()
	i.seenRecently(key, i.bucketOf(now)) // this counts as the first access
	i.send(op{kind: opAdd, key: key, size: size, at: now})
}

// Accessed records that the chunk cached at the given absolute path has been
// read. Recency is tracked here rather than read back from the filesystem
// because atime is not dependable: nodes are commonly mounted noatime or
// relatime, and the memory and fd caches in front of the directory cache mean
// that many hits never touch the file at all.
func (i *Index) Accessed(path string) {
	key, ok := i.key(path)
	if !ok {
		return
	}
	now := i.now()
	if i.seenRecently(key, i.bucketOf(now)) {
		return
	}
	i.send(op{kind: opTouch, key: key, at: now})
}

// seenRecently reports whether this chunk has already been recorded as
// accessed within this last-access bucket, and notes it if not.
//
// Last access is stored at AccessBucket granularity, so a second read of the
// same chunk inside the same bucket cannot change anything the index holds.
// Under read load those redundant updates are almost all of the traffic - a
// hot layer is read far more often than once a bucket - and discarding them
// here is what keeps the queue, and therefore the cache operations behind it,
// clear of accounting work.
//
// The filter is a fixed-size direct-mapped table rather than a complete set:
// a collision costs one redundant update, never a wrong one.
func (i *Index) seenRecently(key string, bucket int64) bool {
	h := keyHash(key)
	tag := h ^ (uint64(bucket) * 0x9E3779B97F4A7C15)
	if tag == 0 {
		tag = 1 // zero marks an unused slot
	}
	slot := &i.touched[h&(touchFilterSize-1)]
	if slot.Load() == tag {
		return true
	}
	slot.Store(tag)
	return false
}

// keyHash is FNV-1a over the tail of an index key. Keys share a long
// directory prefix and differ in their last bytes, so hashing the tail is both
// cheaper and better spread than hashing the whole key.
func keyHash(key string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	if n := len(key) - keyHashBytes; n > 0 {
		key = key[n:]
	}
	h := uint64(offset64)
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= prime64
	}
	return h
}

// RemovedAll records that the cache directory at the given absolute path, and
// everything under it, is gone.
func (i *Index) RemovedAll(dir string) {
	if key, ok := i.key(dir); ok {
		i.send(op{kind: opRemoveAll, key: key})
	}
}

// Pin marks the chunk that will be cached at the given absolute path as held
// by an in-flight fetch, and returns the function that releases it. Pins are
// deliberately in-memory only: they describe work in progress in this
// process, so a pin that outlived the process would always be stale.
//
// Nothing in this package acts on a pin; it is recorded so that in-flight
// fetches are visible in the metrics, and so that a future reclaim policy has
// the "do not touch this yet" signal it needs.
func (i *Index) Pin(path string) (unpin func()) {
	key, ok := i.key(path)
	if !ok {
		return func() {}
	}
	i.pinMu.Lock()
	i.pins[key]++
	i.pinMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			i.pinMu.Lock()
			if n := i.pins[key]; n <= 1 {
				delete(i.pins, key)
			} else {
				i.pins[key] = n - 1
			}
			i.pinMu.Unlock()
		})
	}
}

// sync blocks until every update queued before the call has been committed
// and the aggregates republished. It exists so that tests do not have to poll.
func (i *Index) sync() {
	ack := make(chan struct{})
	select {
	case i.ops <- op{kind: opSync, ack: ack}:
		i.nudge()
	case <-i.closed:
		return
	}
	select {
	case <-ack:
	case <-i.done:
	}
}

// Pinned reports the number of chunks currently pinned.
func (i *Index) Pinned() int {
	i.pinMu.Lock()
	defer i.pinMu.Unlock()
	return len(i.pins)
}

// Stats returns a snapshot of the accounted occupancy.
func (i *Index) Stats() Stats {
	i.statsMu.RLock()
	s := i.stats
	i.statsMu.RUnlock()
	s.Dropped = i.dropped.Load()
	s.Rebuilds = i.rebuilds.Load()
	s.Rebuilding = i.rebuilding.Load()
	s.Pinned = int64(i.Pinned())
	return s
}

// Close stops the background writer, commits whatever is still queued and
// closes the database.
func (i *Index) Close() error {
	i.once.Do(func() {
		close(i.closed)
		<-i.done
	})
	return i.db.Close()
}

// send queues an update. It never blocks: if the queue is full the update is
// dropped and counted, because a cache read or write must not be made to wait
// on accounting.
func (i *Index) send(o op) {
	select {
	case i.ops <- o:
	default:
		i.dropped.Add(1)
		return
	}
	// The writer is not parked on the queue, so this send does not wake
	// it - waking a goroutine on every update would cost the cache
	// operation being accounted for a scheduler round trip, several times
	// more than everything else here put together. The writer is nudged
	// only once the queue is filling up faster than the flush timer is
	// emptying it.
	if len(i.ops)*2 >= cap(i.ops) {
		i.nudge()
	}
}

func (i *Index) nudge() {
	select {
	case i.wake <- struct{}{}:
	default:
	}
}

// key converts an absolute path under the root into a slash-separated index
// key relative to it. Keys are paths rather than chunk digests because a chunk
// key is only unique within one cache directory: the same key appears once per
// layer, and the same layer fetched again after a restart gets a fresh
// directory. Keying by path is also what makes the rebuild scan produce
// exactly the keys the write-through hooks produce.
//
// Callers pass paths the cache built with filepath.Join, so this only has to
// strip the root prefix; it deliberately avoids filepath.Rel, which allocates
// and costs more than the rest of an update put together.
func (i *Index) key(p string) (string, bool) {
	if !strings.HasPrefix(p, i.rootPrefix) {
		return "", false
	}
	rel := filepath.ToSlash(p[len(i.rootPrefix):])
	if rel == "" || strings.Contains(rel, "..") {
		return "", false
	}
	if t := cacheTypeOfKey(rel); t == CacheTypeUnknown {
		return "", false
	}
	return rel, true
}

func (i *Index) bucketOf(at int64) int64 {
	return at / int64(i.cfg.AccessBucket/time.Second)
}

// publish makes the writer goroutine's aggregates visible to Stats, at most
// once per publishInterval. Use publishNow where the result has to be visible
// straight away.
func (i *Index) publish() {
	if time.Since(i.published) < publishInterval {
		return
	}
	i.publishNow()
}

func (i *Index) publishNow() {
	i.published = time.Now()
	s := Stats{
		ByType:       make(map[CacheType]TypeStats, len(CacheTypes())),
		AccessBucket: i.cfg.AccessBucket,
		Budget:       i.cfg.Budget.Bytes,
		Pressure:     i.pressureBytes(),
		Policy:       i.effective,
		Evicted:      make(map[EvictKey]EvictStats, len(i.evicted)),
	}
	for k, v := range i.evicted {
		s.Evicted[k] = v
	}
	for _, t := range CacheTypes() {
		a := &i.agg[t]
		buckets := make(map[int64]int64, len(a.byTime))
		for k, v := range a.byTime {
			buckets[k] = v
		}
		s.ByType[t] = TypeStats{Bytes: a.bytes, Count: a.count, AgeBuckets: buckets}
	}
	i.statsMu.Lock()
	i.stats = s
	i.statsMu.Unlock()
}

func (i *Index) addAgg(t CacheType, size, bucket, delta int64) {
	if t >= numCacheTypes {
		return
	}
	a := &i.agg[t]
	a.bytes += size * delta
	a.count += delta
	if n := a.byTime[bucket] + delta; n > 0 {
		a.byTime[bucket] = n
	} else {
		delete(a.byTime, bucket)
	}
}
