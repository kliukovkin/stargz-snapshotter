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
	schemaVersion = 1

	// publishInterval bounds how often the snapshot that Stats returns is
	// rebuilt. Rebuilding it copies the last-access buckets, of which there
	// is one per minute of cache history, and a busy cache commits batches
	// many times a second - far faster than anything can scrape.
	publishInterval = time.Second

	defaultFlushInterval = 5 * time.Second
	defaultQueueSize     = 8192
	defaultAccessBucket  = time.Minute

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
}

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

	// touched filters out repeat accesses to the same chunk within one
	// last-access bucket. See seenRecently.
	touched [touchFilterSize]atomic.Uint64

	dropped    atomic.Int64
	rebuilds   atomic.Int64
	rebuilding atomic.Bool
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

	db, forcedRebuild, err := openDB(filepath.Join(cfg.Root, DBName))
	if err != nil {
		return nil, err
	}

	i := &Index{
		cfg:        cfg,
		rootPrefix: cfg.Root + string(filepath.Separator),

		db:     db,
		ops:    make(chan op, cfg.QueueSize),
		wake:   make(chan struct{}, 1),
		closed: make(chan struct{}),
		done:   make(chan struct{}),
		pins:   make(map[string]int),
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
	now := time.Now().Unix()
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
	now := time.Now().Unix()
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
