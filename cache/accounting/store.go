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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/containerd/log"
	bolt "go.etcd.io/bbolt"
)

// On-disk layout:
//
//	meta   : "schema"  -> uint32 schema version
//	         "root"    -> the filesystem root this database describes
//	         "flushed" -> unix seconds of the last committed update
//	dirs   : "<cache type>/<directory>" -> empty
//	chunks : "<cache type>/<directory>/<xx>/<key>" -> record{size, last access, cache type}
//
// "dirs" duplicates information that is already in the chunk keys. It is kept
// separately so that the startup consistency check is O(number of cache
// directories) - tens of entries - instead of O(number of chunks).
var (
	bucketMeta   = []byte("meta")
	bucketDirs   = []byte("dirs")
	bucketChunks = []byte("chunks")

	keySchema  = []byte("schema")
	keyRoot    = []byte("root")
	keyFlushed = []byte("flushed")
)

// record is what the index stores about one cached chunk.
//
// addedAt and firstHitAt exist for the eviction policies rather than for
// reporting: together they say whether a chunk was ever read again after it
// was cached, and how long that took, which is what separates a sweep's
// write-once chunks from a resident working set. They are stored rather than
// derived so that a policy stays a pure function of the index.
type record struct {
	size int64
	// at is the last observed access, in unix seconds.
	at int64
	// addedAt is when the chunk entered the cache, in unix seconds. A
	// rebuild scan cannot know it and uses the scan time.
	addedAt int64
	// firstHitAt is the first observed access strictly after addedAt, in
	// unix seconds; zero if the chunk has not been read since it was
	// cached. Its resolution is bounded below by the repeat-access filter
	// (see Index.seenRecently): a read in the same last-access bucket as
	// the add is not reported at all.
	firstHitAt int64
	cacheType  CacheType
}

const recordSize = 33 // four int64 timestamps/sizes + uint8 cache type

func encodeRecord(r record) []byte {
	var b [recordSize]byte
	binary.BigEndian.PutUint64(b[0:8], uint64(r.size))
	binary.BigEndian.PutUint64(b[8:16], uint64(r.at))
	binary.BigEndian.PutUint64(b[16:24], uint64(r.addedAt))
	binary.BigEndian.PutUint64(b[24:32], uint64(r.firstHitAt))
	b[32] = byte(r.cacheType)
	return b[:]
}

func decodeRecord(b []byte) (record, bool) {
	if len(b) != recordSize {
		return record{}, false
	}
	return record{
		size:       int64(binary.BigEndian.Uint64(b[0:8])),
		at:         int64(binary.BigEndian.Uint64(b[8:16])),
		addedAt:    int64(binary.BigEndian.Uint64(b[16:24])),
		firstHitAt: int64(binary.BigEndian.Uint64(b[24:32])),
		cacheType:  CacheType(b[32]),
	}, true
}

func putInt64(b *bolt.Bucket, key []byte, v int64) error {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(v))
	return b.Put(key, buf[:])
}

// bolt's on-disk header, as of go.etcd.io/bbolt v1.4: a 16-byte page header
// followed by the meta, whose fields are laid out in host byte order.
const (
	boltMagic          = 0xED0CDAED
	boltPageHeaderSize = 16
	boltMetaSize       = 64

	boltMetaPageSizeAt  = boltPageHeaderSize + 8  // meta.pageSize
	boltMetaRootAt      = boltPageHeaderSize + 16 // meta.root.root
	boltMetaFreelistAt  = boltPageHeaderSize + 32 // meta.freelist
	boltMetaHighWaterAt = boltPageHeaderSize + 40 // meta.pgid

	// boltNoFreelist is the page id bolt stores when it is not keeping a
	// freelist page.
	boltNoFreelist = 0xFFFFFFFFFFFFFFFF
)

// boltMeta is as much of one of bolt's meta pages as is needed to decide
// whether the file is safe to open.
type boltMeta struct {
	pageSize  int64
	highWater uint64 // meta.pgid: one past the last page bolt has allocated
}

// parseBoltMeta reads a meta page, and refuses it unless the fields land where
// this code expects them to.
//
// The self-check matters as much as the parse. bolt refuses to *write* a meta
// whose root bucket or freelist sits at or above the high water mark - it
// panics rather than do it - so in any meta bolt actually produced, both are
// strictly below meta.pgid. Verifying that ordering is what pins meta.pgid to
// the offset read here: read the wrong field and the ordering collapses, this
// returns false, and the index is discarded and rebuilt rather than trusted.
//
// That is not decoration. Without it, reading meta.freelist by mistake would
// go unnoticed, because a freelist page id is always smaller than the high
// water mark and so passes the size check below for a truncated file just as
// happily as for an intact one - which is precisely the check this function
// exists to make. The freelist comparison is the load-bearing one; the root
// comparison only corroborates it.
func parseBoltMeta(page []byte) (boltMeta, bool) {
	if hostUint32(page[boltPageHeaderSize:]) != boltMagic {
		return boltMeta{}, false
	}
	pageSize := int64(hostUint32(page[boltMetaPageSizeAt:]))
	if pageSize < 512 || pageSize > 1<<20 || pageSize&(pageSize-1) != 0 {
		return boltMeta{}, false
	}
	root := hostUint64(page[boltMetaRootAt:])
	freelist := hostUint64(page[boltMetaFreelistAt:])
	high := hostUint64(page[boltMetaHighWaterAt:])
	if root >= high {
		return boltMeta{}, false
	}
	if freelist >= high && freelist != boltNoFreelist {
		return boltMeta{}, false
	}
	return boltMeta{pageSize: pageSize, highWater: high}, true
}

// checkDBFile rejects an index file that bolt would not survive opening.
//
// bolt validates the checksum of its meta pages but then trusts the page ids
// they carry. A file that was truncated - the shape a crash or an out-of-space
// condition leaves behind, and the one this index is most likely to meet -
// still has an intact meta page pointing past the end of the file, and bolt
// faults on the resulting out-of-range mmap read rather than returning an
// error. A fault cannot be recovered from in-process, so a database that
// cannot be shown to be self-consistent is discarded before it is opened.
func checkDBFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return err
	}
	size := fi.Size()

	var page [boltPageHeaderSize + boltMetaSize]byte
	if _, err := io.ReadFull(f, page[:]); err != nil {
		return fmt.Errorf("cannot read the index header: %w", err)
	}
	first, ok := parseBoltMeta(page[:])
	pageSize := first.pageSize
	if !ok {
		// The first meta page may be the torn one. Fall back to the
		// system page size to locate the second, which is what bolt
		// itself does.
		pageSize = int64(os.Getpagesize())
	}

	// Both meta pages are checked: bolt picks whichever one has the higher
	// transaction id, so either of them can be the one it follows.
	var usable int
	for id := int64(0); id < 2; id++ {
		if _, err := f.ReadAt(page[:], id*pageSize); err != nil {
			continue // too short to hold this meta page
		}
		m, ok := parseBoltMeta(page[:])
		if !ok {
			continue // bolt will reject this one on its own
		}
		usable++
		if high := int64(m.highWater) * m.pageSize; high > size {
			return fmt.Errorf("index is truncated: meta page %d covers %d bytes, file holds %d",
				id, high, size)
		}
	}
	if usable == 0 {
		return errors.New("not a bolt database")
	}
	return nil
}

// hostUint32 and hostUint64 read bolt's header fields, which are written in
// host byte order. On a big-endian host the magic simply fails to match and
// the index is rebuilt, which is the safe outcome.
func hostUint32(b []byte) uint32 { return binary.LittleEndian.Uint32(b) }
func hostUint64(b []byte) uint64 { return binary.LittleEndian.Uint64(b) }

// ErrIndexLocked reports that another process holds the index database. It is
// the one open failure that must not be treated as corruption: the file is
// healthy and in use, and the loser of the race has no business renaming it.
//
// Spike v5 (F3) saw this happen twice - once during V3's restarts and once
// during setup - because openDB classified every open failure the same way. The
// cost is not tidiness: a rebuild scan gives every chunk a fresh addedAt and no
// firstHitAt at all, which is exactly the state in which 2q ranks victims
// identically to lru. A lost lock race silently downgraded the eviction policy
// of the process that won it.
var ErrIndexLocked = errors.New("the accounting index is held by another process")

// OnIndexLockRetry, when set, is called once per retried attempt to open the
// index. It is a hook rather than a direct metric because the metrics package
// imports this one, and a retry that succeeds must still be visible: a race
// that is survived is evidence about a caller, and silently surviving it is how
// the original defect stayed hidden through a whole fix round.
var OnIndexLockRetry func()

func onIndexLockRetry(error) {
	if f := OnIndexLockRetry; f != nil {
		f()
	}
}

// openDBWithRetry is openDB with a bounded wait for an incumbent to let go.
//
// Ordering alone is not enough to make a lock race impossible. Spike v6 found
// the FUSE manager constructing a replacement filesystem - and therefore
// opening a second index - before releasing the one it was replacing, so the
// newcomer lost the flock, accounting came up nil, and the node ran with a
// configured budget and no eviction until the next restart. That ordering is
// fixed where it belongs, in fusemanager. This exists because the ordering
// being right in one caller is not the same as the race being impossible: a
// crashed process whose kernel cleanup has not finished, or any future caller
// that gets the sequence wrong, produces the same collision, and the difference
// between waiting two seconds and running unbounded is the node.
//
// Each attempt is logged and counted, so a retry that succeeds is still visible
// rather than silently papering over a caller that should be fixed.
func openDBWithRetry(path string, attempts int, delay time.Duration, onRetry func(error)) (*bolt.DB, bool, error) {
	if attempts < 1 {
		attempts = 1
	}
	var (
		db      *bolt.DB
		rebuild bool
		err     error
	)
	for n := 1; ; n++ {
		db, rebuild, err = openDB(path)
		if !errors.Is(err, ErrIndexLocked) || n >= attempts {
			return db, rebuild, err
		}
		if onRetry != nil {
			onRetry(err)
		}
		log.L.WithError(err).WithField("attempt", n).WithField("of", attempts).
			Warn("cache accounting: the index is held by another process; retrying")
		time.Sleep(delay)
	}
}

// openDB opens the index database, recreating it if it cannot be opened or
// read. The boolean result reports whether the database had to be recreated,
// in which case the caller must rebuild it by scanning the cache tree.
//
// An index another process holds open is reported as ErrIndexLocked and left
// exactly as it is.
func openDB(path string) (*bolt.DB, bool, error) {
	err := checkDBFile(path)
	if errors.Is(err, os.ErrNotExist) {
		// No index yet: create one and scan the cache tree into it.
		db, oerr := bolt.Open(path, 0600, &bolt.Options{Timeout: 3 * time.Second})
		if oerr != nil {
			return nil, false, oerr
		}
		return db, true, nil
	}
	var db *bolt.DB
	if err == nil {
		db, err = bolt.Open(path, 0600, &bolt.Options{Timeout: 3 * time.Second})
		if errors.Is(err, bolt.ErrTimeout) {
			// flock is held by someone else. The file is fine; we are
			// simply not the process that gets to use it.
			return nil, false, fmt.Errorf("%w: %q", ErrIndexLocked, path)
		}
	}
	if err == nil {
		// bolt.Open validates the meta pages but not the buckets, so
		// probe the database with a read before trusting it.
		err = db.View(func(tx *bolt.Tx) error {
			tx.Bucket(bucketMeta)
			return nil
		})
		if err == nil {
			return db, false, nil
		}
		db.Close()
	}
	log.L.WithError(err).Warnf("cache accounting: cannot use index at %q, recreating it", path)
	if rerr := os.Rename(path, path+".corrupt"); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
		if rerr := os.Remove(path); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			return nil, false, rerr
		}
	}
	db, err = bolt.Open(path, 0600, &bolt.Options{Timeout: 3 * time.Second})
	if err != nil {
		return nil, false, err
	}
	return db, true, nil
}

// initBuckets creates the buckets and reports whether the stored metadata
// describes this root at the current schema version.
func (i *Index) initBuckets() (valid bool, err error) {
	err = i.db.Update(func(tx *bolt.Tx) error {
		meta, err := tx.CreateBucketIfNotExists(bucketMeta)
		if err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(bucketDirs); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(bucketChunks); err != nil {
			return err
		}
		schema := meta.Get(keySchema)
		root := meta.Get(keyRoot)
		valid = len(schema) == 4 &&
			binary.BigEndian.Uint32(schema) == schemaVersion &&
			bytes.Equal(root, []byte(i.cfg.Root))
		if !valid {
			var buf [4]byte
			binary.BigEndian.PutUint32(buf[:], schemaVersion)
			if err := meta.Put(keySchema, buf[:]); err != nil {
				return err
			}
			if err := meta.Put(keyRoot, []byte(i.cfg.Root)); err != nil {
				return err
			}
		}
		return nil
	})
	return valid, err
}

// run is the background writer. It performs the initial load or rebuild
// first, buffering incoming updates so that none are lost across a scan that
// may take minutes, and then commits updates in batches.
func (i *Index) run(force bool) {
	defer close(i.done)

	startupDone := make(chan struct{})
	go func() {
		defer close(startupDone)
		i.startup(force)
	}()

	var deferred []op
buffering:
	for {
		select {
		case o := <-i.ops:
			if len(deferred) < maxDeferred {
				deferred = append(deferred, o)
			} else {
				i.dropped.Add(1)
			}
		case r := <-i.reclaim:
			// Occupancy is not known yet, so there is nothing to
			// choose victims by. Answer rather than leave a cache
			// write waiting out its timeout.
			close(r.done)
		case <-startupDone:
			break buffering
		case <-i.closed:
			<-startupDone
			break buffering
		}
	}
	i.rebuilding.Store(false)
	i.apply(deferred)
	deferred = nil

	// From here on the writer is never parked on the update queue: it wakes
	// on the flush timer, or when a producer sees the queue filling up.
	// Parking on the queue instead would make every cache operation pay for
	// a goroutine wakeup, which costs several times more than the update
	// itself.
	i.batch = make([]op, 0, maxBatch)
	ticker := time.NewTicker(i.cfg.FlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			i.drain()
		case <-i.wake:
			i.drain()
		case r := <-i.reclaim:
			i.serveReclaim(r)
		case <-i.closed:
			i.drain()
			return
		}
	}
}

// drain applies everything currently queued, in transaction-sized batches.
func (i *Index) drain() {
	for {
		i.batch = i.batch[:0]
		for len(i.batch) < maxBatch {
			select {
			case o := <-i.ops:
				i.batch = append(i.batch, o)
				continue
			default:
			}
			break
		}
		if len(i.batch) == 0 {
			return
		}
		i.apply(i.batch)
	}
}

// aggDelta is an aggregate change staged inside a transaction and applied
// only after it commits.
type aggDelta struct {
	cacheType CacheType
	size      int64
	bucket    int64
	delta     int64
}

// apply commits a batch of updates and folds them into the aggregates.
func (i *Index) apply(ops []op) {
	if len(ops) == 0 {
		return
	}
	for start := 0; start < len(ops); start += maxBatch {
		end := min(start+maxBatch, len(ops))
		var deltas []aggDelta
		err := i.db.Update(func(tx *bolt.Tx) error {
			chunks := tx.Bucket(bucketChunks)
			dirs := tx.Bucket(bucketDirs)
			if chunks == nil || dirs == nil {
				return errors.New("index buckets are missing")
			}
			deltas = deltas[:0]
			for _, o := range ops[start:end] {
				d, err := i.applyOp(chunks, dirs, o)
				if err != nil {
					return err
				}
				deltas = append(deltas, d...)
			}
			return putInt64(tx.Bucket(bucketMeta), keyFlushed, time.Now().Unix())
		})
		if err != nil {
			// Accounting is observation-only: a failed commit costs
			// accuracy until the next rebuild, nothing more.
			log.L.WithError(err).Warn("cache accounting: failed to commit index updates")
			continue
		}
		for _, d := range deltas {
			i.addAgg(d.cacheType, d.size, d.bucket, d.delta)
		}
	}
	// Occupancy has just changed, which is the only thing that can put the
	// cache over its budget.
	i.evictIfNeeded()
	i.publish()
	for _, o := range ops {
		if o.ack == nil {
			continue
		}
		// Whoever is waiting is entitled to see the result of what they
		// queued, so the rate limit on publish does not apply to them.
		i.publishNow()
		close(o.ack)
	}
}

func (i *Index) applyOp(chunks, dirs *bolt.Bucket, o op) ([]aggDelta, error) {
	switch o.kind {
	case opAdd:
		var deltas []aggDelta
		key := []byte(o.key)
		if old, ok := decodeRecord(chunks.Get(key)); ok {
			deltas = append(deltas, aggDelta{old.cacheType, old.size, i.bucketOf(old.at), -1})
		}
		// A re-add is fresh content at this path, so its history starts
		// again: nothing has read *this* copy yet.
		t := cacheTypeOfKey(o.key)
		if err := chunks.Put(key, encodeRecord(record{
			size: o.size, at: o.at, addedAt: o.at, cacheType: t,
		})); err != nil {
			return nil, err
		}
		if d, ok := dirKeyOf(o.key); ok {
			if err := dirs.Put([]byte(d), nil); err != nil {
				return nil, err
			}
		}
		return append(deltas, aggDelta{t, o.size, i.bucketOf(o.at), 1}), nil

	case opTouch:
		key := []byte(o.key)
		r, ok := decodeRecord(chunks.Get(key))
		if !ok {
			// Not indexed: either it predates the index and the
			// rebuild scan has not reached it, or its addition was
			// dropped. Either way there is no size to account for
			// here; the next rebuild picks it up.
			return nil, nil
		}
		sameBucket := i.bucketOf(r.at) == i.bucketOf(o.at)
		// The first read after the chunk was cached is what promotes it
		// out of a scan-resistant policy's probation, so it is recorded
		// even when the age bucket does not move.
		firstHit := r.firstHitAt == 0 && o.at > r.addedAt
		if sameBucket && !firstHit {
			return nil, nil // nothing observable changes
		}
		upd := r
		upd.at = o.at
		if firstHit {
			upd.firstHitAt = o.at
		}
		if err := chunks.Put(key, encodeRecord(upd)); err != nil {
			return nil, err
		}
		if sameBucket {
			return nil, nil
		}
		return []aggDelta{
			{r.cacheType, r.size, i.bucketOf(r.at), -1},
			{r.cacheType, r.size, i.bucketOf(o.at), 1},
		}, nil

	case opRemoveAll:
		var deltas []aggDelta
		prefix := []byte(o.key + "/")
		c := chunks.Cursor()
		for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
			if r, ok := decodeRecord(v); ok {
				deltas = append(deltas, aggDelta{r.cacheType, r.size, i.bucketOf(r.at), -1})
			}
			if err := c.Delete(); err != nil {
				return nil, err
			}
		}
		if err := dirs.Delete([]byte(o.key)); err != nil {
			return nil, err
		}
		return deltas, nil
	}
	return nil, nil
}

// dirKeyOf returns the "<cache type>/<directory>" prefix of a chunk key,
// which is "<cache type>/<directory>/<xx>/<name>".
func dirKeyOf(key string) (string, bool) {
	sep := strings.IndexByte(key, '/')
	if sep < 0 {
		return "", false
	}
	rest := strings.IndexByte(key[sep+1:], '/')
	if rest < 0 {
		return "", false
	}
	return key[:sep+1+rest], true
}

// cacheDir returns the absolute path of one of the accounted cache trees.
func (i *Index) cacheDir(t CacheType) string {
	return filepath.Join(i.cfg.Root, t.String())
}
