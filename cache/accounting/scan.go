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
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/containerd/log"
	bolt "go.etcd.io/bbolt"
)

// wipDirname is the name the directory cache gives to its staging directory.
// Its contents are writes in progress, not cached chunks, so they are not
// indexed.
const wipDirname = "wip"

// scanBatch is how many entries a rebuild scan writes per transaction.
const scanBatch = 4096

// startup brings the in-memory aggregates in line with the cache tree. It
// runs once, on the writer goroutine's behalf, before any queued update is
// applied.
func (i *Index) startup(force bool) {
	valid, err := i.initBuckets()
	if err != nil {
		log.L.WithError(err).Error("cache accounting: failed to initialize index; occupancy will not be reported")
		return
	}

	rebuild := force || !valid
	if !rebuild {
		consistent, err := i.consistent()
		if err != nil {
			log.L.WithError(err).Warn("cache accounting: failed to check index against cache tree, rebuilding")
			rebuild = true
		} else if !consistent {
			log.L.Info("cache accounting: index does not match the cache tree, rebuilding")
			rebuild = true
		}
	}

	droppedBefore := i.dropped.Load()
	if !rebuild {
		err := i.load()
		if errors.Is(err, errClosed) {
			return
		}
		if err == nil {
			i.noteCacheDirs()
			i.reconcile(droppedBefore)
			return
		}
		log.L.WithError(err).Warn("cache accounting: failed to load index, rebuilding")
	}

	if err := i.rebuild(); err != nil {
		if !errors.Is(err, errClosed) {
			log.L.WithError(err).Error("cache accounting: rebuild scan failed; occupancy may be incomplete")
		}
		return
	}
	i.noteCacheDirs()
	i.reconcile(droppedBefore)
}

// rescan rebuilds the index from the cache tree, on the writer goroutine, while
// the process is running. It exists for one situation: eviction has given up
// every chunk it knows about and the filesystem still reports the cache over
// budget, which means the index has missed enough admissions to have lost
// control of the budget (finding C4).
//
// It is expensive - a scan of 1.5 M files took ~13 s on the v6 rig - and it
// blocks the writer while it runs, so it is rate-limited by needsReconcile and
// runs only after eviction has already tried and failed. Losing the partition
// is worse than losing the writer for thirteen seconds.
func (i *Index) rescan() {
	i.rebuilding.Store(true)
	i.publishNow()
	defer func() {
		i.rebuilding.Store(false)
		i.publishNow()
	}()
	start := time.Now()
	droppedBefore := i.dropped.Load()
	if err := i.rebuild(); err != nil {
		if !errors.Is(err, errClosed) {
			log.L.WithError(err).Error("cache accounting: reconciliation rescan failed; " +
				"the budget is being enforced against the filesystem alone")
		}
		// Still record the attempt, so a failing scan cannot be retried
		// in a tight loop.
		i.lastReconcile = time.Now()
		return
	}
	i.noteCacheDirs()
	i.reconcile(droppedBefore)
	log.L.WithField("duration", time.Since(start)).
		WithField("index_bytes", i.usedBytes()).
		Info("cache accounting: reconciliation rescan complete")
}

var errClosed = errors.New("index is closing")

func (i *Index) stopping() bool {
	select {
	case <-i.closed:
		return true
	default:
		return false
	}
}

// consistent reports whether the set of cache directories recorded in the
// index matches the set present on disk. It is deliberately a directory-level
// check: it costs one readdir per cache type rather than a walk of the whole
// tree, and it catches the case this index exists for - directories left
// behind by a previous process, whose contents nothing else accounts for.
func (i *Index) consistent() (bool, error) {
	onDisk := make(map[string]struct{})
	for _, t := range CacheTypes() {
		entries, err := os.ReadDir(i.cacheDir(t))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return false, err
		}
		for _, e := range entries {
			if e.IsDir() {
				onDisk[t.String()+"/"+e.Name()] = struct{}{}
			}
		}
	}

	indexed := make(map[string]struct{}, len(onDisk))
	if err := i.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketDirs).ForEach(func(k, _ []byte) error {
			indexed[string(k)] = struct{}{}
			return nil
		})
	}); err != nil {
		return false, err
	}

	if len(indexed) != len(onDisk) {
		return false, nil
	}
	for d := range onDisk {
		if _, ok := indexed[d]; !ok {
			return false, nil
		}
	}
	return true, nil
}

// load recomputes the aggregates from the stored index without touching the
// cache tree.
func (i *Index) load() error {
	i.resetAgg()
	defer i.publishNow()
	return i.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketChunks).ForEach(func(k, v []byte) error {
			if i.stopping() {
				return errClosed
			}
			r, ok := decodeRecord(v)
			if !ok {
				return errors.New("index contains a malformed record")
			}
			i.addAgg(r.cacheType, r.size, i.bucketOf(r.at), 1)
			return nil
		})
	})
}

// rebuild discards the stored index and rebuilds it by walking the cache
// tree. Sizes come from stat; last access is set to the scan time, because
// the filesystem cannot answer that question - nodes are commonly mounted
// noatime or relatime, and hits served from the memory or fd cache never
// reach the file. Every chunk therefore starts out looking equally recent,
// and recency becomes meaningful again as reads are observed.
//
// This is also the path by which an existing installation gets an index: the
// first start with accounting enabled finds no index and scans.
func (i *Index) rebuild() error {
	start := time.Now()
	i.resetAgg()
	if err := i.db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{bucketChunks, bucketDirs} {
			if err := tx.DeleteBucket(b); err != nil && !errors.Is(err, bolt.ErrBucketNotFound) {
				return err
			}
			if _, err := tx.CreateBucket(b); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}

	now := start.Unix()
	batch := make([]scanned, 0, scanBatch)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := i.writeScanned(batch, now); err != nil {
			return err
		}
		batch = batch[:0]
		i.publish()
		return nil
	}

	var files int
	for _, t := range CacheTypes() {
		root := i.cacheDir(t)
		err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if i.stopping() {
				return errClosed
			}
			if err != nil {
				// A directory that vanished mid-scan is normal:
				// layers are released while we walk.
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return err
			}
			if d.IsDir() {
				if d.Name() == wipDirname {
					return fs.SkipDir
				}
				return nil
			}
			if !d.Type().IsRegular() {
				return nil
			}
			key, ok := i.key(p)
			if !ok {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return err
			}
			files++
			batch = append(batch, scanned{key: key, size: info.Size(), cacheType: t})
			if len(batch) >= scanBatch {
				return flush()
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
	}
	if err := flush(); err != nil {
		return err
	}

	i.rebuilds.Add(1)
	i.publishNow()
	log.L.WithField("files", files).WithField("duration", time.Since(start)).
		Info("cache accounting: rebuilt index by scanning the cache tree")
	return nil
}

type scanned struct {
	key       string
	size      int64
	cacheType CacheType
}

func (i *Index) writeScanned(batch []scanned, now int64) error {
	if err := i.db.Update(func(tx *bolt.Tx) error {
		chunks := tx.Bucket(bucketChunks)
		dirs := tx.Bucket(bucketDirs)
		for _, s := range batch {
			if err := chunks.Put([]byte(s.key), encodeRecord(record{
				size: s.size, at: now, addedAt: now, cacheType: s.cacheType,
			})); err != nil {
				return err
			}
			if d, ok := dirKeyOf(s.key); ok {
				if err := dirs.Put([]byte(d), nil); err != nil {
					return err
				}
			}
		}
		return putInt64(tx.Bucket(bucketMeta), keyFlushed, now)
	}); err != nil {
		return err
	}
	bucket := i.bucketOf(now)
	for _, s := range batch {
		i.addAgg(s.cacheType, s.size, bucket, 1)
	}
	return nil
}

// noteCacheDirs records cache directories that hold no chunks yet, so that an
// empty directory left behind by a previous process does not read as drift -
// and force a rebuild - on every subsequent start.
func (i *Index) noteCacheDirs() {
	if err := i.putCacheDirs(); err != nil {
		log.L.WithError(err).Warn("cache accounting: failed to record cache directories")
	}
}

func (i *Index) putCacheDirs() error {
	return i.db.Update(func(tx *bolt.Tx) error {
		dirs := tx.Bucket(bucketDirs)
		for _, t := range CacheTypes() {
			entries, err := os.ReadDir(i.cacheDir(t))
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				return err
			}
			for _, e := range entries {
				if !e.IsDir() {
					continue
				}
				k := []byte(path.Join(t.String(), e.Name()))
				if dirs.Get(k) == nil {
					if err := dirs.Put(k, nil); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
}

func (i *Index) resetAgg() {
	for t := range i.agg {
		i.agg[t] = typeAgg{byTime: make(map[int64]int64)}
	}
	// Unconditionally, so that a stale non-zero snapshot cannot outlive the
	// aggregates it described.
	i.publishNow()
}
