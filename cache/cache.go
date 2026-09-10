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

package cache

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/containerd/stargz-snapshotter/util/cacheutil"
	"github.com/containerd/stargz-snapshotter/util/namedmutex"
	"golang.org/x/sys/unix"
)

const (
	defaultMaxLRUCacheEntry = 10
	defaultMaxCacheFds      = 10
)

type DirectoryCacheConfig struct {

	// Number of entries of LRU cache (default: 10).
	// This won't be used when DataCache is specified.
	MaxLRUCacheEntry int

	// Number of file descriptors to cache (default: 10).
	// This won't be used when FdCache is specified.
	MaxCacheFds int

	// On Add, wait until the data is fully written to the cache directory.
	SyncAdd bool

	// DataCache is an on-memory cache of the data.
	// OnEvicted will be overridden and replaced for internal use.
	DataCache *cacheutil.LRUCache

	// FdCache is a cache for opened file descriptors.
	// OnEvicted will be overridden and replaced for internal use.
	FdCache *cacheutil.LRUCache

	// BufPool will be used for pooling bytes.Buffer.
	BufPool *sync.Pool

	// Direct forcefully enables direct mode for all operation in cache.
	// Thus operation won't use on-memory caches.
	Direct bool

	// FadvDontNeed forcefully clean fscache pagecache for saving memory.
	FadvDontNeed bool

	// Accountant, if non-nil, is notified about the contents of the cache
	// directory as they change. It is observation-only: nothing in this
	// package consults it, and a slow or failing accountant must not be
	// able to affect the cache.
	Accountant Accountant
}

// Accountant records what the cache holds on disk. All methods take absolute
// paths, are called from the cache data path, and must not block.
type Accountant interface {
	// Added reports a chunk of the given size committed at path.
	Added(path string, size int64)

	// Accessed reports a read of the chunk cached at path.
	Accessed(path string)

	// RemovedAll reports that dir and everything under it is gone.
	RemovedAll(dir string)

	// Pin reports that a fetch of the chunk that will be cached at path is
	// in flight, and returns the function that reports it finished.
	Pin(path string) (unpin func())

	// Reclaim asks for cached bytes to be given up now, because a cache
	// write has just failed for want of space, and reports how many were
	// freed. It is the one method here that may block - briefly, and only
	// on the error path of a cache write.
	Reclaim() (freed int64)
}

// IsNoSpace reports whether err is the filesystem saying it has nowhere to put
// the data: out of blocks, or out of quota. It is the one class of cache write
// failure worth asking for space over and retrying.
func IsNoSpace(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
}

// retryOnNoSpace runs op, and if it failed for want of space, asks the
// accountant to free some and runs it exactly once more.
//
// Only operations that can be repeated from the beginning go through here:
// creating the staging file, and committing it. Writing a chunk cannot - its
// bytes come from a response body that has already been consumed - so a write
// that runs out of space mid-chunk asks for space, so that the next chunk has
// somewhere to go, and reports the failure. What the caller does with that is
// the caller's business, and in the read path the answer is to serve the bytes
// it fetched and not cache them.
func retryOnNoSpace(reclaim func() int64, op func() error) error {
	err := op()
	if err == nil || !IsNoSpace(err) {
		return err
	}
	if reclaim() <= 0 {
		return err // nothing was freed, so there is nothing to retry into
	}
	return op()
}

// TODO: contents validation.

// BlobCache represents a cache for bytes data
type BlobCache interface {
	// Add returns a writer to add contents to cache
	Add(key string, opts ...Option) (Writer, error)

	// Get returns a reader to read the specified contents
	// from cache
	Get(key string, opts ...Option) (Reader, error)

	// Close closes the cache
	Close() error
}

// Reader provides the data cached.
type Reader interface {
	io.ReaderAt
	Close() error

	// If a blob is backed by a file, it should return *os.File so that it can be used for FUSE passthrough
	GetReaderAt() io.ReaderAt
}

// Writer enables the client to cache byte data. Commit() must be
// called after data is fully written to Write(). To abort the written
// data, Abort() must be called.
type Writer interface {
	io.WriteCloser
	Commit() error
	Abort() error
}

type cacheOpt struct {
	direct      bool
	passThrough bool
}

type Option func(o *cacheOpt) *cacheOpt

// Direct option lets FetchAt and Add methods not to use on-memory caches. When
// you know that the targeting value won't be  used immediately, you can prevent
// the limited space of on-memory caches from being polluted by these unimportant
// values.
func Direct() Option {
	return func(o *cacheOpt) *cacheOpt {
		o.direct = true
		return o
	}
}

// PassThrough option indicates whether to enable FUSE passthrough mode
// to improve local file read performance.
func PassThrough() Option {
	return func(o *cacheOpt) *cacheOpt {
		o.passThrough = true
		return o
	}
}

func NewDirectoryCache(directory string, config DirectoryCacheConfig) (BlobCache, error) {
	if !filepath.IsAbs(directory) {
		return nil, fmt.Errorf("dir cache path must be an absolute path; got %q", directory)
	}
	bufPool := config.BufPool
	if bufPool == nil {
		bufPool = &sync.Pool{
			New: func() any {
				return new(bytes.Buffer)
			},
		}
	}
	dataCache := config.DataCache
	if dataCache == nil {
		maxEntry := config.MaxLRUCacheEntry
		if maxEntry == 0 {
			maxEntry = defaultMaxLRUCacheEntry
		}
		dataCache = cacheutil.NewLRUCache(maxEntry)
		dataCache.OnEvicted = func(key string, value any) {
			value.(*bytes.Buffer).Reset()
			bufPool.Put(value)
		}
	}
	fdCache := config.FdCache
	if fdCache == nil {
		maxEntry := config.MaxCacheFds
		if maxEntry == 0 {
			maxEntry = defaultMaxCacheFds
		}
		fdCache = cacheutil.NewLRUCache(maxEntry)
		fdCache.OnEvicted = func(key string, value any) {
			value.(*os.File).Close()
		}
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	wipdir := filepath.Join(directory, "wip")
	if err := os.MkdirAll(wipdir, 0700); err != nil {
		return nil, err
	}
	dc := &directoryCache{
		cache:        dataCache,
		fileCache:    fdCache,
		wipLock:      new(namedmutex.NamedMutex),
		directory:    directory,
		wipDirectory: wipdir,
		bufPool:      bufPool,
		direct:       config.Direct,
		fadvDontNeed: config.FadvDontNeed,
		accountant:   config.Accountant,
	}
	dc.syncAdd = config.SyncAdd
	return dc, nil
}

// directoryCache is a cache implementation which backend is a directory.
type directoryCache struct {
	cache        *cacheutil.LRUCache
	fileCache    *cacheutil.LRUCache
	wipDirectory string
	directory    string
	wipLock      *namedmutex.NamedMutex

	bufPool *sync.Pool

	syncAdd      bool
	direct       bool
	fadvDontNeed bool
	accountant   Accountant

	closed   bool
	closedMu sync.Mutex
}

func (dc *directoryCache) Get(key string, opts ...Option) (Reader, error) {
	if dc.isClosed() {
		return nil, fmt.Errorf("cache is already closed")
	}

	opt := &cacheOpt{}
	for _, o := range opts {
		opt = o(opt)
	}

	if !dc.direct && !opt.direct {
		// Get data from memory
		if b, done, ok := dc.cache.Get(key); ok {
			dc.accessed(key)
			return &reader{
				ReaderAt: bytes.NewReader(b.(*bytes.Buffer).Bytes()),
				closeFunc: func() error {
					done()
					return nil
				},
			}, nil
		}

		// Get data from disk. If the file is already opened, use it.
		if f, done, ok := dc.fileCache.Get(key); ok {
			dc.accessed(key)
			return &reader{
				ReaderAt: f.(*os.File),
				closeFunc: func() error {
					done() // file will be closed when it's evicted from the cache
					return nil
				},
			}, nil
		}
	}

	// Open the cache file and read the target region
	// TODO: If the target cache is write-in-progress, should we wait for the completion
	//       or simply report the cache miss?
	cachePath := dc.cachePath(key)
	file, err := os.Open(cachePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open blob file for %q: %w", key, err)
	}
	if dc.accountant != nil {
		dc.accountant.Accessed(cachePath)
	}

	// If "direct" option is specified, do not cache the file on memory.
	// This option is useful for preventing memory cache from being polluted by data
	// that won't be accessed immediately.
	if dc.direct || opt.direct {
		return &reader{
			ReaderAt: file,
			closeFunc: func() error {
				if dc.fadvDontNeed {
					if err := dropFilePageCache(file); err != nil {
						fmt.Printf("Warning: failed to drop page cache: %v\n", err)
					}
				}

				return file.Close()
			},
		}, nil
	}

	// TODO: should we cache the entire file data on memory?
	//       but making I/O (possibly huge) on every fetching
	//       might be costly.
	return &reader{
		ReaderAt: file,
		closeFunc: func() error {
			_, done, added := dc.fileCache.Add(key, file)
			defer done() // Release it immediately. Cleaned up on eviction.
			if !added {
				return file.Close() // file already exists in the cache. close it.
			}
			return nil
		},
	}, nil
}

func (dc *directoryCache) Add(key string, opts ...Option) (Writer, error) {
	if dc.isClosed() {
		return nil, fmt.Errorf("cache is already closed")
	}

	opt := &cacheOpt{}
	for _, o := range opts {
		opt = o(opt)
	}

	var wip *os.File
	if err := retryOnNoSpace(dc.reclaim, func() error {
		f, err := dc.wipFile(key)
		wip = f
		return err
	}); err != nil {
		return nil, err
	}
	// The chunk is in flight until this writer is committed or aborted.
	unpin := dc.pin(key)
	w := &writer{
		WriteCloser: &wipWriter{File: wip, dc: dc},
		commitFunc: func() error {
			defer unpin()
			if dc.isClosed() {
				return fmt.Errorf("cache is already closed")
			}
			// Commit the cache contents
			c := dc.cachePath(key)
			if err := retryOnNoSpace(dc.reclaim, func() error {
				return os.MkdirAll(filepath.Dir(c), os.ModePerm)
			}); err != nil {
				var errs []error
				if err := os.Remove(wip.Name()); err != nil {
					errs = append(errs, err)
				}
				errs = append(errs, fmt.Errorf("failed to create cache directory %q: %w", c, err))
				return errors.Join(errs...)
			}

			if dc.fadvDontNeed {
				if err := dropFilePageCache(wip); err != nil {
					fmt.Printf("Warning: failed to drop page cache: %v\n", err)
				}
			}

			// Take the size from the open descriptor before the
			// rename, so that accounting costs an fstat rather
			// than a fresh lookup of the committed path.
			var size int64
			if dc.accountant != nil {
				if fi, err := wip.Stat(); err == nil {
					size = fi.Size()
				}
			}
			if err := retryOnNoSpace(dc.reclaim, func() error {
				return os.Rename(wip.Name(), c)
			}); err != nil {
				return err
			}
			if dc.accountant != nil {
				dc.accountant.Added(c, size)
			}
			return nil
		},
		abortFunc: func() error {
			defer unpin()
			return os.Remove(wip.Name())
		},
	}

	// If "direct" option is specified, do not cache the passed data on memory.
	// This option is useful for preventing memory cache from being polluted by data
	// that won't be accessed immediately.
	if dc.direct || opt.direct {
		return w, nil
	}

	b := dc.bufPool.Get().(*bytes.Buffer)
	memW := &writer{
		WriteCloser: nopWriteCloser(io.Writer(b)),
		commitFunc: func() error {
			if dc.isClosed() {
				w.Close()
				return fmt.Errorf("cache is already closed")
			}
			cached, done, added := dc.cache.Add(key, b)
			if !added {
				dc.putBuffer(b) // already exists in the cache. abort it.
			}
			commit := func() error {
				defer done()
				defer w.Close()
				n, err := w.Write(cached.(*bytes.Buffer).Bytes())
				if err != nil || n != cached.(*bytes.Buffer).Len() {
					w.Abort()
					return err
				}
				return w.Commit()
			}
			if dc.syncAdd {
				return commit()
			}
			go func() {
				if err := commit(); err != nil {
					fmt.Println("failed to commit to file:", err)
				}
			}()
			return nil
		},
		abortFunc: func() error {
			defer w.Close()
			defer w.Abort()
			dc.putBuffer(b) // abort it.
			return nil
		},
	}

	return memW, nil
}

func (dc *directoryCache) putBuffer(b *bytes.Buffer) {
	b.Reset()
	dc.bufPool.Put(b)
}

func (dc *directoryCache) Close() error {
	dc.closedMu.Lock()
	defer dc.closedMu.Unlock()
	if dc.closed {
		return nil
	}
	dc.closed = true
	if dc.accountant != nil {
		dc.accountant.RemovedAll(dc.directory)
	}
	return os.RemoveAll(dc.directory)
}

func (dc *directoryCache) isClosed() bool {
	dc.closedMu.Lock()
	closed := dc.closed
	dc.closedMu.Unlock()
	return closed
}

func (dc *directoryCache) accessed(key string) {
	if dc.accountant != nil {
		dc.accountant.Accessed(dc.cachePath(key))
	}
}

// reclaim asks the accountant for cache space. With no accountant, or with no
// budget configured, nothing can be given up and the caller falls straight
// through to serving the chunk uncached.
func (dc *directoryCache) reclaim() int64 {
	if dc.accountant == nil {
		return 0
	}
	return dc.accountant.Reclaim()
}

// wipWriter is the staging file, plus the one thing worth doing when the
// filesystem runs out of room in the middle of a chunk: ask for space, so that
// the next chunk has somewhere to go. This write itself cannot be retried, so
// the error is returned unchanged.
type wipWriter struct {
	*os.File
	dc *directoryCache
}

func (w *wipWriter) Write(p []byte) (int, error) {
	n, err := w.File.Write(p)
	if err != nil && IsNoSpace(err) {
		w.dc.reclaim()
	}
	return n, err
}

func (dc *directoryCache) pin(key string) (unpin func()) {
	if dc.accountant == nil {
		return func() {}
	}
	return dc.accountant.Pin(dc.cachePath(key))
}

func (dc *directoryCache) cachePath(key string) string {
	return filepath.Join(dc.directory, key[:2], key)
}

func (dc *directoryCache) wipFile(key string) (*os.File, error) {
	return os.CreateTemp(dc.wipDirectory, key+"-*")
}

func NewMemoryCache() BlobCache {
	return &MemoryCache{
		Membuf: map[string]*bytes.Buffer{},
	}
}

// MemoryCache is a cache implementation which backend is a memory.
type MemoryCache struct {
	Membuf map[string]*bytes.Buffer
	mu     sync.Mutex
}

func (mc *MemoryCache) Get(key string, opts ...Option) (Reader, error) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	b, ok := mc.Membuf[key]
	if !ok {
		return nil, fmt.Errorf("missed cache: %q", key)
	}
	return &reader{bytes.NewReader(b.Bytes()), func() error { return nil }}, nil
}

func (mc *MemoryCache) Add(key string, opts ...Option) (Writer, error) {
	b := new(bytes.Buffer)
	return &writer{
		WriteCloser: nopWriteCloser(io.Writer(b)),
		commitFunc: func() error {
			mc.mu.Lock()
			defer mc.mu.Unlock()
			mc.Membuf[key] = b
			return nil
		},
		abortFunc: func() error { return nil },
	}, nil
}

func (mc *MemoryCache) Close() error {
	return nil
}

type reader struct {
	io.ReaderAt
	closeFunc func() error
}

func (r *reader) Close() error { return r.closeFunc() }

func (r *reader) GetReaderAt() io.ReaderAt {
	return r.ReaderAt
}

type writer struct {
	io.WriteCloser
	commitFunc func() error
	abortFunc  func() error
}

func (w *writer) Commit() error {
	return w.commitFunc()
}

func (w *writer) Abort() error {
	return w.abortFunc()
}

type writeCloser struct {
	io.Writer
	closeFunc func() error
}

func (w *writeCloser) Close() error { return w.closeFunc() }

func nopWriteCloser(w io.Writer) io.WriteCloser {
	return &writeCloser{w, func() error { return nil }}
}

func dropFilePageCache(file *os.File) error {
	if file == nil {
		return nil
	}

	fd := file.Fd()
	err := unix.Fadvise(int(fd), 0, 0, unix.FADV_DONTNEED)
	if err != nil {
		return fmt.Errorf("posix_fadvise failed, ret=%d", err)
	}
	return nil
}
