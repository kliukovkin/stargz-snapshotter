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
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/containerd/stargz-snapshotter/cache/accounting"
)

// evictable builds a directory cache backed by a real accounting index with a
// budget, so that these tests exercise the same eviction path a node does
// rather than a stand-in for it.
type evictable struct {
	cache BlobCache
	index *accounting.Index
	dir   string
}

func newEvictable(t *testing.T, direct bool) *evictable {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, accounting.HTTPCacheDirname, "aaa")
	index, err := accounting.New(accounting.Config{
		Root:          root,
		FlushInterval: 5 * time.Millisecond,
		// A budget large enough that no cycle runs on its own: these
		// tests decide when eviction happens by asking for it.
		Budget: accounting.BudgetConfig{Bytes: 1 << 40},
	})
	if err != nil {
		t.Fatalf("failed to open the accounting index: %v", err)
	}
	t.Cleanup(func() { index.Close() })

	c, err := NewDirectoryCache(dir, DirectoryCacheConfig{
		SyncAdd:    true,
		Direct:     direct,
		Accountant: index,
	})
	if err != nil {
		t.Fatalf("failed to make cache: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return &evictable{cache: c, index: index, dir: dir}
}

func (e *evictable) path(key string) string {
	return filepath.Join(e.dir, key[:2], key)
}

// waitAccounted waits until the index has finished starting up and has
// committed everything the cache has reported, which is what makes a chunk an
// eviction candidate at all. The startup check matters: a rebuild scan can
// report the right occupancy before the writer is ready to evict anything.
func (e *evictable) waitAccounted(t *testing.T, wantBytes int64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var got int64
		s := e.index.Stats()
		for _, ct := range accounting.CacheTypes() {
			got += s.ByType[ct].Bytes
		}
		if got == wantBytes && !s.Rebuilding {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("index accounted for %d bytes; want %d", got, wantBytes)
		}
		time.Sleep(time.Millisecond)
	}
}

// evictAll asks the index to give up everything it can and waits for the
// result to be committed.
func (e *evictable) evictAll(t *testing.T) {
	t.Helper()
	if freed := e.index.Reclaim(); freed == 0 {
		t.Fatal("eviction freed nothing")
	}
	e.waitAccounted(t, 0)
}

// TestInvariantI3_UnlinkDuringRead covers I3: eviction needs no read-side
// locking, because the read path opens the chunk file and then reads through
// the descriptor. POSIX keeps an unlinked file's data alive until the last
// descriptor is closed, so a reader that is already open cannot be broken by
// eviction - it just goes on reading a file that no longer has a name.
func TestInvariantI3_UnlinkDuringRead(t *testing.T) {
	for _, direct := range []bool{true, false} {
		name := "buffered"
		if direct {
			name = "direct"
		}
		t.Run(name, func(t *testing.T) {
			e := newEvictable(t, direct)
			const key = "0123456789abcdef"
			data := []byte(sampleData)
			writeChunk(t, e.cache, key, data)
			e.waitAccounted(t, int64(len(data)))

			// Open the chunk, read the first byte, and hold it.
			r, err := e.cache.Get(key)
			if err != nil {
				t.Fatalf("failed to get: %v", err)
			}
			defer r.Close()
			head := make([]byte, 1)
			if _, err := r.ReadAt(head, 0); err != nil {
				t.Fatalf("failed to read the first byte: %v", err)
			}

			e.evictAll(t)
			if _, err := os.Stat(e.path(key)); !os.IsNotExist(err) {
				t.Fatalf("the chunk file is still there after eviction: %v", err)
			}

			// The reader opened before the unlink still serves the
			// whole chunk, byte for byte.
			got := make([]byte, len(data))
			n, err := r.ReadAt(got, 0)
			if err != nil && err.Error() != "EOF" {
				t.Fatalf("failed to read from a reader opened before eviction: %v", err)
			}
			if n != len(data) || !bytes.Equal(got, data) {
				t.Errorf("read %d bytes from an evicted chunk; want the original %d bytes back", n, len(data))
			}
		})
	}
}

// TestInvariantI4_RefetchAfterEvictionIsTheMissPath covers I4: an evicted
// chunk is not a new failure mode, it is the cache miss the code already has.
// The next Get fails to open the file and the caller falls through to its
// existing "fetch it from the registry" branch.
//
// The subtest names say which mode: with the shipped Direct configuration the
// descriptor cache is bypassed, so the miss is immediate. Without it a chunk
// whose descriptor is still cached goes on being served from the open file
// until that entry is evicted from the ten-entry fd cache - correct, because
// the bytes are the same bytes, but worth knowing when reading occupancy
// metrics: eviction frees the name at once and the blocks only once the last
// descriptor closes.
func TestInvariantI4_RefetchAfterEvictionIsTheMissPath(t *testing.T) {
	t.Run("direct", func(t *testing.T) {
		e := newEvictable(t, true)
		const key = "0123456789abcdef"
		data := []byte(sampleData)
		writeChunk(t, e.cache, key, data)
		e.waitAccounted(t, int64(len(data)))
		readChunk(t, e.cache, key, len(data))

		e.evictAll(t)

		if _, err := e.cache.Get(key); err == nil {
			t.Fatal("Get succeeded after the chunk was evicted; the caller would never refetch")
		}

		// And the miss is repairable by exactly the write that would
		// follow a refetch.
		writeChunk(t, e.cache, key, data)
		readChunk(t, e.cache, key, len(data))
	})

	t.Run("buffered_fd_cache_can_still_serve_it", func(t *testing.T) {
		e := newEvictable(t, false)
		const key = "0123456789abcdef"
		data := []byte(sampleData)
		writeChunk(t, e.cache, key, data)
		e.waitAccounted(t, int64(len(data)))
		// This read puts the descriptor in the fd cache on close.
		readChunk(t, e.cache, key, len(data))

		e.evictAll(t)
		if _, err := os.Stat(e.path(key)); !os.IsNotExist(err) {
			t.Fatalf("the chunk file is still there after eviction: %v", err)
		}
		r, err := e.cache.Get(key)
		if err != nil {
			// Also a legitimate outcome: the entry may have been
			// pushed out of the fd cache already.
			t.Skipf("the descriptor was no longer cached: %v", err)
		}
		defer r.Close()
		got := make([]byte, len(data))
		if n, err := r.ReadAt(got, 0); err != nil && err.Error() != "EOF" {
			t.Fatalf("failed to read through the cached descriptor: %v", err)
		} else if n != len(data) || !bytes.Equal(got, data) {
			t.Errorf("the cached descriptor served %d wrong bytes", n)
		}
	})
}

// TestEvictionUnderConcurrentLoad is the stress test: writers, readers and
// eviction all running at once against one budgeted cache, under -race.
//
// What it asserts is the property the whole design rests on: a read that found
// its chunk in the cache always returns that chunk's bytes. Eviction may make
// a read miss - that is I4, and the caller refetches - but it may never make a
// read return the wrong bytes, a short read, or an error other than a miss.
func TestEvictionUnderConcurrentLoad(t *testing.T) {
	duration := 30 * time.Second
	if testing.Short() {
		duration = 2 * time.Second
	}

	root := t.TempDir()
	dir := filepath.Join(root, accounting.HTTPCacheDirname, "aaa")
	index, err := accounting.New(accounting.Config{
		Root:          root,
		FlushInterval: 5 * time.Millisecond,
		// Small enough that eviction runs continuously against the
		// writers below.
		Budget: accounting.BudgetConfig{Bytes: 256 << 10, HighWatermark: 0.9, LowWatermark: 0.5},
	})
	if err != nil {
		t.Fatalf("failed to open the accounting index: %v", err)
	}
	defer index.Close()
	c, err := NewDirectoryCache(dir, DirectoryCacheConfig{
		SyncAdd:    true,
		Direct:     true,
		Accountant: index,
	})
	if err != nil {
		t.Fatalf("failed to make cache: %v", err)
	}
	defer c.Close()

	// Each chunk's contents are derived from its key, so a read can check
	// that it got that chunk's bytes and not another chunk's.
	const (
		keys      = 512
		chunkSize = 1024
	)
	keyOf := func(n int) string { return fmt.Sprintf("%016x", n) }
	contentOf := func(n int) []byte {
		b := make([]byte, chunkSize)
		for i := range b {
			b[i] = byte(n + i)
		}
		return b
	}

	var (
		wg       sync.WaitGroup
		stop     = make(chan struct{})
		hits     atomic.Int64
		misses   atomic.Int64
		writes   atomic.Int64
		corrupt  atomic.Int64
		readErrs atomic.Int64
	)

	worker := func(seed int64) {
		defer wg.Done()
		rng := rand.New(rand.NewSource(seed))
		buf := make([]byte, chunkSize)
		for {
			select {
			case <-stop:
				return
			default:
			}
			n := rng.Intn(keys)
			key := keyOf(n)
			want := contentOf(n)

			if r, err := c.Get(key); err == nil {
				read, err := r.ReadAt(buf, 0)
				r.Close()
				switch {
				case err != nil && err.Error() != "EOF":
					readErrs.Add(1)
				case read != chunkSize || !bytes.Equal(buf, want):
					corrupt.Add(1)
				default:
					hits.Add(1)
				}
				continue
			}
			misses.Add(1)

			// The miss path: fetch (here, generate) and cache.
			w, err := c.Add(key)
			if err != nil {
				readErrs.Add(1)
				continue
			}
			if _, err := w.Write(want); err != nil {
				w.Abort()
				w.Close()
				continue
			}
			if err := w.Commit(); err != nil {
				w.Close()
				continue
			}
			w.Close()
			writes.Add(1)
		}
	}

	const workers = 8
	wg.Add(workers)
	for k := 0; k < workers; k++ {
		go worker(int64(k) + 1)
	}
	time.Sleep(duration)
	close(stop)
	wg.Wait()

	if corrupt.Load() != 0 {
		t.Errorf("%d reads returned the wrong bytes", corrupt.Load())
	}
	if readErrs.Load() != 0 {
		t.Errorf("%d reads failed for a reason other than a cache miss", readErrs.Load())
	}
	if hits.Load() == 0 {
		t.Error("no read was ever served from the cache")
	}
	s := index.Stats()
	var evicted, used int64
	for _, e := range s.Evicted {
		evicted += e.Chunks
	}
	for _, ct := range accounting.CacheTypes() {
		used += s.ByType[ct].Bytes
	}
	if evicted == 0 {
		t.Error("nothing was evicted; the test never reached the budget")
	}
	t.Logf("hits=%d misses=%d writes=%d evicted=%d chunks, occupancy=%d bytes of a %d byte budget",
		hits.Load(), misses.Load(), writes.Load(), evicted, used, s.Budget)

	// Occupancy is allowed to sit above the low watermark - writers are
	// still running when the last cycle finishes - but it must not have
	// run away from the budget.
	if used > s.Budget {
		t.Errorf("occupancy %d exceeded the budget %d", used, s.Budget)
	}
}
