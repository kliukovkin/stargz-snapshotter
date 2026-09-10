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

package remote

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/containerd/stargz-snapshotter/cache"
)

// failWhen says where in a cache write the filesystem gives up.
type failWhen int

const (
	failNever failWhen = iota
	failOnAdd
	failOnWrite
	failOnCommit
)

// failingCache is a blob cache backed by memory that refuses writes at a
// chosen point with a chosen error. Reads of whatever did get written work
// normally, so a test can watch the cache recover as soon as writes are
// accepted again.
type failingCache struct {
	mu     sync.Mutex
	inner  cache.BlobCache
	when   failWhen
	err    error
	writes int
}

func newFailingCache(when failWhen, err error) *failingCache {
	return &failingCache{inner: cache.NewMemoryCache(), when: when, err: err}
}

func (c *failingCache) failure() (failWhen, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.when, c.err
}

// accept stops failing, as an eviction cycle making room would.
func (c *failingCache) accept() {
	c.mu.Lock()
	c.when = failNever
	c.mu.Unlock()
}

func (c *failingCache) Add(key string, opts ...cache.Option) (cache.Writer, error) {
	when, err := c.failure()
	if when == failOnAdd {
		return nil, err
	}
	w, ierr := c.inner.Add(key, opts...)
	if ierr != nil {
		return nil, ierr
	}
	c.mu.Lock()
	c.writes++
	c.mu.Unlock()
	return &failingWriter{Writer: w, c: c}, nil
}

func (c *failingCache) Get(key string, opts ...cache.Option) (cache.Reader, error) {
	return c.inner.Get(key, opts...)
}

func (c *failingCache) Close() error { return c.inner.Close() }

type failingWriter struct {
	cache.Writer
	c *failingCache
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if when, err := w.c.failure(); when == failOnWrite {
		return 0, err
	}
	return w.Writer.Write(p)
}

func (w *failingWriter) Commit() error {
	if when, err := w.c.failure(); when == failOnCommit {
		return err
	}
	return w.Writer.Commit()
}

func newBlobWithCache(size int64, chunkSize int64, fn RoundTripFunc, c cache.BlobCache) *blob {
	return makeBlob(
		&httpFetcher{url: testURL, tr: fn},
		size,
		chunkSize,
		defaultPrefetchChunkSize,
		c,
		time.Time{},
		0,
		&Resolver{},
		time.Duration(defaultFetchTimeoutSec)*time.Second,
	)
}

// TestReadAtSurvivesAFailingCacheWrite is the honesty core of C2: a cache write
// that fails must degrade the read to an uncached one, never break it.
//
// Before this change every one of the cases below turned into an error out of
// blob.ReadAt, which fs/layer/node.go reports to the kernel as EIO - which is
// how a full cache volume became a persistent read error for pods that were
// already serving.
func TestReadAtSurvivesAFailingCacheWrite(t *testing.T) {
	content := sampleData1

	tests := []struct {
		name string
		when failWhen
		err  error
	}{
		{"no room to open the staging file", failOnAdd, syscall.ENOSPC},
		{"no room while writing the chunk", failOnWrite, syscall.ENOSPC},
		{"no room to commit the chunk", failOnCommit, syscall.ENOSPC},
		{"over quota", failOnWrite, syscall.EDQUOT},
		{"the cache is broken for some other reason", failOnWrite, syscall.EIO},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, readSize := range []int{1, sampleChunkSize, len(content)} {
				c := newFailingCache(tt.when, tt.err)
				b := newBlobWithCache(int64(len(content)), sampleChunkSize,
					multiRoundTripper(t, []byte(content), allowMultiRange(true)), c)

				for off := 0; off+readSize <= len(content); off++ {
					p := make([]byte, readSize)
					n, err := b.ReadAt(p, int64(off))
					if err != nil && err != io.EOF {
						t.Fatalf("read of %d bytes at %d failed although only the cache was broken: %v",
							readSize, off, err)
					}
					if n != readSize {
						t.Fatalf("read %d bytes at offset %d; want %d", n, off, readSize)
					}
					if want := content[off : off+readSize]; !bytes.Equal(p, []byte(want)) {
						t.Fatalf("read %q at offset %d; want %q", p, off, want)
					}
				}
			}
		})
	}
}

// TestCacheReadmitsAsSoonAsThereIsRoom checks that pass-through is per write
// rather than a mode the cache falls into: the chunk after the one that could
// not be kept is offered to the cache again.
func TestCacheReadmitsAsSoonAsThereIsRoom(t *testing.T) {
	content := sampleData1
	c := newFailingCache(failOnWrite, syscall.ENOSPC)
	b := newBlobWithCache(int64(len(content)), sampleChunkSize,
		multiRoundTripper(t, []byte(content), allowMultiRange(true)), c)

	p := make([]byte, sampleChunkSize)
	if _, err := b.ReadAt(p, 0); err != nil && err != io.EOF {
		t.Fatalf("the first read failed: %v", err)
	}
	if _, err := c.Get("dummy"); err == nil {
		t.Fatal("the failing cache kept something")
	}

	// Space appears, and the very next read is cached again.
	c.accept()
	if _, err := b.ReadAt(p, 0); err != nil && err != io.EOF {
		t.Fatalf("the second read failed: %v", err)
	}
	fr := b.getFetcher()
	id := fr.genID(region{0, sampleChunkSize - 1})
	r, err := c.Get(id)
	if err != nil {
		t.Fatalf("the chunk was not cached once there was room for it: %v", err)
	}
	got := make([]byte, sampleChunkSize)
	if _, err := r.ReadAt(got, 0); err != nil && err != io.EOF {
		t.Fatalf("failed to read the re-admitted chunk: %v", err)
	}
	r.Close()
	if want := content[:sampleChunkSize]; !bytes.Equal(got, []byte(want)) {
		t.Errorf("the re-admitted chunk holds %q; want %q", got, want)
	}
}

// TestFetchFailureIsStillAReadFailure is the other half of the claim: the read
// is only insulated from the cache. If the bytes never arrive from the
// registry there is nothing to serve, and that must still be an error.
func TestFetchFailureIsStillAReadFailure(t *testing.T) {
	content := sampleData1
	c := newFailingCache(failNever, nil)
	b := newBlobWithCache(int64(len(content)), sampleChunkSize, failRoundTripper(), c)
	if _, err := b.ReadAt(make([]byte, sampleChunkSize), 0); err == nil {
		t.Fatal("a read whose fetch failed returned no error")
	}
}

// TestConcurrentReadsSurviveAFailingCacheWrite covers the path a joined caller
// takes. Callers that arrive while someone else is fetching the same range
// normally take the result out of the cache - which is exactly what a chunk
// that could not be cached is not in. They must still get their bytes.
func TestConcurrentReadsSurviveAFailingCacheWrite(t *testing.T) {
	content := strings.Repeat("0123456789", 32)
	c := newFailingCache(failOnWrite, syscall.ENOSPC)
	b := newBlobWithCache(int64(len(content)), sampleChunkSize,
		multiRoundTripper(t, []byte(content), allowMultiRange(true)), c)

	const readers = 16
	var wg sync.WaitGroup
	errs := make([]error, readers)
	got := make([][]byte, readers)
	start := make(chan struct{})
	wg.Add(readers)
	for k := 0; k < readers; k++ {
		go func() {
			defer wg.Done()
			<-start
			p := make([]byte, len(content))
			_, err := b.ReadAt(p, 0)
			errs[k], got[k] = err, p
		}()
	}
	close(start)
	wg.Wait()

	for k := 0; k < readers; k++ {
		if errs[k] != nil && errs[k] != io.EOF {
			t.Errorf("reader %d failed although only the cache was broken: %v", k, errs[k])
			continue
		}
		if !bytes.Equal(got[k], []byte(content)) {
			t.Errorf("reader %d got the wrong bytes", k)
		}
	}
}

// TestJoinedCallerIsServedAChunkThatCouldNotBeCached is the interaction between
// pass-through and the singleflight group, which is the one place where a chunk
// that could not be cached affects somebody other than the caller who fetched
// it.
//
// A caller that arrives while an identical range is already being fetched joins
// that fetch instead of issuing its own, and then takes the result out of the
// cache - which is exactly where a chunk that could not be cached is not. It
// must still get its bytes, at the price of fetching the range again.
//
// The join is proved rather than assumed: the leader is held inside the round
// tripper, and while it is held the request count must stay at one even though
// the second caller is running. A caller that had not joined would have issued
// its own request there and then.
func TestJoinedCallerIsServedAChunkThatCouldNotBeCached(t *testing.T) {
	content := sampleData1
	c := newFailingCache(failOnWrite, syscall.ENOSPC)

	var (
		requests atomic.Int64
		release  = make(chan struct{})
		inner    = multiRoundTripper(t, []byte(content), allowMultiRange(true))
	)
	held := RoundTripFunc(func(req *http.Request) *http.Response {
		if requests.Add(1) == 1 {
			<-release // hold the first fetch open
		}
		return inner(req)
	})
	b := newBlobWithCache(int64(len(content)), sampleChunkSize, held, c)

	read := func(out *[]byte, err *error) func() {
		return func() {
			p := make([]byte, len(content))
			_, e := b.ReadAt(p, 0)
			*out, *err = p, e
		}
	}

	var (
		wg                     sync.WaitGroup
		leaderBuf, followerBuf []byte
		leaderErr, followerErr error
	)
	wg.Add(1)
	go func() { defer wg.Done(); read(&leaderBuf, &leaderErr)() }()

	waitFor(t, "the leader to reach the registry", func() bool { return requests.Load() == 1 })

	wg.Add(1)
	go func() { defer wg.Done(); read(&followerBuf, &followerErr)() }()

	// Give the second caller time to reach the singleflight group and block
	// on it. If it had not joined, it would have made its own request by now
	// and the count would have moved.
	time.Sleep(200 * time.Millisecond)
	if n := requests.Load(); n != 1 {
		t.Fatalf("%d requests were in flight while the leader was held; the second caller did not join", n)
	}

	close(release)
	wg.Wait()

	for _, tc := range []struct {
		name string
		got  []byte
		err  error
	}{
		{"leader", leaderBuf, leaderErr},
		{"joined caller", followerBuf, followerErr},
	} {
		if tc.err != nil && tc.err != io.EOF {
			t.Errorf("%s failed although only the cache was broken: %v", tc.name, tc.err)
			continue
		}
		if !bytes.Equal(tc.got, []byte(content)) {
			t.Errorf("%s got %q; want %q", tc.name, tc.got, content)
		}
	}

	// And the documented price: the joined caller found nothing in the cache
	// to copy, so it fetched the range itself rather than failing.
	if n := requests.Load(); n < 2 {
		t.Errorf("the range was fetched %d time(s); the joined caller should have had to refetch it", n)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}
