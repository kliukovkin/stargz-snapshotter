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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// chunk describes a cached chunk in terms of the on-disk layout the directory
// cache produces: <root>/<cache type>/<directory>/<first two bytes of the
// key>/<key>.
type chunk struct {
	cacheType CacheType
	dir       string
	key       string
	size      int64
}

func (c chunk) path(root string) string {
	return filepath.Join(root, c.cacheType.String(), c.dir, c.key[:2], c.key)
}

// write materializes the chunk on disk, as the directory cache would.
func (c chunk) write(t *testing.T, root string) string {
	t.Helper()
	p := c.path(root)
	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		t.Fatalf("failed to create cache directory: %v", err)
	}
	if err := os.WriteFile(p, make([]byte, c.size), 0600); err != nil {
		t.Fatalf("failed to write cache file: %v", err)
	}
	return p
}

func newTestIndex(t *testing.T, root string) *Index {
	t.Helper()
	i, err := New(Config{Root: root, FlushInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("failed to open index: %v", err)
	}
	t.Cleanup(func() { i.Close() })
	i.sync()
	return i
}

func checkTotals(t *testing.T, s Stats, cacheType CacheType, wantBytes, wantCount int64) {
	t.Helper()
	got := s.ByType[cacheType]
	if got.Bytes != wantBytes || got.Count != wantCount {
		t.Errorf("%s: got %d bytes in %d chunks; want %d bytes in %d chunks",
			cacheType, got.Bytes, got.Count, wantBytes, wantCount)
	}
}

func TestIndexAccounting(t *testing.T) {
	tests := []struct {
		name string
		// run performs the cache activity being accounted for.
		run func(t *testing.T, root string, i *Index)

		wantHTTPBytes, wantHTTPCount int64
		wantFSBytes, wantFSCount     int64
	}{
		{
			name: "empty",
			run:  func(t *testing.T, root string, i *Index) {},
		},
		{
			name: "added_chunks_are_counted_per_cache_type",
			run: func(t *testing.T, root string, i *Index) {
				for _, c := range []chunk{
					{CacheTypeHTTP, "aaa", "1111", 100},
					{CacheTypeHTTP, "aaa", "2222", 200},
					{CacheTypeFS, "bbb", "3333", 400},
				} {
					i.Added(c.path(root), c.size)
				}
			},
			wantHTTPBytes: 300, wantHTTPCount: 2,
			wantFSBytes: 400, wantFSCount: 1,
		},
		{
			name: "the_same_chunk_added_twice_is_counted_once",
			run: func(t *testing.T, root string, i *Index) {
				c := chunk{CacheTypeHTTP, "aaa", "1111", 100}
				i.Added(c.path(root), c.size)
				i.sync()
				i.Added(c.path(root), 250) // rewritten, e.g. a larger region
			},
			wantHTTPBytes: 250, wantHTTPCount: 1,
		},
		{
			name: "the_same_key_in_two_directories_is_two_chunks",
			run: func(t *testing.T, root string, i *Index) {
				// Chunk keys are only unique within one cache
				// directory; the same layer fetched again after a
				// restart gets a fresh directory.
				for _, dir := range []string{"aaa", "bbb"} {
					c := chunk{CacheTypeHTTP, dir, "1111", 100}
					i.Added(c.path(root), c.size)
				}
			},
			wantHTTPBytes: 200, wantHTTPCount: 2,
		},
		{
			// Enough chunks that the removal has to walk more than
			// one page of the index, and a neighbouring directory
			// that must survive it.
			name: "removing_a_directory_takes_all_of_its_chunks_back",
			run: func(t *testing.T, root string, i *Index) {
				i.Added(chunk{CacheTypeFS, "keep", "1111", 10}.path(root), 10)
				for n := 0; n < 500; n++ {
					c := chunk{CacheTypeFS, "drop", fmt.Sprintf("%064x", n), 200}
					i.Added(c.path(root), c.size)
				}
				i.sync()
				i.RemovedAll(filepath.Join(root, FSCacheDirname, "drop"))
			},
			wantFSBytes: 10, wantFSCount: 1,
		},
		{
			name: "accessing_an_unknown_chunk_adds_nothing",
			run: func(t *testing.T, root string, i *Index) {
				c := chunk{CacheTypeHTTP, "aaa", "1111", 100}
				i.Accessed(c.path(root))
			},
		},
		{
			name: "paths_outside_the_cache_trees_are_ignored",
			run: func(t *testing.T, root string, i *Index) {
				i.Added(filepath.Join(root, "snapshotter", "aa", "bb"), 999)
				i.Added(filepath.Join(root, DBName), 999)
				i.Added(filepath.Join(filepath.Dir(root), "elsewhere", "aa", "bb"), 999)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			i := newTestIndex(t, root)
			tt.run(t, root, i)
			i.sync()

			s := i.Stats()
			checkTotals(t, s, CacheTypeHTTP, tt.wantHTTPBytes, tt.wantHTTPCount)
			checkTotals(t, s, CacheTypeFS, tt.wantFSBytes, tt.wantFSCount)
			if s.Dropped != 0 {
				t.Errorf("got %d dropped updates; want none", s.Dropped)
			}
			if s.Rebuilding {
				t.Error("index still reports a rebuild in progress")
			}
		})
	}
}

func TestIndexAccessUpdatesChunkAge(t *testing.T) {
	root := t.TempDir()
	i := newTestIndex(t, root)

	c := chunk{CacheTypeFS, "aaa", "1111", 100}
	old := time.Now().Add(-2 * time.Hour)
	i.send(op{kind: opAdd, key: mustKey(t, i, c.path(root)), size: c.size, at: old.Unix()})
	i.sync()

	if got := ageBucketsOf(i, CacheTypeFS); len(got) != 1 || got[i.bucketOf(old.Unix())] != 1 {
		t.Fatalf("chunk did not land in the bucket of its last access: %v", got)
	}

	i.Accessed(c.path(root))
	i.sync()

	now := time.Now().Unix()
	got := ageBucketsOf(i, CacheTypeFS)
	if len(got) != 1 || got[i.bucketOf(now)] != 1 {
		t.Fatalf("access did not move the chunk to the current bucket: %v", got)
	}
	checkTotals(t, i.Stats(), CacheTypeFS, 100, 1)
}

func mustKey(t *testing.T, i *Index, p string) string {
	t.Helper()
	k, ok := i.key(p)
	if !ok {
		t.Fatalf("path %q is not an index key", p)
	}
	return k
}

func ageBucketsOf(i *Index, t CacheType) map[int64]int64 {
	return i.Stats().ByType[t].AgeBuckets
}

func TestIndexRebuild(t *testing.T) {
	chunks := []chunk{
		{CacheTypeHTTP, "aaa", "1111", 100},
		{CacheTypeHTTP, "aaa", "2222", 200},
		{CacheTypeHTTP, "bbb", "3333", 300},
		{CacheTypeFS, "ccc", "4444", 400},
	}

	tests := []struct {
		name string
		// prepare runs against a cache tree that already holds chunks,
		// and leaves the index in the state under test.
		prepare      func(t *testing.T, root string)
		wantRebuilds int64
	}{
		{
			name:         "no_index_yet",
			prepare:      func(t *testing.T, root string) {},
			wantRebuilds: 1,
		},
		{
			name: "unreadable_index",
			prepare: func(t *testing.T, root string) {
				// Not a bolt database at all.
				if err := os.WriteFile(filepath.Join(root, DBName), []byte("not a database"), 0600); err != nil {
					t.Fatal(err)
				}
			},
			wantRebuilds: 1,
		},
		{
			name: "index_truncated_mid_file",
			prepare: func(t *testing.T, root string) {
				buildIndex(t, root)
				p := filepath.Join(root, DBName)
				fi, err := os.Stat(p)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Truncate(p, fi.Size()/3); err != nil {
					t.Fatal(err)
				}
			},
			wantRebuilds: 1,
		},
		{
			name: "index_misses_a_cache_directory",
			prepare: func(t *testing.T, root string) {
				buildIndex(t, root)
				// A directory appears that the index has never
				// seen - what a cache left behind by a previous
				// process looks like.
				extra := chunk{CacheTypeHTTP, "ddd", "5555", 500}
				extra.write(t, root)
			},
			wantRebuilds: 1,
		},
		{
			name: "index_is_current",
			prepare: func(t *testing.T, root string) {
				buildIndex(t, root)
			},
			wantRebuilds: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			var want int64
			for _, c := range chunks {
				c.write(t, root)
				want += c.size
			}
			tt.prepare(t, root)

			// Whatever ended up on disk is the truth the index has
			// to converge on.
			wantBytes, wantCount := treeTotals(t, root)

			i := newTestIndex(t, root)
			s := i.Stats()
			if s.Rebuilds != tt.wantRebuilds {
				t.Errorf("got %d rebuilds; want %d", s.Rebuilds, tt.wantRebuilds)
			}
			var gotBytes, gotCount int64
			for _, ts := range s.ByType {
				gotBytes += ts.Bytes
				gotCount += ts.Count
			}
			if gotBytes != wantBytes || gotCount != wantCount {
				t.Errorf("index reports %d bytes in %d chunks; cache tree holds %d bytes in %d chunks",
					gotBytes, gotCount, wantBytes, wantCount)
			}
		})
	}
}

// buildIndex opens an index over root, lets it scan, and closes it again, so
// that the caller starts from a complete and current index.
func buildIndex(t *testing.T, root string) {
	t.Helper()
	i, err := New(Config{Root: root, FlushInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("failed to open index: %v", err)
	}
	i.sync()
	if err := i.Close(); err != nil {
		t.Fatalf("failed to close index: %v", err)
	}
}

// treeTotals is the answer the index is supposed to produce, computed the slow
// way.
func treeTotals(t *testing.T, root string) (bytes, count int64) {
	t.Helper()
	for _, ct := range CacheTypes() {
		dir := filepath.Join(root, ct.String())
		err := filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() || !info.Mode().IsRegular() {
				return nil
			}
			if strings.Contains(p, string(filepath.Separator)+wipDirname+string(filepath.Separator)) {
				return nil
			}
			bytes += info.Size()
			count++
			return nil
		})
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
	}
	return bytes, count
}

func TestIndexSurvivesRestartWithoutRescanning(t *testing.T) {
	root := t.TempDir()
	chunks := []chunk{
		{CacheTypeHTTP, "aaa", "1111", 100},
		{CacheTypeFS, "bbb", "2222", 200},
	}

	first, err := New(Config{Root: root, FlushInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	first.sync()
	for _, c := range chunks {
		c.write(t, root)
		first.Added(c.path(root), c.size)
	}
	first.sync()
	if err := first.Close(); err != nil {
		t.Fatalf("failed to close index: %v", err)
	}

	second := newTestIndex(t, root)
	s := second.Stats()
	if s.Rebuilds != 0 {
		t.Errorf("got %d rebuilds; want the stored index to be reused", s.Rebuilds)
	}
	checkTotals(t, s, CacheTypeHTTP, 100, 1)
	checkTotals(t, s, CacheTypeFS, 200, 1)
}

// A snapshotter restarted onto a full cache has to report it before anything
// reads from that cache, so loading a stored index must publish what it loaded
// without waiting for cache activity to push it out.
func TestIndexReportsALoadedIndexWithoutAnyCacheActivity(t *testing.T) {
	root := t.TempDir()
	c := chunk{CacheTypeHTTP, "aaa", "1111", 100}
	c.write(t, root)
	buildIndex(t, root)

	i, err := New(Config{Root: root, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer i.Close()

	// Deliberately no sync and no cache operation: waiting only for startup
	// to finish is all a running snapshotter would do.
	deadline := time.Now().Add(30 * time.Second)
	for i.Stats().Rebuilding {
		if time.Now().After(deadline) {
			t.Fatal("index never finished starting up")
		}
		time.Sleep(time.Millisecond)
	}

	s := i.Stats()
	if s.Rebuilds != 0 {
		t.Errorf("got %d rebuilds; want the stored index to be reused", s.Rebuilds)
	}
	checkTotals(t, s, CacheTypeHTTP, 100, 1)
}

func TestIndexRebuildSkipsWorkInProgress(t *testing.T) {
	root := t.TempDir()
	chunk{CacheTypeFS, "aaa", "1111", 100}.write(t, root)

	// The directory cache stages writes under "wip" before committing
	// them; those bytes are not cached content.
	wip := filepath.Join(root, FSCacheDirname, "aaa", wipDirname)
	if err := os.MkdirAll(wip, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wip, "2222-9999"), make([]byte, 4096), 0600); err != nil {
		t.Fatal(err)
	}

	i := newTestIndex(t, root)
	checkTotals(t, i.Stats(), CacheTypeFS, 100, 1)
}

func TestIndexPins(t *testing.T) {
	root := t.TempDir()
	i := newTestIndex(t, root)
	c := chunk{CacheTypeHTTP, "aaa", "1111", 100}

	if got := i.Pinned(); got != 0 {
		t.Fatalf("got %d pins on a fresh index; want 0", got)
	}
	unpin := i.Pin(c.path(root))
	if got := i.Pinned(); got != 1 {
		t.Fatalf("got %d pins after pinning; want 1", got)
	}
	// Two fetchers can be in flight for the same chunk; the pin must
	// survive until the last of them is done.
	unpin2 := i.Pin(c.path(root))
	unpin()
	unpin() // releasing twice must not release someone else's pin
	if got := i.Pinned(); got != 1 {
		t.Fatalf("got %d pins with one fetch still in flight; want 1", got)
	}
	unpin2()
	if got := i.Pinned(); got != 0 {
		t.Fatalf("got %d pins after the last fetch finished; want 0", got)
	}
}

func TestIndexDropsUpdatesRatherThanBlocking(t *testing.T) {
	root := t.TempDir()
	i, err := New(Config{Root: root, QueueSize: 1, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer i.Close()

	// The writer is idle on an hour-long flush timer, so the queue fills
	// immediately. Every one of these must return without waiting.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for n := 0; n < 10000; n++ {
			i.Added(filepath.Join(root, HTTPCacheDirname, "aaa", "11", "1111"), 1)
		}
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("accounting blocked the caller when its queue was full")
	}
	if i.Stats().Dropped == 0 {
		t.Error("updates were discarded but not counted")
	}
}

func TestIndexKeys(t *testing.T) {
	// key does no I/O, so this needs no database and no writer behind it.
	const root = "/var/lib/containerd-stargz-grpc/stargz"
	i := &Index{cfg: Config{Root: root}, rootPrefix: root + "/"}

	tests := []struct {
		path string
		want string // empty means the path is not accounted for
	}{
		{root + "/httpcache/tmp123/ab/abcdef", "httpcache/tmp123/ab/abcdef"},
		{root + "/fscache/tmp456/01/0123", "fscache/tmp456/01/0123"},
		// Not one of the two accounted cache trees.
		{root + "/snapshotter/1/fs/file", ""},
		{root + "/" + DBName, ""},
		// Outside the root, including a sibling whose name merely
		// starts with it.
		{"/var/lib/containerd-stargz-grpc/stargz-other/httpcache/a/bb/cc", ""},
		{"/tmp/httpcache/a/bb/cc", ""},
		// Nothing may climb out of the root.
		{root + "/httpcache/../../etc/passwd", ""},
	}
	for _, tt := range tests {
		got, ok := i.key(tt.path)
		if !ok {
			got = ""
		}
		if got != tt.want {
			t.Errorf("key(%q) = %q; want %q", tt.path, got, tt.want)
		}
	}
}

func TestIndexFiltersRepeatAccesses(t *testing.T) {
	i := &Index{}
	const (
		key   = "fscache/aaa/11/1111111111111111111111111111111111111111111111111111111111111111"
		other = "fscache/aaa/22/2222222222222222222222222222222222222222222222222222222222222222"
	)

	if i.seenRecently(key, 100) {
		t.Fatal("the first access to a chunk was filtered out")
	}
	if !i.seenRecently(key, 100) {
		t.Error("a second access in the same bucket was not filtered out")
	}
	if i.seenRecently(key, 101) {
		t.Error("an access in the next bucket was filtered out")
	}
	if i.seenRecently(other, 101) {
		t.Error("the first access to a different chunk was filtered out")
	}
}

func TestIndexAccessesAreStillRecordedOncePerBucket(t *testing.T) {
	root := t.TempDir()
	i := newTestIndex(t, root)
	c := chunk{CacheTypeFS, "aaa", "1111", 100}

	i.Added(c.path(root), c.size)
	for n := 0; n < 100; n++ {
		i.Accessed(c.path(root))
	}
	i.sync()

	// Filtered or not, the chunk is accounted for exactly once and sits in
	// one age bucket.
	checkTotals(t, i.Stats(), CacheTypeFS, 100, 1)
	if got := ageBucketsOf(i, CacheTypeFS); len(got) != 1 {
		t.Errorf("chunk is spread over %d age buckets; want 1", len(got))
	}
}

func TestIndexRejectsRelativeRoot(t *testing.T) {
	if _, err := New(Config{Root: "relative/path"}); err == nil {
		t.Fatal("expected a relative root to be rejected")
	}
}
