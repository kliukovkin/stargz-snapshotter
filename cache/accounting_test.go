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
	"io"
	"path/filepath"
	"sync"
	"testing"
)

// recorder is a test Accountant that records what the cache reports to it.
type recorder struct {
	mu         sync.Mutex
	added      map[string]int64
	accessed   []string
	removedAll []string
	pins       int
	maxPins    int
	reclaims   int
	// freed is what Reclaim reports back, so that a test can say whether
	// there is any point retrying a write that ran out of space.
	freed int64
}

func newRecorder() *recorder {
	return &recorder{added: map[string]int64{}}
}

func (r *recorder) Added(path string, size int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.added[path] = size
}

func (r *recorder) Accessed(path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.accessed = append(r.accessed, path)
}

func (r *recorder) RemovedAll(dir string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removedAll = append(r.removedAll, dir)
}

func (r *recorder) Pin(path string) func() {
	r.mu.Lock()
	r.pins++
	if r.pins > r.maxPins {
		r.maxPins = r.pins
	}
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		r.pins--
		r.mu.Unlock()
	}
}

func (r *recorder) Reclaim() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reclaims++
	return r.freed
}

func (r *recorder) snapshot() recorder {
	r.mu.Lock()
	defer r.mu.Unlock()
	added := make(map[string]int64, len(r.added))
	for k, v := range r.added {
		added[k] = v
	}
	return recorder{
		added:      added,
		accessed:   append([]string(nil), r.accessed...),
		removedAll: append([]string(nil), r.removedAll...),
		pins:       r.pins,
		maxPins:    r.maxPins,
		reclaims:   r.reclaims,
		freed:      r.freed,
	}
}

func TestDirectoryCacheAccounting(t *testing.T) {
	const key = "0123456789abcdef"
	data := []byte(sampleData)

	tests := []struct {
		name string
		run  func(t *testing.T, dir string, c BlobCache)

		wantAdded      map[string]int64
		wantAccessed   int
		wantRemovedAll bool
	}{
		{
			name: "a_committed_chunk_is_reported_with_its_size",
			run: func(t *testing.T, dir string, c BlobCache) {
				writeChunk(t, c, key, data)
			},
			wantAdded: map[string]int64{key: int64(len(data))},
		},
		{
			name: "an_aborted_write_is_not_reported",
			run: func(t *testing.T, dir string, c BlobCache) {
				w, err := c.Add(key)
				if err != nil {
					t.Fatalf("failed to add: %v", err)
				}
				if _, err := w.Write(data); err != nil {
					t.Fatalf("failed to write: %v", err)
				}
				if err := w.Abort(); err != nil {
					t.Fatalf("failed to abort: %v", err)
				}
				w.Close()
			},
		},
		{
			name: "every_read_is_reported_as_an_access",
			run: func(t *testing.T, dir string, c BlobCache) {
				writeChunk(t, c, key, data)
				for i := 0; i < 3; i++ {
					readChunk(t, c, key, len(data))
				}
			},
			wantAdded:    map[string]int64{key: int64(len(data))},
			wantAccessed: 3,
		},
		{
			name: "closing_the_cache_reports_the_whole_directory",
			run: func(t *testing.T, dir string, c BlobCache) {
				writeChunk(t, c, key, data)
				if err := c.Close(); err != nil {
					t.Fatalf("failed to close cache: %v", err)
				}
			},
			wantAdded:      map[string]int64{key: int64(len(data))},
			wantRemovedAll: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			r := newRecorder()
			c, err := NewDirectoryCache(dir, DirectoryCacheConfig{
				SyncAdd:    true,
				Accountant: r,
			})
			if err != nil {
				t.Fatalf("failed to make cache: %v", err)
			}

			tt.run(t, dir, c)
			got := r.snapshot()

			want := make(map[string]int64, len(tt.wantAdded))
			for k, size := range tt.wantAdded {
				want[filepath.Join(dir, k[:2], k)] = size
			}
			if len(got.added) != len(want) {
				t.Fatalf("got %d chunks reported as added; want %d", len(got.added), len(want))
			}
			for path, size := range want {
				if got.added[path] != size {
					t.Errorf("chunk %q: reported size %d; want %d", path, got.added[path], size)
				}
			}
			if len(got.accessed) != tt.wantAccessed {
				t.Errorf("got %d accesses reported; want %d", len(got.accessed), tt.wantAccessed)
			}
			if removed := len(got.removedAll) > 0; removed != tt.wantRemovedAll {
				t.Errorf("got directory removal reported = %v; want %v", removed, tt.wantRemovedAll)
			}
			// Whatever happened, no fetch may be left looking like it
			// is still in flight.
			if got.pins != 0 {
				t.Errorf("got %d pins still held; want none", got.pins)
			}
			if tt.wantAdded != nil && got.maxPins == 0 {
				t.Error("a write was never reported as an in-flight fetch")
			}
		})
	}
}

func writeChunk(t *testing.T, c BlobCache, key string, data []byte) {
	t.Helper()
	w, err := c.Add(key)
	if err != nil {
		t.Fatalf("failed to add: %v", err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatalf("failed to write: %v", err)
	}
	if err := w.Commit(); err != nil {
		t.Fatalf("failed to commit: %v", err)
	}
	w.Close()
}

func readChunk(t *testing.T, c BlobCache, key string, size int) {
	t.Helper()
	r, err := c.Get(key)
	if err != nil {
		t.Fatalf("failed to get: %v", err)
	}
	defer r.Close()
	if _, err := r.ReadAt(make([]byte, size), 0); err != nil && err != io.EOF {
		t.Fatalf("failed to read: %v", err)
	}
}
