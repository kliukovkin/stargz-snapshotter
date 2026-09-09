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
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/containerd/stargz-snapshotter/cache/accounting"
)

// benchChunkSize is the default granularity at which the snapshotter fetches
// and caches chunks (fs/config.BlobConfig.ChunkSize).
const benchChunkSize = 50000

// benchKeys is the number of distinct chunks a benchmark cycles through.
const benchKeys = 1024

func benchKey(n int) string { return fmt.Sprintf("%064x", n) }

// newBenchCache builds a directory cache shaped like the ones the layer
// resolver creates - one temporary directory under <root>/fscache - with
// accounting either off or on.
func newBenchCache(b *testing.B, accounted bool) (BlobCache, func()) {
	b.Helper()
	root := b.TempDir()
	dir := filepath.Join(root, accounting.FSCacheDirname, "bench")
	if err := os.MkdirAll(dir, 0700); err != nil {
		b.Fatal(err)
	}

	cfg := DirectoryCacheConfig{
		SyncAdd: true,
		// The shipped default: the on-memory data cache is off, so
		// every read reaches the file and every write reaches the disk.
		Direct: true,
	}
	stop := func() {}
	if accounted {
		index, err := accounting.New(accounting.Config{
			Root:          root,
			FlushInterval: 100 * time.Millisecond,
		})
		if err != nil {
			b.Fatal(err)
		}
		// Let the startup scan finish before anything is measured.
		for index.Stats().Rebuilding {
			time.Sleep(time.Millisecond)
		}
		cfg.Accountant = index
		stop = func() {
			// Reported alongside the timings: an update discarded
			// because the queue was full costs the caller less
			// than one that is recorded, so a non-zero drop rate
			// makes the per-operation figure optimistic.
			b.ReportMetric(float64(index.Stats().Dropped)/float64(b.N), "dropped/op")
			index.Close()
		}
	}

	c, err := NewDirectoryCache(dir, cfg)
	if err != nil {
		b.Fatal(err)
	}
	return c, stop
}

func benchmarkAdd(b *testing.B, accounted bool) {
	c, stop := newBenchCache(b, accounted)
	defer stop()
	data := make([]byte, benchChunkSize)

	b.SetBytes(benchChunkSize)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w, err := c.Add(benchKey(i % benchKeys))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			b.Fatal(err)
		}
		if err := w.Commit(); err != nil {
			b.Fatal(err)
		}
		w.Close()
	}
	b.StopTimer()
}

func benchmarkGet(b *testing.B, accounted bool) {
	c, stop := newBenchCache(b, accounted)
	defer stop()
	data := make([]byte, benchChunkSize)
	for i := 0; i < benchKeys; i++ {
		w, err := c.Add(benchKey(i))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			b.Fatal(err)
		}
		if err := w.Commit(); err != nil {
			b.Fatal(err)
		}
		w.Close()
	}

	buf := make([]byte, benchChunkSize)
	b.SetBytes(benchChunkSize)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := c.Get(benchKey(i % benchKeys))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := r.ReadAt(buf, 0); err != nil {
			b.Fatal(err)
		}
		r.Close()
	}
	b.StopTimer()
}

// BenchmarkCacheAdd and BenchmarkCacheGet measure what accounting costs the
// cache data path: the same put and get cycle with the index off and on.
func BenchmarkCacheAdd(b *testing.B) {
	b.Run("accounting=off", func(b *testing.B) { benchmarkAdd(b, false) })
	b.Run("accounting=on", func(b *testing.B) { benchmarkAdd(b, true) })
}

func BenchmarkCacheGet(b *testing.B) {
	b.Run("accounting=off", func(b *testing.B) { benchmarkGet(b, false) })
	b.Run("accounting=on", func(b *testing.B) { benchmarkGet(b, true) })
}
