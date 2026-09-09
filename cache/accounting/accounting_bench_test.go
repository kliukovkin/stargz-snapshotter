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
	"testing"
	"time"
)

func benchPaths(root string, n int) []string {
	paths := make([]string, n)
	for i := range paths {
		key := fmt.Sprintf("%064x", i)
		paths[i] = filepath.Join(root, FSCacheDirname, "bench", key[:2], key)
	}
	return paths
}

// BenchmarkIndexCommit measures the cost of an update all the way to disk,
// which is what the background writer sustains. It is the other half of the
// picture from the cache-side benchmarks, which measure only what the caller
// pays.
func BenchmarkIndexCommit(b *testing.B) {
	root := b.TempDir()
	i, err := New(Config{
		Root: root,
		// Nothing may be dropped, and the flush must be driven by the
		// batch filling up rather than by the timer.
		QueueSize:     b.N + 16,
		FlushInterval: time.Hour,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer i.Close()
	i.sync()

	paths := benchPaths(root, 4096)
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		i.Added(paths[n%len(paths)], 50000)
	}
	i.sync()
	b.StopTimer()

	if dropped := i.Stats().Dropped; dropped != 0 {
		b.Fatalf("%d updates were dropped; the benchmark measured the wrong thing", dropped)
	}
}

// BenchmarkIndexHotPath measures what an update costs the caller - the cache
// operation being accounted for - as opposed to what it costs to commit. The
// two differ because updates are handed to a background writer.
func BenchmarkIndexHotPath(b *testing.B) {
	root := b.TempDir()
	i, err := New(Config{Root: root})
	if err != nil {
		b.Fatal(err)
	}
	defer i.Close()
	i.sync()

	paths := benchPaths(root, 4096)
	// This drives updates far faster than any cache could, so the queue
	// stays full and most updates are dropped. The drop rate is reported
	// alongside the timing, because a dropped update is cheaper than a
	// queued one.
	report := func(b *testing.B, before int64) {
		b.ReportMetric(float64(i.Stats().Dropped-before)/float64(b.N), "dropped/op")
	}
	b.Run("Added", func(b *testing.B) {
		before := i.Stats().Dropped
		for n := 0; n < b.N; n++ {
			i.Added(paths[n%len(paths)], 50000)
		}
		report(b, before)
	})
	b.Run("Accessed", func(b *testing.B) {
		before := i.Stats().Dropped
		for n := 0; n < b.N; n++ {
			i.Accessed(paths[n%len(paths)])
		}
		report(b, before)
	})
	b.Run("Pin", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			i.Pin(paths[n%len(paths)])()
		}
	})
}

// BenchmarkIndexRebuild measures the per-chunk cost of the rebuild scan: the
// path an existing installation takes the first time accounting is enabled,
// and the recovery path after an unclean shutdown.
func BenchmarkIndexRebuild(b *testing.B) {
	root := b.TempDir()
	for n := 0; n < b.N; n++ {
		key := fmt.Sprintf("%064x", n)
		p := filepath.Join(root, FSCacheDirname, "bench", key[:2], key)
		if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
			b.Fatal(err)
		}
		if err := os.WriteFile(p, nil, 0600); err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	i, err := New(Config{Root: root, ForceRebuild: true, FlushInterval: time.Hour})
	if err != nil {
		b.Fatal(err)
	}
	i.sync()
	b.StopTimer()
	defer i.Close()

	if got := i.Stats().ByType[CacheTypeFS].Count; got != int64(b.N) {
		b.Fatalf("scan found %d chunks; want %d", got, b.N)
	}
}
