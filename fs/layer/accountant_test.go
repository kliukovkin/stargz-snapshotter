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

package layer

import (
	"io"
	"testing"

	"github.com/containerd/stargz-snapshotter/cache/accounting"
	"github.com/containerd/stargz-snapshotter/fs/config"
	cachemetrics "github.com/containerd/stargz-snapshotter/fs/metrics/cache"
)

// TestASecondSnapshotterRunsWithoutTakingTheIndexAway is the F3 wiring test.
//
// A process that loses the bolt lock race is running without accounting and
// without eviction, which used to be indistinguishable from accounting being
// switched off - and worse, the loser used to rename the winner's healthy
// database to .corrupt and rebuild by scanning. Now it leaves the index alone,
// carries on without one, and says so on the counter.
func TestASecondSnapshotterRunsWithoutTakingTheIndexAway(t *testing.T) {
	root := t.TempDir()
	cfg := config.Config{}
	cfg.CacheAccounting.Enable = true

	first := newAccountant(root, cfg)
	if first == nil {
		t.Fatal("the first process could not open the index")
	}
	defer first.(io.Closer).Close()

	before := indexLockLostCount(t)

	second := newAccountant(root, cfg)
	if second != nil {
		t.Error("the second process took an index that another one holds")
		second.(io.Closer).Close()
	}
	if after := indexLockLostCount(t); after != before+1 {
		t.Errorf("stargz_cache_index_lock_lost_total moved from %v to %v; want +1", before, after)
	}
}

// TestAnAccountantStillOpensWhenNothingHoldsTheIndex guards the other direction:
// the lock check must not have made the ordinary path fail.
func TestAnAccountantStillOpensWhenNothingHoldsTheIndex(t *testing.T) {
	root := t.TempDir()
	cfg := config.Config{}
	cfg.CacheAccounting.Enable = true

	a := newAccountant(root, cfg)
	if a == nil {
		t.Fatal("accounting was not enabled on an unheld index")
	}
	if _, ok := a.(*accounting.Index); !ok {
		t.Errorf("newAccountant returned a %T; want an accounting index", a)
	}
	if err := a.(io.Closer).Close(); err != nil {
		t.Fatalf("failed to close the index: %v", err)
	}
}

func indexLockLostCount(t *testing.T) float64 {
	t.Helper()
	return cachemetrics.IndexLockLostForTest()
}
