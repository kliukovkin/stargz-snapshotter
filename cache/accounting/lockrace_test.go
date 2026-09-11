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
	"sync/atomic"
	"testing"
	"time"
)

// TestReopenLoopNeverLosesAccounting is the v6 C1 regression, at the level this
// package can reach.
//
// The FUSE manager replaces its filesystem on every snapshotter reconnect, and
// each replacement opens a new index over the same database. v6 found the
// replacement being constructed before its predecessor was released, so the
// newcomer lost the lock, `newAccountant` returned nil, and the node ran with a
// configured budget and nothing evicting. The ordering is fixed in fusemanager;
// this asserts the property that matters from here: a loop of replacements, done
// in the correct order, never once yields an index that failed to open.
func TestReopenLoopNeverLosesAccounting(t *testing.T) {
	root := t.TempDir()
	c := chunk{CacheTypeHTTP, "aaa", "1111", 100}
	c.write(t, root)

	const restarts = 20
	var cur *Index
	for n := 0; n < restarts; n++ {
		// Exactly the manager's sequence: release what is current, then
		// construct the replacement.
		if cur != nil {
			if err := cur.Close(); err != nil {
				t.Fatalf("restart %d: closing the outgoing index: %v", n, err)
			}
		}
		next, err := New(Config{Root: root, FlushInterval: time.Hour})
		if err != nil {
			t.Fatalf("restart %d of %d: the replacement index failed to open: %v\n"+
				"a nil accountant here is a node with a budget and no eviction",
				n, restarts, err)
		}
		cur = next
	}
	if cur == nil {
		t.Fatal("no index survived the loop")
	}
	cur.sync()
	checkTotals(t, cur.Stats(), CacheTypeHTTP, 100, 1)
	if err := cur.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestConstructBeforeReleaseIsWhatBreaks documents the defect this fix removes,
// by doing it the wrong way round on purpose. It is the control for the test
// above: without it, that test passes on the broken ordering too, and proves
// nothing.
func TestConstructBeforeReleaseIsWhatBreaks(t *testing.T) {
	root := t.TempDir()
	chunk{CacheTypeHTTP, "aaa", "1111", 100}.write(t, root)

	first, err := New(Config{Root: root, FlushInterval: time.Hour, OpenAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	// Construct-then-release: the newcomer meets an incumbent, exactly as
	// Init used to arrange.
	_, err = New(Config{Root: root, FlushInterval: time.Hour, OpenAttempts: 1})
	if !errors.Is(err, ErrIndexLocked) {
		t.Fatalf("opening a second index over a live one returned %v; want ErrIndexLocked.\n"+
			"if this stops failing, the lock no longer protects the index and the "+
			"ordering fix in fusemanager is no longer load-bearing", err)
	}
}

// TestOpenRetriesUntilTheIncumbentReleases: ordering is fixed in one caller, and
// the retry is what keeps a different caller - or a crashed process whose
// cleanup has not finished - from producing the same outage.
func TestOpenRetriesUntilTheIncumbentReleases(t *testing.T) {
	root := t.TempDir()
	chunk{CacheTypeHTTP, "aaa", "1111", 100}.write(t, root)

	incumbent, err := New(Config{Root: root, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}

	var retries atomic.Int64
	prev := OnIndexLockRetry
	OnIndexLockRetry = func() { retries.Add(1) }
	t.Cleanup(func() { OnIndexLockRetry = prev })

	// Let go only after the first attempt has already given up.
	//
	// openDB hands bolt a 3 s timeout of its own, which absorbs any handover
	// shorter than that without a retry being needed - so a test that
	// releases quickly proves nothing about the retry. Releasing at 4 s is
	// what puts the second attempt on the path.
	go func() {
		time.Sleep(4 * time.Second)
		incumbent.Close()
	}()

	start := time.Now()
	next, err := New(Config{
		Root: root, FlushInterval: time.Hour,
		OpenAttempts: 6, OpenRetryDelay: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("the index never opened despite the holder releasing after %v: %v",
			time.Since(start), err)
	}
	defer next.Close()

	if retries.Load() == 0 {
		t.Error("the index opened without retrying, so this run did not exercise the retry path")
	}
	t.Logf("opened after %d retries in %v", retries.Load(), time.Since(start).Round(time.Millisecond))
}

// TestOpenGivesUpAfterItsBudget: the retry is bounded. An index held by a
// process that is not going away must not stall filesystem construction
// indefinitely - the caller has a documented degraded mode, and reaching it
// promptly is better than hanging.
func TestOpenGivesUpAfterItsBudget(t *testing.T) {
	root := t.TempDir()
	incumbent, err := New(Config{Root: root, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer incumbent.Close()

	start := time.Now()
	_, err = New(Config{
		Root: root, FlushInterval: time.Hour,
		OpenAttempts: 3, OpenRetryDelay: 100 * time.Millisecond,
	})
	elapsed := time.Since(start)
	if !errors.Is(err, ErrIndexLocked) {
		t.Fatalf("got %v; want ErrIndexLocked after the retry budget", err)
	}
	// Three attempts at a 3s open timeout each, plus two 100ms waits. The
	// bound worth asserting is that it returns rather than that it is fast.
	if elapsed > 30*time.Second {
		t.Errorf("gave up after %v, which is long enough to look like a hang", elapsed)
	}
}
