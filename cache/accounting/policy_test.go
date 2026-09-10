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
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The policies are pure functions over an index snapshot, so everything below
// is a table over hand-written snapshots: no index, no cache, no filesystem.

// entry builds one snapshot entry. addedAt and firstHitAt are relative to the
// same base as at, in seconds, and a firstHitAt of 0 means "never read again".
func entry(layer, name string, size, at, addedAt, firstHitAt int64) Entry {
	return Entry{
		Key:        fmt.Sprintf("httpcache/%s/%s/%s", layer, name[:2], name),
		Size:       size,
		At:         at,
		AddedAt:    addedAt,
		FirstHitAt: firstHitAt,
		CacheType:  CacheTypeHTTP,
	}
}

// rank runs one full cycle the way the engine does: order every entry, drop
// the ones the policy refuses, sort, and let the policy select.
func rank(p Policy, t Totals, entries []Entry, need int64) []Entry {
	cycle := p.Start(t)
	cand := make([]Entry, 0, len(entries))
	ords := make(map[string]int64, len(entries))
	for _, e := range entries {
		ord := cycle.Order(e)
		if ord == NeverEvict {
			continue
		}
		ords[e.Key] = ord
		cand = append(cand, e)
	}
	sort.Slice(cand, func(a, b int) bool {
		if ords[cand[a].Key] != ords[cand[b].Key] {
			return ords[cand[a].Key] < ords[cand[b].Key]
		}
		return cand[a].Key < cand[b].Key
	})
	return cycle.Select(cand, need)
}

func names(entries []Entry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Key[strings.LastIndexByte(e.Key, '/')+1:])
	}
	return out
}

func checkVictims(t *testing.T, got []Entry, want []string) {
	t.Helper()
	gotNames := names(got)
	if len(gotNames) != len(want) {
		t.Fatalf("got victims %v; want %v", gotNames, want)
	}
	for n := range want {
		if gotNames[n] != want[n] {
			t.Fatalf("got victims %v; want %v", gotNames, want)
		}
	}
}

func totalsOf(entries []Entry, target int64) Totals {
	t := Totals{ByLayer: make(map[string]LayerTotals), Target: target}
	for _, e := range entries {
		t.Bytes += e.Size
		t.Count++
		lt := t.ByLayer[e.Layer()]
		lt.Bytes += e.Size
		lt.Count++
		t.ByLayer[e.Layer()] = lt
	}
	return t
}

func TestLRUPolicy(t *testing.T) {
	tests := []struct {
		name    string
		entries []Entry
		need    int64
		want    []string
	}{
		{
			name: "oldest first",
			entries: []Entry{
				entry("aaa", "cc000000", 10, 300, 300, 0),
				entry("aaa", "aa000000", 10, 100, 100, 0),
				entry("aaa", "bb000000", 10, 200, 200, 0),
			},
			need: 20,
			want: []string{"aa000000", "bb000000"},
		},
		{
			name: "stops as soon as enough bytes have gone",
			entries: []Entry{
				entry("aaa", "aa000000", 100, 100, 100, 0),
				entry("aaa", "bb000000", 100, 200, 200, 0),
				entry("aaa", "cc000000", 100, 300, 300, 0),
			},
			need: 1,
			want: []string{"aa000000"},
		},
		{
			name: "gives up everything it has when that is not enough",
			entries: []Entry{
				entry("aaa", "aa000000", 10, 100, 100, 0),
				entry("aaa", "bb000000", 10, 200, 200, 0),
			},
			need: 1000,
			want: []string{"aa000000", "bb000000"},
		},
		{
			name: "recency wins over which layer a chunk is in",
			entries: []Entry{
				entry("hot", "aa000000", 10, 900, 100, 200),
				entry("cold", "bb000000", 10, 100, 100, 0),
			},
			need: 5,
			want: []string{"bb000000"},
		},
		{
			name:    "an empty index yields no victims",
			entries: nil,
			need:    1000,
			want:    nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := rank(lruPolicy{}, totalsOf(tt.entries, 0), tt.entries, tt.need)
			checkVictims(t, got, tt.want)
		})
	}
}

func TestTwoQueuePolicy(t *testing.T) {
	const window = 600

	tests := []struct {
		name    string
		entries []Entry
		need    int64
		want    []string
	}{
		{
			name: "probation goes before protected however old it is",
			entries: []Entry{
				// Protected: read again 60s after being cached.
				entry("aaa", "aa000000", 10, 100, 40, 100),
				// Probation: never read again, but much more recent.
				entry("aaa", "bb000000", 10, 9000, 9000, 0),
			},
			need: 5,
			want: []string{"bb000000"},
		},
		{
			name: "within probation the order is still least recently used",
			entries: []Entry{
				entry("aaa", "cc000000", 10, 300, 300, 0),
				entry("aaa", "aa000000", 10, 100, 100, 0),
				entry("aaa", "bb000000", 10, 200, 200, 0),
			},
			need: 25,
			want: []string{"aa000000", "bb000000", "cc000000"},
		},
		{
			name: "protected is evicted once probation runs out",
			entries: []Entry{
				entry("aaa", "aa000000", 10, 500, 100, 200), // protected
				entry("aaa", "bb000000", 10, 900, 100, 300), // protected, more recent
				entry("aaa", "cc000000", 10, 100, 100, 0),   // probation
			},
			need: 25,
			want: []string{"cc000000", "aa000000", "bb000000"},
		},
		{
			name: "a second read outside the window does not promote",
			entries: []Entry{
				// Read again, but window+1 seconds later: a second
				// pass over a large image, not a working set.
				entry("aaa", "aa000000", 10, 100+window+1, 100, 100+window+1),
				entry("aaa", "bb000000", 10, 5000, 4000, 4100), // protected
			},
			need: 5,
			want: []string{"aa000000"},
		},
		{
			name: "a second read exactly on the window boundary promotes",
			entries: []Entry{
				entry("aaa", "aa000000", 10, 100+window, 100, 100+window),
				entry("aaa", "bb000000", 10, 20, 20, 0), // probation
			},
			need: 5,
			want: []string{"bb000000"},
		},
		{
			name: "a sweep dies in probation while the resident set survives",
			entries: append(
				// A working set: cached long ago, read again soon
				// after, read again recently.
				[]Entry{
					entry("server", "0a000000", 10, 10000, 100, 200),
					entry("server", "0b000000", 10, 10001, 100, 250),
					entry("server", "0c000000", 10, 10002, 100, 300),
				},
				// A sweep: written and read once, just now.
				entry("sweep", "f0000000", 10, 20000, 20000, 0),
				entry("sweep", "f1000000", 10, 20001, 20001, 0),
				entry("sweep", "f2000000", 10, 20002, 20002, 0),
			),
			need: 30,
			want: []string{"f0000000", "f1000000", "f2000000"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := twoQueuePolicy{window: window * time.Second}
			got := rank(p, totalsOf(tt.entries, 0), tt.entries, tt.need)
			checkVictims(t, got, tt.want)
		})
	}
}

func TestProportionalPolicy(t *testing.T) {
	tests := []struct {
		name    string
		entries []Entry
		target  int64
		need    int64
		want    []string
	}{
		{
			name: "a layer within its share is never touched",
			entries: []Entry{
				// 800 bytes in "big", 200 in "small", target 1000:
				// an equal share is 500, "small" wants 200, so
				// "big" may keep 800 - nothing is over.
				entry("big", "aa000000", 400, 100, 100, 0),
				entry("big", "ab000000", 400, 200, 200, 0),
				entry("small", "ba000000", 200, 50, 50, 0),
			},
			target: 1000,
			need:   1,
			want:   nil,
		},
		{
			name: "only the over-quota layer gives anything up",
			entries: []Entry{
				entry("big", "aa000000", 100, 100, 100, 0),
				entry("big", "ab000000", 100, 200, 200, 0),
				entry("big", "ac000000", 100, 300, 300, 0),
				entry("big", "ad000000", 100, 400, 400, 0),
				// "small" is far below any equal share, and its
				// chunk is the least recently used of all: plain
				// LRU would take it first.
				entry("small", "ba000000", 100, 1, 1, 0),
			},
			// Target 200: shares are 100 each, "small" wants 100
			// exactly, so "big" is 300 over.
			target: 200,
			need:   300,
			want:   []string{"aa000000", "ab000000", "ac000000"},
		},
		{
			name: "the excess a layer leaves over is redivided",
			entries: []Entry{
				entry("tiny", "aa000000", 10, 1, 1, 0),
				entry("mid", "ba000000", 100, 2, 2, 0),
				entry("mid", "bb000000", 100, 3, 3, 0),
				entry("huge", "ca000000", 100, 4, 4, 0),
				entry("huge", "cb000000", 100, 5, 5, 0),
				entry("huge", "cc000000", 100, 6, 6, 0),
				entry("huge", "cd000000", 100, 7, 7, 0),
			},
			// Target 500 over three layers: an equal share is 166,
			// "tiny" wants 10, leaving 490 for two, so 245 each.
			// "mid" holds 200 and is under. "huge" holds 400 and is
			// 155 over, which is two chunks' worth.
			target: 500,
			need:   500,
			want:   []string{"ca000000", "cb000000"},
		},
		{
			name: "stops at need even when more is over quota",
			entries: []Entry{
				entry("big", "aa000000", 100, 100, 100, 0),
				entry("big", "ab000000", 100, 200, 200, 0),
				entry("big", "ac000000", 100, 300, 300, 0),
				entry("small", "ba000000", 100, 1, 1, 0),
			},
			target: 200,
			need:   1,
			want:   []string{"aa000000"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := rank(proportionalPolicy{}, totalsOf(tt.entries, tt.target), tt.entries, tt.need)
			checkVictims(t, got, tt.want)
		})
	}
}

func TestFairShareExcess(t *testing.T) {
	tests := []struct {
		name   string
		layers map[string]int64
		target int64
		want   map[string]int64
	}{
		{
			name:   "equal layers share equally",
			layers: map[string]int64{"a": 300, "b": 300},
			target: 400,
			want:   map[string]int64{"a": 100, "b": 100},
		},
		{
			name:   "a layer below its share is left alone",
			layers: map[string]int64{"a": 10, "b": 300},
			target: 200,
			want:   map[string]int64{"b": 110},
		},
		{
			name:   "nothing is over when everything fits",
			layers: map[string]int64{"a": 10, "b": 20},
			target: 100,
			want:   map[string]int64{},
		},
		{
			name:   "a target of zero puts every layer over",
			layers: map[string]int64{"a": 10, "b": 20},
			target: 0,
			want:   map[string]int64{"a": 10, "b": 20},
		},
		{
			name:   "no layers, no excess",
			layers: nil,
			target: 100,
			want:   map[string]int64{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tot := Totals{ByLayer: make(map[string]LayerTotals), Target: tt.target}
			for name, b := range tt.layers {
				tot.ByLayer[name] = LayerTotals{Bytes: b, Count: 1}
				tot.Bytes += b
			}
			got := fairShareExcess(tot)
			if len(got) != len(tt.want) {
				t.Fatalf("got excess %v; want %v", got, tt.want)
			}
			for name, want := range tt.want {
				if got[name] != want {
					t.Fatalf("got excess %v; want %v", got, tt.want)
				}
			}
		})
	}
}

func TestPolicyByName(t *testing.T) {
	cfg := BudgetConfig{PromotionWindow: 5 * time.Minute}
	tests := []struct {
		in   string
		want string
	}{
		{"", "lru"},
		{"lru", "lru"},
		{"LRU", "lru"},
		{"  2q ", "2q"},
		{"proportional", "proportional"},
		{"nonsense", "lru"},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%q", tt.in), func(t *testing.T) {
			if got := policyByName(tt.in, cfg).Name(); got != tt.want {
				t.Errorf("policyByName(%q) = %q; want %q", tt.in, got, tt.want)
			}
		})
	}

	// Every documented name must resolve to itself, so that the
	// documentation and the metric label cannot drift apart.
	for _, name := range PolicyNames() {
		if got := policyByName(name, cfg).Name(); got != name {
			t.Errorf("documented policy %q resolves to %q", name, got)
		}
	}
}

// TestPoliciesAreEndToEndSelectable checks that a configured policy actually
// reaches the engine, rather than the name being accepted and ignored.
func TestPoliciesAreEndToEndSelectable(t *testing.T) {
	for _, name := range PolicyNames() {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			var clock atomic.Int64
			i := newBudgetIndex(t, root, BudgetConfig{
				Bytes: 1000, HighWatermark: 0.5, LowWatermark: 0.1, Policy: name,
			}, &clock)
			if got := i.Stats().Policy; got != name {
				t.Fatalf("index reports policy %q; want %q", got, name)
			}
			addChunks(t, i, root, "aaa", 100, 100)
			i.sync()
			if used := usedBytesOf(i.Stats()); used > 500 {
				t.Errorf("policy %q left %d bytes; the high watermark is 500", name, used)
			}
		})
	}
}
