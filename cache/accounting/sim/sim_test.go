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

package sim

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/containerd/stargz-snapshotter/cache/accounting"
)

func TestParseTrace(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    []Event
		wantErr string
	}{
		{
			name: "adds and gets",
			in: "# a run from somewhere\n" +
				"\n" +
				"100 add httpcache/aaa/00/0000dead 50000\n" +
				"161 get httpcache/aaa/00/0000dead\n",
			want: []Event{
				{At: 100, Op: OpAdd, Key: "httpcache/aaa/00/0000dead", Size: 50000},
				{At: 161, Op: OpGet, Key: "httpcache/aaa/00/0000dead"},
			},
		},
		{
			name: "a get may carry the size it would be admitted with",
			in:   "100 get fscache/bbb/00/0000beef 4096\n",
			want: []Event{{At: 100, Op: OpGet, Key: "fscache/bbb/00/0000beef", Size: 4096}},
		},
		{
			name:    "an add without a size is rejected",
			in:      "100 add httpcache/aaa/00/0000dead\n",
			wantErr: `needs a size`,
		},
		{
			name:    "an unknown operation is rejected",
			in:      "100 evict httpcache/aaa/00/0000dead 1\n",
			wantErr: "unknown operation",
		},
		{
			name:    "a key that is not an index key is rejected",
			in:      "100 add 0000dead 1\n",
			wantErr: "not an index key",
		},
		{
			name:    "time going backwards is rejected",
			in:      "200 add httpcache/aaa/00/0000dead 1\n100 add httpcache/aaa/00/0000beef 1\n",
			wantErr: "goes backwards",
		},
		{
			name:    "a bad timestamp is rejected",
			in:      "later add httpcache/aaa/00/0000dead 1\n",
			wantErr: "bad timestamp",
		},
		{
			name: "an empty trace is an empty trace",
			in:   "# nothing happened\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseTrace(strings.NewReader(tt.in))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got error %v; want one containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("failed to parse: %v", err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("got %d events; want %d", len(got), len(tt.want))
			}
			for n := range tt.want {
				if got[n] != tt.want[n] {
					t.Errorf("event %d: got %+v; want %+v", n, got[n], tt.want[n])
				}
			}
		})
	}
}

func TestTraceRoundTrip(t *testing.T) {
	want := DefaultSweepScenario().Trace()
	var buf bytes.Buffer
	if err := WriteTrace(&buf, want); err != nil {
		t.Fatalf("failed to write the trace: %v", err)
	}
	got, err := ParseTrace(&buf)
	if err != nil {
		t.Fatalf("failed to read the trace back: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("read back %d events; wrote %d", len(got), len(want))
	}
	for n := range want {
		if got[n] != want[n] {
			t.Fatalf("event %d changed: wrote %+v, read %+v", n, want[n], got[n])
		}
	}
}

func TestRunWithoutABudgetEvictsNothing(t *testing.T) {
	s := DefaultSweepScenario()
	res := Run(Config{}, s.Trace())
	if res.Evictions != 0 {
		t.Errorf("an unbounded cache evicted %d chunks", res.Evictions)
	}
	want := int64(s.ResidentChunks+s.SweepChunks) * s.ChunkSize
	if res.FinalBytes != want {
		t.Errorf("an unbounded cache holds %d bytes; want %d", res.FinalBytes, want)
	}
}

func TestRunStaysInsideTheBudget(t *testing.T) {
	s := DefaultSweepScenario()
	budget := accounting.BudgetConfig{Bytes: s.Budget()}
	budget.FillDefaults()
	for _, policy := range accounting.PolicyNames() {
		t.Run(policy, func(t *testing.T) {
			cfg := Config{Budget: budget}
			cfg.Budget.Policy = policy
			res := Run(cfg, s.Trace())
			if res.PeakBytes > cfg.Budget.Bytes {
				t.Errorf("occupancy peaked at %d bytes, over the %d byte budget", res.PeakBytes, cfg.Budget.Bytes)
			}
			if res.Evictions == 0 {
				t.Error("a sweep six times the size of the budget evicted nothing")
			}
		})
	}
}

// TestSweepVsResidentHotSet is the policy comparison: a resident working set
// being served while a sequential pass through a much larger image runs beside
// it.
//
// The claim under test is not that 2q has a better hit rate overall - a sweep
// read once is a miss under any policy - but that it does not pay for the
// sweep with the resident set. Under LRU every sweep chunk is more recently
// used than everything the server is holding, so the server's working set is
// what LRU gives up.
func TestSweepVsResidentHotSet(t *testing.T) {
	s := DefaultSweepScenario()
	events := s.Trace()
	base := accounting.BudgetConfig{Bytes: s.Budget()}
	base.FillDefaults()

	results := make(map[string]Result, len(accounting.PolicyNames()))
	for _, policy := range accounting.PolicyNames() {
		cfg := Config{Budget: base, AccessBucket: time.Minute}
		cfg.Budget.Policy = policy
		res := Run(cfg, events)
		results[policy] = res
		t.Logf("%-13s %s", policy, res)
		t.Logf("%-13s resident: hit_rate=%.3f evicted=%d chunks, kept=%d bytes",
			"", res.LayerHitRate(ResidentLayer), res.ByLayer[ResidentLayer].EvictedChunks,
			res.ByLayer[ResidentLayer].FinalBytes)
		t.Logf("%-13s sweep:    hit_rate=%.3f evicted=%d chunks, kept=%d bytes",
			"", res.LayerHitRate(SweepLayer), res.ByLayer[SweepLayer].EvictedChunks,
			res.ByLayer[SweepLayer].FinalBytes)
	}

	lru, twoQ := results["lru"], results["2q"]

	// The property that matters: the resident set survives the sweep.
	if twoQ.LayerHitRate(ResidentLayer) <= lru.LayerHitRate(ResidentLayer) {
		t.Errorf("2q served %.3f of the resident set's reads from cache; lru served %.3f. "+
			"2q is meant to protect the resident set, not to tie with lru",
			twoQ.LayerHitRate(ResidentLayer), lru.LayerHitRate(ResidentLayer))
	}
	if twoQ.ByLayer[ResidentLayer].EvictedChunks >= lru.ByLayer[ResidentLayer].EvictedChunks {
		t.Errorf("2q evicted %d resident chunks; lru evicted %d",
			twoQ.ByLayer[ResidentLayer].EvictedChunks, lru.ByLayer[ResidentLayer].EvictedChunks)
	}

	// And it pays for that by giving up more of the sweep, which is the
	// trade the design says it is making rather than a free lunch.
	if twoQ.ByLayer[SweepLayer].EvictedChunks <= lru.ByLayer[SweepLayer].EvictedChunks {
		t.Errorf("2q evicted %d sweep chunks and lru evicted %d; 2q is supposed to be "+
			"giving up the sweep instead of the resident set",
			twoQ.ByLayer[SweepLayer].EvictedChunks, lru.ByLayer[SweepLayer].EvictedChunks)
	}

	// Fewer bytes off the registry overall is the operator-visible result.
	if twoQ.BytesFetched >= lru.BytesFetched {
		t.Errorf("2q fetched %d bytes and lru fetched %d; protecting the resident set "+
			"should mean refetching less of it", twoQ.BytesFetched, lru.BytesFetched)
	}
}

// TestProportionalSharesTheBudget checks the third policy on the same
// scenario. It is a different claim: not that the resident set is protected
// because it is hot, but that the sweep cannot take more than its share
// whatever it does.
func TestProportionalSharesTheBudget(t *testing.T) {
	s := DefaultSweepScenario()
	events := s.Trace()
	base := accounting.BudgetConfig{Bytes: s.Budget()}
	base.FillDefaults()

	cfg := Config{Budget: base}
	cfg.Budget.Policy = "proportional"
	prop := Run(cfg, events)

	cfg.Budget.Policy = "lru"
	lru := Run(cfg, events)

	t.Logf("proportional  %s", prop)
	t.Logf("proportional  resident: hit_rate=%.3f evicted=%d chunks",
		prop.LayerHitRate(ResidentLayer), prop.ByLayer[ResidentLayer].EvictedChunks)
	t.Logf("lru           resident: hit_rate=%.3f evicted=%d chunks",
		lru.LayerHitRate(ResidentLayer), lru.ByLayer[ResidentLayer].EvictedChunks)

	// Final occupancy is not the measure: the last pass of the trace
	// refills the resident set either way, so both policies end holding it.
	// What differs is how much of it had to be refetched.
	if prop.ByLayer[ResidentLayer].EvictedChunks >= lru.ByLayer[ResidentLayer].EvictedChunks {
		t.Errorf("proportional evicted %d resident chunks and lru evicted %d; "+
			"a layer inside its share is not supposed to be touched",
			prop.ByLayer[ResidentLayer].EvictedChunks, lru.ByLayer[ResidentLayer].EvictedChunks)
	}
	if prop.LayerHitRate(ResidentLayer) <= lru.LayerHitRate(ResidentLayer) {
		t.Errorf("proportional served %.3f of the resident set's reads from cache; lru served %.3f",
			prop.LayerHitRate(ResidentLayer), lru.LayerHitRate(ResidentLayer))
	}
}
