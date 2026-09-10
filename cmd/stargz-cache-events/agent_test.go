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

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

const sampleMetrics = `
# HELP stargz_fs_cache_occupancy_ratio Accounted cache occupancy as a fraction of the byte budget.
# TYPE stargz_fs_cache_occupancy_ratio gauge
stargz_fs_cache_occupancy_ratio 0.93
# TYPE stargz_fs_cache_evictions_total counter
stargz_fs_cache_evictions_total{cache_type="httpcache",policy="2q"} 1200
stargz_fs_cache_evictions_total{cache_type="fscache",policy="2q"} 300
# TYPE stargz_fs_cache_writes_skipped_total counter
stargz_fs_cache_writes_skipped_total{reason="enospc"} 17
# TYPE stargz_fs_blob_fetch_errors_total counter
stargz_fs_blob_fetch_errors_total{errno="ENOSPC"} 4
# something this build does not know about
stargz_cache_bytes_used{cache_type="httpcache"} 12345
go_goroutines 42
`

func TestParseSample(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want Sample
	}{
		{
			name: "a full scrape",
			in:   sampleMetrics,
			want: Sample{
				Occupancy: 0.93, HasOccupancy: true,
				Evictions: 1500, WritesSkipped: 17, FetchErrors: 4,
			},
		},
		{
			name: "a node with no budget reports no occupancy",
			in:   "stargz_fs_cache_evictions_total{cache_type=\"httpcache\",policy=\"lru\"} 0\n",
			want: Sample{HasOccupancy: false},
		},
		{
			name: "an endpoint with none of our metrics",
			in:   "go_goroutines 42\n# HELP go_goroutines n\n",
			want: Sample{},
		},
		{
			name: "malformed lines are skipped rather than failing the scrape",
			in: "stargz_fs_cache_occupancy_ratio not-a-number\n" +
				"stargz_fs_cache_writes_skipped_total{reason=\"enospc\"} 3\n",
			want: Sample{WritesSkipped: 3},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseSample(strings.NewReader(tt.in), time.Unix(0, 0))
			if err != nil {
				t.Fatalf("failed to parse: %v", err)
			}
			got.At = time.Time{}
			tt.want.At = time.Time{}
			if got != tt.want {
				t.Errorf("got %+v; want %+v", got, tt.want)
			}
		})
	}
}

func TestScrape(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(sampleMetrics))
	}))
	defer srv.Close()

	got, err := Scrape(srv.Client(), srv.URL)
	if err != nil {
		t.Fatalf("failed to scrape: %v", err)
	}
	if !got.HasOccupancy || got.Occupancy != 0.93 || got.Evictions != 1500 {
		t.Errorf("got %+v; want occupancy 0.93 and 1500 evictions", got)
	}

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no", http.StatusInternalServerError)
	}))
	defer bad.Close()
	if _, err := Scrape(bad.Client(), bad.URL); err == nil {
		t.Error("a 500 from the metrics endpoint was not reported as an error")
	}
}

func TestWatcherObserve(t *testing.T) {
	base := time.Unix(1_700_000_000, 0)
	at := func(d time.Duration) time.Time { return base.Add(d) }

	tests := []struct {
		name    string
		th      Thresholds
		samples []Sample
		// want is the reasons reported, in order, across every sample.
		want []string
	}{
		{
			name:    "a quiet node says nothing",
			samples: []Sample{{At: at(0), Occupancy: 0.2, HasOccupancy: true}, {At: at(time.Minute), Occupancy: 0.3, HasOccupancy: true}},
		},
		{
			name:    "a node with no budget is not under budget pressure",
			samples: []Sample{{At: at(0)}, {At: at(time.Minute)}},
		},
		{
			name: "crossing the occupancy threshold reports once",
			samples: []Sample{
				{At: at(0), Occupancy: 0.5, HasOccupancy: true},
				{At: at(time.Minute), Occupancy: 0.95, HasOccupancy: true},
				{At: at(2 * time.Minute), Occupancy: 0.96, HasOccupancy: true},
			},
			want: []string{ReasonBudgetPressure},
		},
		{
			name: "pressure clearing is reported too",
			samples: []Sample{
				{At: at(0), Occupancy: 0.95, HasOccupancy: true},
				{At: at(time.Minute), Occupancy: 0.4, HasOccupancy: true},
			},
			want: []string{ReasonBudgetPressure, ReasonBudgetPressure},
		},
		{
			name: "a condition that persists is repeated after the repeat interval",
			th:   Thresholds{Occupancy: 0.9, EvictionRate: 100, Repeat: 10 * time.Minute},
			samples: []Sample{
				{At: at(0), Occupancy: 0.95, HasOccupancy: true},
				{At: at(time.Minute), Occupancy: 0.95, HasOccupancy: true},
				{At: at(11 * time.Minute), Occupancy: 0.95, HasOccupancy: true},
			},
			want: []string{ReasonBudgetPressure, ReasonBudgetPressure},
		},
		{
			name: "eviction above the rate threshold is a storm",
			samples: []Sample{
				{At: at(0), Evictions: 0},
				{At: at(time.Minute), Evictions: 12000}, // 200/s
			},
			want: []string{ReasonEvictionStorm},
		},
		{
			name: "steady eviction is not a storm",
			samples: []Sample{
				{At: at(0), Evictions: 0},
				{At: at(time.Minute), Evictions: 60}, // 1/s
			},
		},
		{
			name: "any skipped write is pass-through",
			samples: []Sample{
				{At: at(0), WritesSkipped: 0},
				{At: at(time.Minute), WritesSkipped: 1},
			},
			want: []string{ReasonPassThroughActiv},
		},
		{
			name: "pass-through stopping is reported",
			samples: []Sample{
				{At: at(0), WritesSkipped: 0},
				{At: at(time.Minute), WritesSkipped: 5},
				{At: at(2 * time.Minute), WritesSkipped: 5},
			},
			want: []string{ReasonPassThroughActiv, ReasonPassThroughActiv},
		},
		{
			name: "failed reads are reported separately from skipped writes",
			samples: []Sample{
				{At: at(0), FetchErrors: 0},
				{At: at(time.Minute), FetchErrors: 3},
			},
			want: []string{ReasonFetchErrors},
		},
		{
			name: "the first sample cannot report a rate, only a level",
			samples: []Sample{
				{At: at(0), Occupancy: 0.99, HasOccupancy: true, Evictions: 1e9, WritesSkipped: 1e6},
			},
			want: []string{ReasonBudgetPressure},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			th := tt.th
			if th.Occupancy == 0 {
				th = DefaultThresholds()
			}
			w := NewWatcher(th)
			var got []string
			for _, s := range tt.samples {
				for _, n := range w.Observe(s) {
					got = append(got, n.Reason)
				}
			}
			if len(got) != len(tt.want) {
				t.Fatalf("got notices %v; want %v", got, tt.want)
			}
			for n := range tt.want {
				if got[n] != tt.want[n] {
					t.Fatalf("got notices %v; want %v", got, tt.want)
				}
			}
		})
	}
}

// TestAgentPostsEvents runs the agent against a fake metrics endpoint and a
// fake clientset, which is as close to end to end as this binary gets without
// a cluster.
func TestAgentPostsEvents(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(sampleMetrics))
	}))
	defer srv.Close()

	client := fake.NewSimpleClientset()
	a := &agent{
		url:     srv.URL,
		node:    "node-1",
		poster:  client.CoreV1().Events("default"),
		watcher: NewWatcher(DefaultThresholds()),
		http:    srv.Client(),
	}

	a.tick(context.Background())

	events, err := client.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("failed to list events: %v", err)
	}
	if len(events.Items) != 1 {
		t.Fatalf("got %d events; want 1 (the occupancy is over the threshold; the counters need a second sample)", len(events.Items))
	}
	e := events.Items[0]
	if e.Reason != ReasonBudgetPressure {
		t.Errorf("got reason %q; want %q", e.Reason, ReasonBudgetPressure)
	}
	if e.Type != corev1.EventTypeWarning {
		t.Errorf("got type %q; want %q", e.Type, corev1.EventTypeWarning)
	}
	if e.InvolvedObject.Kind != "Node" || e.InvolvedObject.Name != "node-1" {
		t.Errorf("got involved object %+v; want the Node node-1", e.InvolvedObject)
	}
	if e.Source.Component != "stargz-cache-events" {
		t.Errorf("got source component %q; want stargz-cache-events", e.Source.Component)
	}
	if !strings.Contains(e.Message, "93.0%") {
		t.Errorf("the message does not say how full the cache is: %q", e.Message)
	}

	// A second scrape of the same numbers must not post the same event
	// again, and must not invent counter deltas out of an unchanged
	// counter.
	a.tick(context.Background())
	events, err = client.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("failed to list events: %v", err)
	}
	if len(events.Items) != 1 {
		t.Errorf("a second identical scrape posted %d events; want the original 1", len(events.Items))
	}
}

// TestAgentSurvivesAnUnreachableEndpoint is the availability property: this
// agent is least useful if it exits exactly when the node is in trouble.
func TestAgentSurvivesAnUnreachableEndpoint(t *testing.T) {
	client := fake.NewSimpleClientset()
	a := &agent{
		url:     "http://127.0.0.1:1/metrics",
		node:    "node-1",
		poster:  client.CoreV1().Events("default"),
		watcher: NewWatcher(DefaultThresholds()),
		http:    &http.Client{Timeout: time.Second},
	}
	a.tick(context.Background()) // must not panic and must not exit
}
