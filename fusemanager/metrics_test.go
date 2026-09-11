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

package fusemanager

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The exposition the fuse manager's process produces: the cache series that only
// it can know about, alongside the Go runtime collectors that every process
// registers by default.
const managerExposition = `# HELP go_goroutines Number of goroutines that currently exist.
# TYPE go_goroutines gauge
go_goroutines 41
# HELP process_open_fds Number of open file descriptors.
# TYPE process_open_fds gauge
process_open_fds 17
# HELP stargz_cache_bytes_used Bytes currently accounted in the cache.
# TYPE stargz_cache_bytes_used gauge
stargz_cache_bytes_used{cache_type="filecache"} 8.0e+10
# HELP stargz_fs_cache_evictions_total Number of evicted cache entries.
# TYPE stargz_fs_cache_evictions_total counter
stargz_fs_cache_evictions_total{cache_type="httpcache",policy="2q"} 2.727114e+06
`

// The exposition the snapshotter's own process produces: the same Go runtime
// collectors, plus its own series.
const snapshotterExposition = `# HELP go_goroutines Number of goroutines that currently exist.
# TYPE go_goroutines gauge
go_goroutines 12
# HELP process_open_fds Number of open file descriptors.
# TYPE process_open_fds gauge
process_open_fds 9
# HELP stargz_operation_duration_seconds The latency of an operation.
# TYPE stargz_operation_duration_seconds histogram
stargz_operation_duration_seconds_count{operation_type="mount"} 3
`

func handlerServing(body string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, body)
	})
}

// federated runs one scrape against the documented endpoint, with a manager
// listening on a socket under a temporary directory.
func federated(t *testing.T, managerBody string, startManager bool) string {
	t.Helper()
	socket := filepath.Join(t.TempDir(), "fuse-manager-metrics.sock")
	if startManager {
		l, err := serveMetricsSocket(context.Background(), socket, handlerServing(managerBody))
		if err != nil {
			t.Fatalf("failed to serve the manager's metrics: %v", err)
		}
		defer l.Close()
	}
	rec := httptest.NewRecorder()
	Federate(handlerServing(snapshotterExposition), socket).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

func countLines(body, prefix string) int {
	n := 0
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, prefix) {
			n++
		}
	}
	return n
}

// TestFederatedEndpointCarriesTheManagersCacheMetrics is the F2 regression: in
// fuse_manager mode the accounting and eviction series live in the manager's
// registry, and a scrape of the snapshotter's documented metrics_address used to
// come back without them while eviction was running.
func TestFederatedEndpointCarriesTheManagersCacheMetrics(t *testing.T) {
	body := federated(t, managerExposition, true)

	for _, want := range []string{
		`stargz_cache_bytes_used{cache_type="filecache"} 8.0e+10`,
		`stargz_fs_cache_evictions_total{cache_type="httpcache",policy="2q"} 2.727114e+06`,
		"# HELP stargz_cache_bytes_used Bytes currently accounted in the cache.",
		"# TYPE stargz_fs_cache_evictions_total counter",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the federated scrape is missing %q\ngot:\n%s", want, body)
		}
	}

	// The snapshotter's own metrics must survive federation.
	if !strings.Contains(body, `stargz_operation_duration_seconds_count{operation_type="mount"} 3`) {
		t.Errorf("federation dropped the snapshotter's own metrics\ngot:\n%s", body)
	}
}

// TestFederationDoesNotDuplicateTheRuntimeCollectors guards the hazard that makes
// naive concatenation unusable: both processes export go_* and process_*, and a
// second copy of a family in one exposition is a document Prometheus rejects.
func TestFederationDoesNotDuplicateTheRuntimeCollectors(t *testing.T) {
	body := federated(t, managerExposition, true)

	for _, prefix := range []string{"go_goroutines ", "process_open_fds ", "# HELP go_goroutines", "# TYPE process_open_fds"} {
		if n := countLines(body, prefix); n != 1 {
			t.Errorf("%q appears %d times in the federated scrape; want exactly 1 (the snapshotter's own)\ngot:\n%s", prefix, n, body)
		}
	}
	// Specifically the snapshotter's value, not the manager's.
	if !strings.Contains(body, "go_goroutines 12") {
		t.Errorf("the surviving go_goroutines is not the snapshotter's own\ngot:\n%s", body)
	}
}

// TestFederationSurvivesAnUnreachableManager: a scrape missing the cache series
// is worth more than a scrape that fails, so the snapshotter's own metrics are
// still served when the manager is down.
func TestFederationSurvivesAnUnreachableManager(t *testing.T) {
	body := federated(t, "", false)

	if !strings.Contains(body, `stargz_operation_duration_seconds_count{operation_type="mount"} 3`) {
		t.Errorf("an unreachable manager cost the snapshotter its own metrics\ngot:\n%s", body)
	}
	if strings.Contains(body, "stargz_cache_bytes_used") {
		t.Errorf("the scrape reports cache metrics with no manager to have produced them\ngot:\n%s", body)
	}
}

// TestFederationIgnoresAManagerThatErrors: a non-200 is not an exposition, and
// pasting an error page into the response would corrupt the scrape.
func TestFederationIgnoresAManagerThatErrors(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "fuse-manager-metrics.sock")
	failing := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "stargz_not_really_a_metric 1", http.StatusInternalServerError)
	})
	l, err := serveMetricsSocket(context.Background(), socket, failing)
	if err != nil {
		t.Fatalf("failed to serve the manager's metrics: %v", err)
	}
	defer l.Close()

	rec := httptest.NewRecorder()
	Federate(handlerServing(snapshotterExposition), socket).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if got := rec.Body.String(); strings.Contains(got, "stargz_not_really_a_metric") {
		t.Errorf("the body of a failed scrape was spliced into the exposition\ngot:\n%s", got)
	} else if !strings.Contains(got, "stargz_operation_duration_seconds_count") {
		t.Errorf("the snapshotter's own metrics were lost\ngot:\n%s", got)
	}
}

// TestMetricsSocketPathSitsBesideTheGRPCSocket. The snapshotter derives the path
// from the same configured address the manager does, so the two must agree
// without either of them being configured separately.
func TestMetricsSocketPathSitsBesideTheGRPCSocket(t *testing.T) {
	for _, tt := range []struct {
		grpc string
		want string
	}{
		{"/run/containerd-stargz-grpc/fuse-manager.sock", "/run/containerd-stargz-grpc/fuse-manager-metrics.sock"},
		{"/tmp/x/fm.sock", "/tmp/x/fm-metrics.sock"},
		{"/tmp/x/fm", "/tmp/x/fm-metrics.sock"},
	} {
		if got := MetricsSocketPath(tt.grpc); got != tt.want {
			t.Errorf("MetricsSocketPath(%q) = %q; want %q", tt.grpc, got, tt.want)
		}
	}
}

// TestServeMetricsSocketReplacesAStaleSocket: the manager is restarted far more
// often than the directory is cleaned, and a leftover socket file must not keep
// the new manager from exposing anything.
func TestServeMetricsSocketReplacesAStaleSocket(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "fuse-manager-metrics.sock")

	first, err := serveMetricsSocket(context.Background(), socket, handlerServing("stargz_generation 1\n"))
	if err != nil {
		t.Fatalf("the first manager could not serve: %v", err)
	}
	// Leave the socket file behind on close, which is what a manager killed with
	// SIGKILL leaves for its successor to find.
	if ul, ok := first.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	} else {
		t.Fatalf("the metrics socket is a %T, not a unix listener", first)
	}
	first.Close()
	if _, err := os.Stat(socket); err != nil {
		t.Fatalf("the test failed to leave a stale socket behind: %v", err)
	}

	second, err := serveMetricsSocket(context.Background(), socket, handlerServing("stargz_generation 2\n"))
	if err != nil {
		t.Fatalf("a stale socket file kept the new manager from serving: %v", err)
	}
	defer second.Close()

	rec := httptest.NewRecorder()
	Federate(handlerServing(""), socket).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if got := rec.Body.String(); !strings.Contains(got, "stargz_generation 2") {
		t.Errorf("the scrape did not reach the new manager\ngot: %q", got)
	}
}

// TestFilterStargzKeepsOnlyCompleteFamilies is the unit-level statement of what
// federation forwards, including the awkward names.
func TestFilterStargzKeepsOnlyCompleteFamilies(t *testing.T) {
	in := `# HELP go_info Information about the Go environment.
# TYPE go_info gauge
go_info{version="go1.26"} 1
# HELP stargz_a A.
# TYPE stargz_a counter
stargz_a 1
stargz_a_created 1.7e+09
# HELP not_stargz_b B.
# TYPE not_stargz_b gauge
not_stargz_b 2
`
	got, err := filterStargz(strings.NewReader(in))
	if err != nil {
		t.Fatalf("filterStargz: %v", err)
	}
	want := `# HELP stargz_a A.
# TYPE stargz_a counter
stargz_a 1
stargz_a_created 1.7e+09
`
	if got != want {
		t.Errorf("filterStargz =\n%q\nwant\n%q", got, want)
	}
}

// TestFilterStargzHandlesALongLine: a histogram with many labels can exceed the
// scanner's default line limit, and silently truncating an exposition at that
// point would drop metrics without any error.
func TestFilterStargzHandlesALongLine(t *testing.T) {
	long := "stargz_wide{label=\"" + strings.Repeat("x", 100*1024) + "\"} 1"
	got, err := filterStargz(strings.NewReader(long + "\nstargz_after 2\n"))
	if err != nil {
		t.Fatalf("filterStargz: %v", err)
	}
	if !strings.Contains(got, "stargz_after 2") {
		t.Errorf("a long line truncated the exposition; got %d bytes ending %q", len(got), got[max(0, len(got)-40):])
	}
	if !strings.Contains(got, fmt.Sprintf("stargz_wide{label=%q} 1", strings.Repeat("x", 100*1024))) {
		t.Error("the long line itself was dropped")
	}
}
