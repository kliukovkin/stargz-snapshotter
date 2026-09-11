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
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/containerd/log"
)

// Why this file exists
//
// With [fuse_manager] enabled the filesystem runs in the manager process, so
// everything it registers - the C1 accounting index and the C2 eviction
// counters - lands in the MANAGER's Prometheus registry. `metrics_address` is
// served by containerd-stargz-grpc, which has none of them. Spike v5 (F2) found
// the consequence on a live node: eviction was running normally and every
// stargz_cache_* and stargz_fs_cache_* series was simply absent, so an operator
// watching the documented endpoint would conclude the feature was off.
//
// The manager has always had its own optional endpoint
// ([fuse_manager] metrics_address), but it is off by default, it is a second
// address nobody's dashboard points at, and turning it on means every consumer -
// docs/overview.md's alert rules, cmd/stargz-cache-events - has to learn about
// two endpoints and which metric lives where.
//
// So instead the manager always exposes its registry on a unix socket beside
// its gRPC socket, and the snapshotter federates: the documented endpoint serves
// its own metrics plus the manager's. One endpoint, no new configuration, and
// nothing downstream needs to know the filesystem moved into another process.

// MetricsSocketPath is where the manager exposes its Prometheus registry, given
// the path of its gRPC socket. A unix socket rather than a port: it needs no
// configuration, cannot collide with anything, and does not widen the manager's
// network exposure.
func MetricsSocketPath(grpcSocket string) string {
	dir, base := filepath.Split(grpcSocket)
	base = strings.TrimSuffix(base, filepath.Ext(base))
	return filepath.Join(dir, base+"-metrics.sock")
}

// serveMetricsSocket exposes h on a unix socket beside the manager's gRPC
// socket. The stale socket of a previous manager is removed first, exactly as
// runFuseManager already does for the gRPC socket: only one manager owns this
// directory, so a socket found here is a leftover, not a competitor.
func serveMetricsSocket(ctx context.Context, path string, h http.Handler) (net.Listener, error) {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("failed to remove the stale metrics socket %q: %w", path, err)
	}
	l, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on the metrics socket %q: %w", path, err)
	}
	m := http.NewServeMux()
	m.Handle("/metrics", h)
	go func() {
		if err := http.Serve(l, m); err != nil && ctx.Err() == nil {
			log.G(ctx).WithError(err).Warnf("stopped serving metrics on %q", path)
		}
	}()
	log.G(ctx).Infof("serving the fuse manager's metrics on %q", path)
	return l, nil
}

// Federate returns a handler that serves base's output followed by the stargz
// series the manager exposes on socket.
//
// Only `stargz_`-prefixed families are forwarded, and that is not tidiness: both
// processes export the Go runtime's own `go_*` and `process_*` collectors, and
// emitting two copies of those in one response produces a document Prometheus
// rejects as a duplicate. The stargz families do not overlap between the two
// processes, so forwarding exactly those is both sufficient and safe.
//
// If the manager cannot be reached the snapshotter's own metrics are still
// served: a scrape that is missing the cache series is worth more than a scrape
// that fails, and the absence is logged.
func Federate(base http.Handler, socket string) http.Handler {
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DialContext: unixDialer(socket)},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		base.ServeHTTP(w, r)
		body, err := scrape(r.Context(), client)
		if err != nil {
			log.G(r.Context()).WithError(err).Debugf("could not federate metrics from %q", socket)
			return
		}
		if _, err := io.WriteString(w, body); err != nil {
			log.G(r.Context()).WithError(err).Debug("failed to write federated metrics")
		}
	})
}

func unixDialer(socket string) func(context.Context, string, string) (net.Conn, error) {
	var d net.Dialer
	return func(ctx context.Context, _, _ string) (net.Conn, error) {
		return d.DialContext(ctx, "unix", socket)
	}
}

func scrape(ctx context.Context, client *http.Client) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://fuse-manager/metrics", nil)
	if err != nil {
		return "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("the fuse manager's metrics endpoint returned %s", resp.Status)
	}
	return filterStargz(resp.Body)
}

// filterStargz keeps the stargz_ families and drops everything else, including
// the HELP and TYPE lines of the families it drops.
func filterStargz(r io.Reader) (string, error) {
	var b strings.Builder
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "# HELP stargz_"),
			strings.HasPrefix(line, "# TYPE stargz_"),
			strings.HasPrefix(line, "stargz_"):
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}
	if err := sc.Err(); err != nil {
		return "", err
	}
	return b.String(), nil
}
