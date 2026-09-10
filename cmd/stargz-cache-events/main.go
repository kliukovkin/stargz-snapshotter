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

// Command stargz-cache-events watches a stargz snapshotter's metrics endpoint
// and posts Kubernetes Events on its Node when the blob cache gets into
// trouble.
//
// It is a separate binary on purpose. The snapshotter runs below Kubernetes and
// should not have to know about it, or link a Kubernetes client, or hold
// credentials; this runs beside it as a DaemonSet, reads only its metrics
// endpoint, and can be dropped without changing anything about how images are
// served.
//
// What it reports is deliberately node-level. Attributing cache pressure to the
// pod that caused it needs a mount-to-pod mapping that nothing here has, and
// guessing would be worse than saying nothing: see the README.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// EventPoster is what this agent needs from Kubernetes, which is one call.
// It is an interface so that the tests can use a fake clientset.
type EventPoster interface {
	Create(ctx context.Context, e *corev1.Event, opts metav1.CreateOptions) (*corev1.Event, error)
}

func main() {
	var (
		metricsURL = flag.String("metrics-url", "http://127.0.0.1:1338/metrics",
			"the snapshotter's Prometheus endpoint")
		nodeName = flag.String("node-name", os.Getenv("NODE_NAME"),
			"the node to post events on; defaults to $NODE_NAME")
		namespace = flag.String("namespace", "default",
			"the namespace to create Events in")
		interval = flag.Duration("interval", 30*time.Second,
			"how often to scrape the metrics endpoint")
		occupancy = flag.Float64("occupancy-threshold", DefaultThresholds().Occupancy,
			"report cache pressure at or above this fraction of the byte budget")
		evictionRate = flag.Float64("eviction-rate-threshold", DefaultThresholds().EvictionRate,
			"report an eviction storm at or above this many chunks evicted per second")
		repeat = flag.Duration("repeat-interval", DefaultThresholds().Repeat,
			"how long a condition must persist before it is reported again")
		kubeconfig = flag.String("kubeconfig", "",
			"path to a kubeconfig; defaults to the in-cluster configuration")
		dryRun = flag.Bool("dry-run", false,
			"log what would be posted instead of posting it")
	)
	flag.Parse()

	if *nodeName == "" {
		log.Fatal("no node name: pass -node-name or set NODE_NAME (the downward API field spec.nodeName)")
	}

	var poster EventPoster
	if *dryRun {
		poster = logPoster{}
	} else {
		client, err := newClient(*kubeconfig)
		if err != nil {
			log.Fatalf("failed to build a Kubernetes client: %v", err)
		}
		poster = client.CoreV1().Events(*namespace)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	a := &agent{
		url:     *metricsURL,
		node:    *nodeName,
		poster:  poster,
		watcher: NewWatcher(Thresholds{Occupancy: *occupancy, EvictionRate: *evictionRate, Repeat: *repeat}),
		http:    &http.Client{Timeout: 10 * time.Second},
	}

	log.Printf("watching %s for node %q every %s", *metricsURL, *nodeName, *interval)
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()
	a.tick(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.tick(ctx)
		}
	}
}

func newClient(kubeconfig string) (*kubernetes.Clientset, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		if kubeconfig == "" && !errors.Is(err, rest.ErrNotInCluster) {
			return nil, err
		}
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, err
		}
	}
	return kubernetes.NewForConfig(cfg)
}

type agent struct {
	url     string
	node    string
	poster  EventPoster
	watcher *Watcher
	http    *http.Client
}

// tick scrapes once and posts whatever the watcher makes of it.
//
// Nothing here is fatal. A snapshotter that is restarting, a metrics endpoint
// that is briefly unreachable, an API server that rejects a write - none of
// those are reasons to stop watching, and an agent that exits on the first
// error would be least available exactly when the node is in trouble.
func (a *agent) tick(ctx context.Context) {
	s, err := Scrape(a.http, a.url)
	if err != nil {
		log.Printf("failed to scrape %s: %v", a.url, err)
		return
	}
	for _, n := range a.watcher.Observe(s) {
		if err := a.post(ctx, n); err != nil {
			log.Printf("failed to post the %s event: %v", n.Reason, err)
		}
	}
}

func (a *agent) post(ctx context.Context, n Notice) error {
	now := metav1.Now()
	kind := corev1.EventTypeNormal
	if n.Warning {
		kind = corev1.EventTypeWarning
	}
	_, err := a.poster.Create(ctx, &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: a.node + ".",
		},
		InvolvedObject: corev1.ObjectReference{
			Kind:       "Node",
			Name:       a.node,
			UID:        types.UID(a.node),
			APIVersion: "v1",
		},
		Reason:  n.Reason,
		Message: n.Message,
		Type:    kind,
		Source: corev1.EventSource{
			Component: "stargz-cache-events",
			Host:      a.node,
		},
		FirstTimestamp: now,
		LastTimestamp:  now,
		Count:          1,
	}, metav1.CreateOptions{})
	return err
}

// logPoster backs -dry-run, so that thresholds can be tuned against a real node
// without writing to its cluster.
type logPoster struct{}

func (logPoster) Create(_ context.Context, e *corev1.Event, _ metav1.CreateOptions) (*corev1.Event, error) {
	fmt.Printf("%s %s: %s\n", e.Type, e.Reason, e.Message)
	return e, nil
}
