# stargz-cache-events

Watches a stargz snapshotter's metrics endpoint and posts Kubernetes `Event`s on
its `Node` when the on-disk blob cache gets into trouble.

The snapshotter exports enough to know when a node's cache is full, evicting
continuously, or serving reads without caching them. Nothing reads those metrics
unless someone has already built a dashboard and thought to look at it. This
turns them into the thing a cluster operator already looks at when a node
misbehaves: events on the node.

## Why it is a separate binary

The snapshotter runs below Kubernetes. It should not have to know about it, link
a Kubernetes client, or hold credentials to talk to an API server. This runs
beside it as a DaemonSet, reads only its metrics endpoint over localhost, and can
be removed without changing anything about how images are pulled or served.

It is also **its own Go module**, so building the snapshotter does not pull
client-go in, and neither module's dependency graph constrains the other.

## What it reports

| reason | when | type |
| --- | --- | --- |
| `CacheBudgetPressure` | occupancy is at or above `-occupancy-threshold` (default 0.9) of the byte budget | Warning |
| `CacheEvictionStorm` | chunks are being evicted faster than `-eviction-rate-threshold` per second (default 100) | Warning |
| `CachePassThroughActive` | fetched chunks are being served without being cached, because the volume would not take them | Warning |
| `CacheFetchErrors` | blob reads are failing | Warning |

Each is edge-triggered: an event is posted when a condition starts, again every
`-repeat-interval` (default 30m) while it lasts, and once more when it clears.

`CachePassThroughActive` is the one worth reading carefully. It does **not** mean
reads are failing - the whole point of the pass-through path is that they are
not. It means the node is serving correctly and more slowly, and that its cache
volume needs attention before something else on the node runs out of space.
`CacheFetchErrors` is the one that means reads actually failed.

## Running it

```yaml
# DaemonSet fragment
containers:
  - name: stargz-cache-events
    image: <your registry>/stargz-cache-events:latest
    args:
      - -metrics-url=http://127.0.0.1:1338/metrics
      - -interval=30s
    env:
      - name: NODE_NAME
        valueFrom:
          fieldRef:
            fieldPath: spec.nodeName
    hostNetwork: true   # or share the snapshotter's network namespace
```

It needs `create` on `events` in the namespace it posts to (`-namespace`,
default `default`), and nothing else:

```yaml
rules:
  - apiGroups: [""]
    resources: ["events"]
    verbs: ["create"]
```

`-dry-run` prints what it would post instead of posting it, which is how to tune
the thresholds against a real node without writing to its cluster.

### With `[fuse_manager]` enabled

`-metrics-url` stays the snapshotter's `metrics_address` either way. In fuse
manager mode the cache metrics are produced by the `stargz-fuse-manager`
process, and the snapshotter federates them onto that endpoint, so nothing here
changes.

What does change is how a silent agent should be read: if the manager is not
running, the snapshotter's endpoint answers normally with no `stargz_cache_*`
series at all, and an agent that finds no occupancy metric reports nothing
rather than reporting a problem. A node whose events have gone quiet is worth
checking against the endpoint directly before concluding its cache is healthy.

## Deliberately out of scope for v1: pod attribution

The events say the *node's* cache is under pressure. They do not say which pod
caused it, and they do not say which pods are affected.

Doing that properly needs a mapping from a snapshotter mount to the pod that
consumes it, which nothing here has: the snapshotter knows layer digests and
mountpoints, the kubelet knows pods and containers, and joining them means
either reading the CRI socket or matching mountpoints against container
filesystems. Both are real work, and both can be wrong in ways that are worse
than saying nothing - blaming the wrong tenant for a node-level problem is a
worse outcome than reporting a node-level problem as a node-level problem.

This is noted as future work rather than quietly skipped. Until then, the events
are node-scoped and honest about it.
