# sentinel-probe

A readiness probe for a pod whose model files come from a lazily-pulled image.

It reads the **last** megabyte of a few large files under the model mount and
checks that the bytes the filesystem said were there actually come back. If they
do not, the pod is not ready: the mount is claiming to hold a model it cannot
serve.

```sh
SENTINEL_ROOT=/mnt/models ./sentinel-probe.sh
```

No dependencies beyond a POSIX shell, `find`, `stat`, `tail` and `wc`. Nothing
is written to the mount, which matters, because the condition it is most likely
to be run against is a node that has run out of disk.

## Why the tail

Because that is where the damage is.

Measuring a lazily-pulled mount under cache pressure, reads of the *first* bytes
of each model file came back clean in every case (280/280), while reads of the
last megabyte failed in the great majority of them (262/280). The reason is
structural rather than accidental: the head of a file is what gets fetched
first, is most likely to have been prefetched, and is most likely to be still
resident when the cache comes under pressure; the tail is fetched last, is
evicted first, and on a full volume may never have been written at all.

A probe that opens a file, or reads the first block of it, therefore says
"ready" for a mount that will fail the moment the serving process reads a weight
near the end of a shard. That is the shape of the failure this probe exists to
catch: a pod that reports itself healthy, is sent traffic, and then fails on the
first real request.

## What it does

1. Picks the `SENTINEL_COUNT` (default 3) largest files under `SENTINEL_ROOT`
   that are at least `SENTINEL_MIN_SIZE` bytes, and remembers the choice in
   `SENTINEL_LIST` so that every probe period is not a walk of the whole mount.
   Largest, because in a model image those are the weights.
2. For each one, asks the filesystem how big it is (metadata only - no read),
   and then reads the last `SENTINEL_TAIL_BYTES` (default 1 MiB) of it.
3. Compares what came back with what was promised.

| exit | meaning |
| --- | --- |
| 0 | every sentinel read returned what its metadata promised |
| 1 | a read failed or came back short: this pod should not be sent traffic |
| 2 | the probe could not run: the root is missing, or nothing under it is big enough |

Exit 2 is deliberately distinct. "I could not check" is a different statement
from "I checked and the mount is lying", and an operator debugging a probe that
never passes needs to be able to tell them apart. Kubernetes treats both as a
failed probe.

### Configuration

| variable | default | meaning |
| --- | --- | --- |
| `SENTINEL_ROOT` | `/mnt/models` | the mount to check |
| `SENTINEL_TAIL_BYTES` | `1048576` | how much of each file's tail to read |
| `SENTINEL_COUNT` | `3` | how many files to check |
| `SENTINEL_MIN_SIZE` | same as `SENTINEL_TAIL_BYTES` | smallest file worth choosing |
| `SENTINEL_FILES` | unset | explicit whitespace-separated list; disables discovery |
| `SENTINEL_LIST` | `/tmp/.sentinel-probe.list` | where the chosen list is remembered |
| `SENTINEL_TIMEOUT` | `30` | seconds per read, if `timeout` is available |
| `SENTINEL_VERBOSE` | `0` | log each successful read |

## Using it from KServe (or any Deployment)

Mount the script into the serving container and point a readiness probe at it.
It has no KServe dependency of any kind; a KServe `InferenceService` is just
where a model mount usually is.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: sentinel-probe
data:
  sentinel-probe.sh: |
    <contents of sentinel-probe.sh>
---
# in the pod spec (for KServe: spec.predictor.containers[0])
      volumeMounts:
        - name: sentinel-probe
          mountPath: /opt/sentinel
      readinessProbe:
        exec:
          command: ["/bin/sh", "/opt/sentinel/sentinel-probe.sh"]
        initialDelaySeconds: 30
        periodSeconds: 30
        timeoutSeconds: 60
        failureThreshold: 2
      env:
        - name: SENTINEL_ROOT
          value: /mnt/models
    volumes:
      - name: sentinel-probe
        configMap:
          name: sentinel-probe
          defaultMode: 0555
```

Set `timeoutSeconds` above `SENTINEL_TIMEOUT`, and remember what the probe
costs: reading 3 MiB of cold model data per period, which on a lazily-pulled
mount is 3 MiB fetched from the registry the first time and cache hits
afterwards. Use it as a **readiness** probe rather than a liveness probe: the
right response to a mount that cannot serve its model is to stop sending it
traffic, not to restart the pod into the same mount.

## Its relationship to the snapshotter's own honesty work

This probe and the snapshotter's pass-through path answer the same question from
two sides. Pass-through means a cache write that fails no longer turns into a
read error, so a pod's reads keep succeeding when the node's cache volume fills
up. This probe checks that claim from inside the pod, without trusting the
snapshotter at all.

That makes it a measurement rather than only a safety net: on a snapshotter
without pass-through, a pressure test should turn this probe red; on one with
it, the same test should leave it green. If it goes red on a build that has
pass-through, something in the claim is wrong, and that is worth knowing.

## Testing it

```sh
./selftest.sh
```

covers the healthy case, files shorter than the tail, both configuration
errors, a named sentinel that has gone, the remembered-list behaviour, and the
short-read branch.

The short-read branch is exercised with a stub `tail` on `PATH`, because an
ordinary filesystem does not lie about its own file sizes - which is exactly why
this probe is aimed at one that does. Confirming it against a real mount under
real cache pressure needs a node, and is not something this script can do for
itself.
