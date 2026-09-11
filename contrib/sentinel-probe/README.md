# sentinel-probe

A readiness probe for a pod whose model files come from a lazily-pulled image.

It reads the **last** megabyte of a few large files under the model mount and
checks that the bytes the filesystem said were there actually come back. If they
do not, the pod is not ready: the mount is claiming to hold a model it cannot
serve.

```sh
SENTINEL_ROOT=/mnt/models ./sentinel-probe.sh
```

> **Read this first: a green probe does not mean a healthy mount.**
>
> A live two-host run (spike v5, V4) put this probe on a pod whose mount was
> returning EIO for **272 of 280** model files. The probe was green, every
> round. It was also green on the healthy arm, so on that rig it had no
> discriminating power at all. Section
> [What this probe cannot tell you](#what-this-probe-cannot-tell-you) explains
> why that is structural rather than a bug to be fixed.
>
> Use it as a **smoke check**. It is not the thing that keeps a pod from serving
> a model it cannot read. That is a cache budget and a snapshotter that serves
> reads it could not cache.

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

Reading the tail is what makes each individual check worth making. It is not
what makes the probe conclusive, and a later run showed it is nowhere near
sufficient - see [What this probe cannot tell you](#what-this-probe-cannot-tell-you).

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

Run it in addition to the pod's normal readiness probe, never instead of one,
and do not treat it as the node's cache-health signal - it is not sensitive
enough to be one.

## What this probe cannot tell you

The probe checks the files it chose. Nothing else.

That sounds obvious written down, and it is still how the probe gets a pod
wrong. Spike v5 ran it against a pod on a snapshotter with no pass-through path,
under the cache pressure that reduced a 150 GB model mount to 8 readable files
out of 280. The probe read its three sentinels, got its three megabytes, and
exited 0 three rounds running, alongside a kubelet that also called the pod
Ready. On the arm that was actually healthy it did exactly the same thing. Both
arms green, one of them serving 3% of its model.

Two things make that outcome structural:

- **The sample is three files.** Three of 280, or about 3 MiB of 150 GB. Damage
  under cache pressure is not spread evenly - it follows what was fetched, what
  was prefetched, and what was evicted - so three files say very little about
  the other 277. Reading more files does not fix this so much as move it: a
  probe that reads enough of the mount to be conclusive is a probe that fetches
  the model on every period.
- **The probe keeps its own sentinels warm.** The chosen files are remembered in
  `SENTINEL_LIST` precisely so that each period is not a walk of the whole
  mount. From the second period onwards it is therefore re-reading files its own
  previous read pulled into the cache, and which that read made recently used.
  The probe is part of the workload it is measuring.

Sampling more, or sampling differently, trades one of these against the other.
Neither is a fix, and this probe deliberately does not attempt one: a readiness
probe that pulls gigabytes per period is worse than the failure it detects.

So the honest statement of what a green probe means is: **the three files it
looked at were readable at their tails when it looked.** A red probe is strong
evidence - it read metadata and the bytes did not come back. A green probe is
weak evidence, and on a mount under real cache pressure it was no evidence at
all.

### What actually protects the pod

The snapshotter side, not the probe:

- a **cache budget** (`[cache_accounting.budget]`), so the cache volume does not
  fill up in the first place, and
- the **pass-through path**, so a cache write that fails for want of space is
  served to the reader uncached instead of becoming a read error.

In the same v5 arm-to-arm comparison that embarrassed the probe, those two are
what made the difference: 280/280 files readable under pressure that left the
control arm with 8, and 4,068 chunks served without being cached rather than
4,068 failed reads. Watch `stargz_fs_cache_writes_skipped_total` and
`stargz_fs_cache_occupancy_ratio` for that; they are counted per chunk by the
process doing the work, not sampled from outside it.

Run this probe as a cheap smoke check on top of that - it costs three reads a
period and it does catch a mount that is comprehensively broken - and do not
write a runbook step that treats its green as an all-clear.

## Testing it

```sh
./selftest.sh
```

covers the healthy case, files shorter than the tail, both configuration
errors, a named sentinel that has gone, the remembered-list behaviour, and the
short-read branch.

The short-read branch is exercised with a stub `tail` on `PATH`, because an
ordinary filesystem does not lie about its own file sizes - which is exactly why
this probe is aimed at one that does.

What the self-test establishes is that the script does what it says on the files
it reads. It says nothing about whether those files represent the mount, which is
the limitation above and is not one a self-test can close.
