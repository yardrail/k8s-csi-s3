# Unit wait tests against a real systemd

The node plugin runs FUSE mounters as transient systemd units and, on
NodeUnpublishVolume/NodeUnstageVolume, waits for the unit to stop (see
`pkg/mounter/unitwait.go`). Unit tests use a fake systemd connection; these two
tools run the code against a real one. Both need Docker; the kind repro also
needs [kind](https://kind.sigs.k8s.io/), `kubectl` and `helm`.

## Integration benchmark

`pkg/mounter/unitbus_integration_test.go` (build tag `systemd_integration`)
talks to systemd as root, so run it where systemd is PID 1 and you don't mind
transient units: a throwaway kind node container works, no cluster needed.

```sh
ARCH=$(docker info --format '{{.Architecture}}' | sed 's/aarch64/arm64/;s/x86_64/amd64/')
GOOS=linux GOARCH=$ARCH CGO_ENABLED=0 go test -c -tags systemd_integration -o /tmp/unitbus.test ./pkg/mounter
docker run -d --name csi-s3-sd --privileged --security-opt seccomp=unconfined --security-opt apparmor=unconfined \
  --tmpfs /tmp --tmpfs /run --volume /var --cgroupns=private kindest/node:v1.33.0
docker cp /tmp/unitbus.test csi-s3-sd:/unitbus.test
docker exec csi-s3-sd systemctl --version | head -1
docker exec csi-s3-sd /unitbus.test -test.run TestSystemdIntegration -test.v -bench.units 200 -bench.flush 2s
docker rm -f csi-s3-sd
```

- `TestSystemdIntegrationSmoke`: a unit that is not loaded is listed as absent
  and stays unloaded; a running unit's `ExecStart` target; the `other_target`,
  timeout and signalled `stopped` outcomes, with sane stop phases.
- `TestSystemdIntegrationBenchmark`: starts `-bench.units` units whose process
  takes `-bench.flush` to exit after SIGTERM, stops them together and waits for
  each, twice per mode: `legacy` (a copy of the old wait: a go-systemd
  connection per wait, property reads of both unit names, a 500 ms poll) and
  `signals` (the shared connection). Each run logs a `RESULT` line: wall time,
  wait p50/p95/max, D-Bus calls per wait and PID 1 CPU time.

To load PID 1 during the run, churn mounts in another shell:

```sh
docker exec csi-s3-sd sh -c 'mkdir -p /mnt/churn; while :; do mount -t tmpfs none /mnt/churn; umount /mnt/churn; done'
```

## kind repro

`repro.sh <image> [pods]` creates a kind cluster `csi-s3-repro` (deleted at the
end unless `KEEP_CLUSTER=1`), limits the node to 2 CPUs, installs SeaweedFS (S3) and the
chart with `<image>`, starts `pods` pods (default 30), each writing 20 MiB to
an inline GeeseFS volume and mounting a second, clean one, then deletes them
all at once while churning mounts on the node. It writes to `$OUT` (default
`/tmp/csi-s3-repro-<image>`) and prints a summary:

| Line | Meaning |
| --- | --- |
| `all_gone_s`, `pid1_cpu_ticks` | time until no mounter unit is left; PID 1 CPU meanwhile (1/100 s) |
| `timeouts`, `errors` | unpublish summaries with `unit_wait=timeout` / `result=error` |
| `wait_unit_s` | wait for the unit of a volume that was flushing |
| `detected_by`, `dbus_calls` | how waits saw the stop and how many D-Bus calls they took |
| `pid1_rt_ms` | `systemctl show -p Version` round trip during the deletes |
| `reconnects`, `plugin_cpu_s` | from the plugin's metrics |
| `objects`, `leftover_*` | files that reached the S3 server in full (want = pods); units and drop-ins left on the node |

Compare images built from two commits, and the kill switch:

```sh
git clone . /tmp/csi-s3-old && git -C /tmp/csi-s3-old checkout <base>
docker build -t csi-s3:old /tmp/csi-s3-old
docker build -t csi-s3:new .
test/kind/repro.sh csi-s3:old 30
test/kind/repro.sh csi-s3:new 30
EXTRA_HELM_ARGS="--set unitWait.signals=false" \
  OUT=/tmp/csi-s3-repro-killswitch test/kind/repro.sh csi-s3:new 30
```

Notes: the node needs `/dev/fuse` (Docker Desktop and most Linux hosts have
it). GeeseFS ignores `readOnly`, so the second volume is only clean, not
read-only. kind nodes have no system bus, so the plugin always uses systemd's
private socket here.
