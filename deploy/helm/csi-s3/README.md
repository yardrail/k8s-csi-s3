# Helm chart for csi-s3

This chart adds S3 volume support to your cluster.

## Install chart

- Helm 2.x: `helm install [--set secret.accessKey=... --set secret.secretKey=... ...] --namespace kube-system --name csi-s3 .`
- Helm 3.x: `helm install [--set secret.accessKey=... --set secret.secretKey=... ...] --namespace kube-system csi-s3 .`

After installation succeeds, you can get a status of Chart: `helm status csi-s3`.

## Delete Chart

- Helm 2.x: `helm delete --purge csi-s3`
- Helm 3.x: `helm uninstall csi-s3 --namespace kube-system`

## Configuration

By default, this chart creates a secret and a storage class. You should at least set `secret.accessKey` and `secret.secretKey`
to your [Yandex Object Storage](https://cloud.yandex.com/en-ru/services/storage) keys for it to work.

The following table lists all configuration parameters and their default values.

| Parameter                    | Description                                                            | Default                                                |
| ---------------------------- | ---------------------------------------------------------------------- | ------------------------------------------------------ |
| `storageClass.create`        | Specifies whether the storage class should be created                  | true                                                   |
| `storageClass.name`          | Storage class name                                                     | csi-s3                                                 |
| `storageClass.singleBucket`  | Use a single bucket for all dynamically provisioned persistent volumes |                                                        |
| `storageClass.mounter`       | Mounter to use. Either geesefs, s3fs or rclone. geesefs recommended    | geesefs                                                |
| `storageClass.mountOptions`  | GeeseFS mount options                                                  | `--memory-limit 1000 --dir-mode 0777 --file-mode 0666` |
| `storageClass.reclaimPolicy` | Volume reclaim policy                                                  | Delete                                                 |
| `storageClass.annotations`   | Annotations for the storage class                                      |                                                        |
| `secret.create`              | Specifies whether the secret should be created                         | true                                                   |
| `secret.name`                | Name of the secret                                                     | csi-s3-secret                                          |
| `secret.accessKey`           | S3 Access Key                                                          |                                                        |
| `secret.secretKey`           | S3 Secret Key                                                          |                                                        |
| `secret.endpoint`            | Endpoint                                                               | https://storage.yandexcloud.net                        |
| `secret.region`              | Region                                                                 |                         |
| `metrics.enabled`            | Serve Prometheus metrics from the node plugin at `/metrics`            | false                                                  |
| `metrics.port`               | Port the node plugin serves metrics on (also a `metrics` containerPort) | 9810                                                   |
| `metrics.podAnnotations`     | Add `prometheus.io/scrape`/`port`/`path` annotations to node plugin pods | false                                                  |
| `unitWait.signals`           | How unpublish learns a mounter unit stopped: systemd signals (default, recommended) or, if `false`, a fallback that polls every 500 ms. Sets `--unit-wait-signals`; see [Unit wait mode](#unit-wait-mode) | true |
| `tolerations.all`            | Tolerate all taints by the CSI-S3 node driver (mounter)                | false                                                  |
| `tolerations.node`           | Custom tolerations for the CSI-S3 node driver (mounter)                | []                                                     |
| `tolerations.controller`     | Custom tolerations for the CSI-S3 controller (provisioner)             | []                                                     |

## Metrics

With `metrics.enabled=true` the node plugin serves Prometheus metrics on `metrics.port` at `/metrics`
(the driver flag `--metrics-address`, or env `METRICS_ADDRESS`; empty disables it):

| Metric                                    | Type      | Labels                                                                                   |
| ----------------------------------------- | --------- | ---------------------------------------------------------------------------------------- |
| `csi_s3_node_operation_duration_seconds`  | histogram | `operation` (publish, unpublish, stage, unstage), `mounter`, `result` (success, error)  |
| `csi_s3_unpublish_unit_wait_seconds`      | histogram | `mounter`, `result` (stopped, gone, other_target, no_systemd, timeout)                   |
| `csi_s3_node_operations_in_flight`        | gauge     | `operation`                                                                              |
| `csi_s3_unit_stop_phase_seconds`          | histogram | `mounter`, `phase` (mounter_exit, stop_post, detect)                                     |
| `csi_s3_systemd_call_duration_seconds`    | histogram | `call` (dial, list_units, get_exec_start, stop_unit, reset_failed_unit, start_transient_unit) |
| `csi_s3_unit_wait_detected_total`         | counter   | `by` (initial, signal, removed, poll)                                                    |
| `csi_s3_systemd_reconnects_total`         | counter   |                                                                                          |

`csi_s3_unpublish_unit_wait_seconds` is the time NodeUnpublishVolume (and NodeUnstageVolume) waits, after
unmounting, for the mounter's systemd unit to stop, i.e. for the FUSE daemon to flush and exit. `mounter` is
`unknown` when it can't be told (e.g. no mounter unit was found on unpublish). Buckets span 50 ms to 10 min.

The wait follows systemd's signals on one connection to systemd shared by all operations of the plugin.
The other metrics tell where the time goes:

- `csi_s3_unit_stop_phase_seconds` splits a stop that systemd signalled: `mounter_exit` from the unmount to
  the mounter's exit (its flush), `stop_post` from then until the unit was inactive (`ExecStopPost`), and
  `detect` from then until the plugin saw it. A large `detect`, or a slow `list_units` call, means systemd
  is slow to answer; a large `mounter_exit` is the flush itself.
- `csi_s3_systemd_call_duration_seconds` times each D-Bus call to systemd (failed ones included) and each
  connection (`dial`).
- `csi_s3_unit_wait_detected_total` counts how waits that found no unit left saw it: `initial` (no unit on
  the first query), `signal`, `removed` (`UnitRemoved` signal) or `poll` (a later query, i.e. a signal was
  missed or polling is on).
- `csi_s3_systemd_reconnects_total` counts connections made again after systemd closed one (e.g. a
  daemon-reexec). Closing the connection after 30 s without use is not counted.

Every node operation also logs a one-line summary at INFO with the volume ID, target path, mounter, result and
the duration of each step, e.g.:

```
NodeUnpublishVolume volume_id=csi-abc target=/var/lib/kubelet/pods/.../mount mounter=gcsfuse result=success total=12.031s unmount=0.012s wait_unit=12.018s unit_wait=stopped released=true detected_by=signal dbus_calls=2 dbus_max=0.004s mounter_exit=11.950s stop_post=0.060s detect_lag=0.008s
```

`detected_by`, `dbus_calls` (calls to systemd during the wait; 2 when the first answer was followed by a
signal) and `dbus_max` (the slowest) are logged for every wait that reached systemd; `mounter_exit`,
`stop_post` and `detect_lag` only for a stop systemd signalled with its timestamps.

## Unit wait mode

On `NodeUnpublishVolume`/`NodeUnstageVolume` the node plugin waits for the mounter's systemd unit to
stop, so buffered writes are flushed before the volume is reported unmounted. `unitWait.signals` (the
node plugin's `--unit-wait-signals` flag) chooses how it learns that the unit stopped:

| | `true` (default, recommended) | `false` (fallback) |
|---|---|---|
| How | Listens for systemd's `PropertiesChanged`/`UnitRemoved` signals on one shared connection; lists the units again every 5-15 s only as a safety net | Lists the units every 500 ms |
| Calls to systemd per wait | 2 | 1 per 500 ms of waiting |
| Stop noticed | As soon as systemd reports it | Up to 500 ms later |
| Load on PID 1 | Lowest | Higher on nodes with many concurrent unmounts |

Both modes use the same shared connection and lightweight calls, and mount volumes the same way; only
the way a stop is noticed differs.

**When to switch to `false`:** only as a fallback if signal handling misbehaves on your nodes, e.g.:

- `csi_s3_unit_wait_detected_total{by="poll"}` is more than a few percent of
  `csi_s3_unit_wait_detected_total{by=~"signal|removed"}`: signals are lost or late;
- unpublish waits end in `timeout` (`csi_s3_unpublish_unit_wait_seconds{result="timeout"}`, or
  `unit_wait=timeout` in the logs) although the units are gone;
- the node plugin's CPU (`process_cpu_seconds_total`) is high: it receives every unit signal on the node;
- `csi_s3_systemd_reconnects_total` keeps rising.

```yaml
unitWait:
  signals: false
```

Switching needs no other change and takes effect when the DaemonSet's pods restart. Switch back to `true`
once the cause is understood, and please open an issue with the metrics above so signal mode can be
fixed.
