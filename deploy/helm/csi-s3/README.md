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

`csi_s3_unpublish_unit_wait_seconds` is the time NodeUnpublishVolume (and NodeUnstageVolume) waits, after
unmounting, for the mounter's systemd unit to stop, i.e. for the FUSE daemon to flush and exit. `mounter` is
`unknown` when it can't be told (e.g. no mounter unit was found on unpublish). Buckets span 50 ms to 10 min.

Every node operation also logs a one-line summary at INFO with the volume ID, target path, mounter, result and
the duration of each step, e.g.:

```
NodeUnpublishVolume volume_id=csi-abc target=/var/lib/kubelet/pods/.../mount mounter=gcsfuse result=success total=12.031s unmount=0.012s wait_unit=12.018s unit_wait=stopped released=true
```
