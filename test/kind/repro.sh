#!/usr/bin/env bash
# Mass unpublish on a kind node: N pods, each with two inline GeeseFS volumes
# backed by an in-cluster S3 server (SeaweedFS), are deleted together while the node's PID 1 is
# kept busy with mount churn. Reports how long the unit waits took, PID 1 CPU
# and round-trip time, and checks that all data arrived and nothing was left
# behind. See README.md.
#
#   test/kind/repro.sh <image> [pods]
#
# Env: EXTRA_HELM_ARGS (e.g. --set unitWait.signals=false to poll instead),
# OUT (results directory), KEEP_CLUSTER=1 (don't delete the cluster at the end),
# NODE_CPUS (CPU limit of the node container, default 2).
set -euo pipefail

IMG=${1:?usage: $0 <image, e.g. csi-s3:new> [pods]}
N=${2:-30}
C=csi-s3-repro
NODE=$C-control-plane
CTX=kind-$C
K="kubectl --context $CTX"
OUT=${OUT:-/tmp/csi-s3-repro-$(echo "$IMG" | tr -c 'A-Za-z0-9.-' _)}
CHART=$(cd "$(dirname "$0")/../../deploy/helm/csi-s3" && pwd)
S3_IMG=${S3_IMG:-chrislusf/seaweedfs:4.57}
BUSYBOX_IMG=${BUSYBOX_IMG:-busybox:1.36}
# The chart's default sidecar images are single-platform: use the upstream ones.
REGISTRAR=${REGISTRAR:-registry.k8s.io/sig-storage/csi-node-driver-registrar:v2.16.0}
PROVISIONER=${PROVISIONER:-registry.k8s.io/sig-storage/csi-provisioner:v6.2.0}
mkdir -p "$OUT"

log() { echo "[$(date +%T)] $*" >&2; }

# Images the node would otherwise pull itself, possibly rate-limited. Only the
# node's platform is imported: "kind load" fails on a multi-platform image
# of which Docker holds one platform.
preload() {
	local platform
	platform=linux/$(docker info --format '{{.Architecture}}' | sed 's/aarch64/arm64/;s/x86_64/amd64/')
	for img in "$@"; do
		docker image inspect "$img" >/dev/null 2>&1 || docker pull -q --platform "$platform" "$img" >/dev/null
		docker save --platform "$platform" "$img" |
			docker exec -i $NODE ctr --namespace=k8s.io images import --digests --snapshotter=overlayfs - >/dev/null
	done
}

cleanup() {
	docker exec $NODE touch /tmp/stop-churn 2>/dev/null || true
	[ -n "${PF:-}" ] && kill "$PF" 2>/dev/null || true
	if [ "${KEEP_CLUSTER:-}" != 1 ]; then
		kind delete cluster --name $C >/dev/null 2>&1 || true
	fi
}
trap cleanup EXIT

# A fresh cluster per run: no leftovers of an earlier image.
kind delete cluster --name $C >/dev/null 2>&1 || true
log "creating cluster $C"
kind create cluster --name $C --wait 120s >/dev/null
docker exec $NODE test -c /dev/fuse || { log "the kind node has no /dev/fuse"; exit 1; }
docker update --cpus "${NODE_CPUS:-2}" $NODE >/dev/null # make PID 1 contended
docker exec $NODE systemctl --version | head -1 >"$OUT/systemd-version.txt"

log "loading images"
preload "$IMG" "$S3_IMG" "$BUSYBOX_IMG" "$REGISTRAR" "$PROVISIONER"

$K create ns repro >/dev/null
$K apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Secret
metadata: {name: s3-config, namespace: repro}
stringData:
  s3.json: |
    {"identities": [{"name": "repro", "credentials": [{"accessKey": "repro", "secretKey": "reprosecret"}],
      "actions": ["Admin", "Read", "Write", "List", "Tagging"]}]}
---
apiVersion: v1
kind: Pod
metadata: {name: s3, namespace: repro, labels: {app: s3}}
spec:
  containers:
  - name: s3
    image: $S3_IMG
    imagePullPolicy: IfNotPresent
    args: [server, -dir=/data, -ip.bind=0.0.0.0, -s3, -s3.port=8333, -s3.config=/etc/s3/s3.json]
    volumeMounts: [{name: data, mountPath: /data}, {name: config, mountPath: /etc/s3}]
    readinessProbe: {tcpSocket: {port: 8333}, periodSeconds: 2}
  volumes:
  - {name: data, emptyDir: {}}
  - {name: config, secret: {secretName: s3-config}}
---
apiVersion: v1
kind: Service
metadata: {name: s3, namespace: repro}
spec:
  selector: {app: s3}
  ports: [{port: 8333}]
EOF
$K -n repro wait --for=condition=Ready pod/s3 --timeout=180s >/dev/null
# The mounter runs on the node, under systemd: no cluster DNS, use the service IP.
IP=$($K -n repro get svc s3 -o jsonpath='{.spec.clusterIP}')
s3sh() { $K -n repro exec s3 -- sh -c "$1"; }
for _ in $(seq 60); do
	s3sh "echo 's3.bucket.create -name repro' | weed shell -master=localhost:9333" >/dev/null 2>&1 || true
	s3sh "echo 's3.bucket.list' | weed shell -master=localhost:9333" 2>/dev/null | grep -q repro && break
	sleep 2
done
s3sh "echo 's3.bucket.list' | weed shell -master=localhost:9333" 2>/dev/null | grep -q repro || { log "cannot create the bucket"; exit 1; }

log "installing $IMG"
# shellcheck disable=SC2086
helm --kube-context $CTX upgrade --install csi-s3 "$CHART" -n repro \
	--set images.csi="$IMG" --set images.registrar="$REGISTRAR" --set images.provisioner="$PROVISIONER" --set metrics.enabled=true --set storageClass.create=false \
	--set secret.accessKey=repro --set secret.secretKey=reprosecret --set secret.endpoint="http://$IP:8333" \
	${EXTRA_HELM_ARGS:-} >/dev/null
$K -n repro rollout status ds/csi-s3 --timeout=180s >/dev/null

log "starting $N pods"
for i in $(seq 1 "$N"); do
	cat <<EOF
apiVersion: v1
kind: Pod
metadata: {name: repro-$i, namespace: repro, labels: {app: repro}}
spec:
  terminationGracePeriodSeconds: 1
  containers:
  - name: w
    image: $BUSYBOX_IMG
    imagePullPolicy: IfNotPresent
    command: [sh, -c, "dd if=/dev/urandom of=/out/data bs=1M count=20 && sleep 100000"]
    volumeMounts: [{name: out, mountPath: /out}, {name: stg, mountPath: /stg, readOnly: true}]
  volumes:
  - name: out
    csi: {driver: ru.yandex.s3.csi, nodePublishSecretRef: {name: csi-s3-secret},
          volumeAttributes: {bucketName: repro, prefix: "p$i/out", mounter: geesefs}}
  - name: stg
    csi: {driver: ru.yandex.s3.csi, readOnly: true, nodePublishSecretRef: {name: csi-s3-secret},
          volumeAttributes: {bucketName: repro, prefix: "p$i/stg", mounter: geesefs}}
---
EOF
done | $K apply -f - >/dev/null
$K -n repro wait --for=condition=Ready pod -l app=repro --timeout=600s >/dev/null
sleep 15 # let the writes land in geesefs

log "deleting $N pods under mount churn"
docker exec -d $NODE sh -c 'rm -f /tmp/stop-churn; mkdir -p /mnt/churn; while [ ! -e /tmp/stop-churn ]; do mount -t tmpfs none /mnt/churn; umount /mnt/churn; done'
cpu() { docker exec $NODE awk '{print $14+$15}' /proc/1/stat; }
CPU0=$(cpu)
T0=$(date +%s)
(
	for _ in $(seq 100); do
		s=$(perl -MTime::HiRes=time -e 'printf "%d", time*1000')
		docker exec $NODE systemctl show -p Version >/dev/null
		e=$(perl -MTime::HiRes=time -e 'printf "%d", time*1000')
		echo $((e - s))
		sleep 0.3
		[ -e "$OUT/.done" ] && break
	done
) >"$OUT/pid1-rt-ms.txt" &
RT=$!
rm -f "$OUT/.done"
$K -n repro delete pod -l app=repro --wait=false >/dev/null
$K -n repro wait --for=delete pod -l app=repro --timeout=900s >/dev/null
while docker exec $NODE systemctl list-units --all --no-legend 'geesefs-*' | grep -q .; do sleep 1; done
ALL_GONE=$(($(date +%s) - T0))
PID1_TICKS=$(($(cpu) - CPU0))
docker exec $NODE touch /tmp/stop-churn
touch "$OUT/.done"
wait $RT || true

POD=$($K -n repro get pod -l app=csi-s3 -o name | head -1)
$K -n repro logs "$POD" -c csi-s3 >"$OUT/csi-s3.log"
# The summary lines, not the per-step ones (--v=4).
grep -E 'NodeUnpublishVolume volume_id=[^ ]+ target=' "$OUT/csi-s3.log" >"$OUT/unpublish.log" || true
$K -n repro port-forward "$POD" 9810:9810 >/dev/null 2>&1 &
PF=$!
sleep 3
curl -s localhost:9810/metrics |
	grep -E '^csi_s3_(unpublish_unit_wait|unit_stop_phase|systemd_call|unit_wait_detected|systemd_reconnects)|^process_cpu_seconds_total' \
		>"$OUT/metrics.txt" || true
kill $PF 2>/dev/null || true
PF=
LEFT_UNITS=$(docker exec $NODE sh -c "systemctl list-units --all --no-legend 'geesefs-*' | wc -l")
LEFT_DROPINS=$(docker exec $NODE sh -c 'ls /run/systemd/system | grep -c "^geesefs-" || true')
# Files that reached the S3 server in full (20 MiB each), read through its filer.
OBJECTS=$(s3sh "n=0; for i in \$(seq 1 $N); do
	[ \"\$(wget -qO- http://localhost:8888/buckets/repro/p\$i/out/data | wc -c)\" = 20971520 ] && n=\$((n+1)); done; echo \$n")

# p50/p95 of a list of numbers, one per line.
pct() { sort -n | awk '{a[NR]=$1} END {if (NR) printf "p50=%s p95=%s max=%s n=%d", a[int((NR+1)*0.5)], a[int(NR*0.95+0.5)>0?int(NR*0.95+0.5):1], a[NR], NR; else printf "n=0"}'; }
field() { grep -o " $1=[^ ]*" "${2:-/dev/stdin}" | cut -d= -f2 | sed 's/s$//'; }
{
	echo "image=$IMG pods=$N $(cat "$OUT/systemd-version.txt") extra_helm_args='${EXTRA_HELM_ARGS:-}'"
	echo "all_gone_s=$ALL_GONE pid1_cpu_ticks=$PID1_TICKS"
	echo "unpublish_calls=$(wc -l <"$OUT/unpublish.log" | tr -d ' ') timeouts=$(grep -c 'unit_wait=timeout' "$OUT/unpublish.log" || true) errors=$(grep -c 'result=error' "$OUT/unpublish.log" || true)"
	echo "outcomes: $(field unit_wait "$OUT/unpublish.log" | sort | uniq -c | tr -s ' \n' ' ')"
	echo "wait_unit_s (stopped): $(grep 'unit_wait=stopped' "$OUT/unpublish.log" | field wait_unit | pct)"
	echo "detected_by: $(field detected_by "$OUT/unpublish.log" | sort | uniq -c | tr -s ' \n' ' ')"
	echo "dbus_calls (stopped): $(grep 'unit_wait=stopped' "$OUT/unpublish.log" | field dbus_calls | sort -n | uniq -c | tr -s ' \n' ' ')"
	echo "pid1_rt_ms: $(pct <"$OUT/pid1-rt-ms.txt")"
	echo "reconnects: $(grep '^csi_s3_systemd_reconnects_total' "$OUT/metrics.txt" | awk '{print $2}')"
	echo "plugin_cpu_s: $(grep '^process_cpu_seconds_total' "$OUT/metrics.txt" | awk '{print $2}')"
	echo "objects=$OBJECTS (want $N) leftover_units=$LEFT_UNITS leftover_dropins=$LEFT_DROPINS"
} | tee "$OUT/summary.txt"
