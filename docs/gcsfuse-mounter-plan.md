# gcsfuse mounter: research and plan

Status: implemented on `spike/unpublish-wait`. Not yet verified on a cluster.

## Why

yardrail #604 mounts each gVisor sandbox pod's run prefixes as csi-s3 CSI inline volumes, mounted
on the node. Spike #605 showed GeeseFS is not usable against GCS:

- GCS's S3-compatible XML API has no `UploadPartCopy`, so append / overwrite / in-place edit of an
  existing object over 5 MiB silently loses data, and GeeseFS still exits 0.
- HMAC keys need an exception to the org policy `iam.disableServiceAccountKeyCreation`.

So GKE uses gcsfuse (GCS native API, credentials from the node, no HMAC). Local kind keeps GeeseFS
on SeaweedFS. The mounter is chosen per volume with the existing `mounter` volume attribute.

## Research (gcsfuse v3.11.7 source and docs)

| Topic | Finding |
|---|---|
| Releases | GitHub releases ship only `.deb`/`.rpm` per arch (`gcsfuse_<ver>_{amd64,arm64}.deb`), no bare binary. The `.deb` holds `/usr/bin/gcsfuse`, a statically linked Go binary (checked with `file` for both arches), so it runs on alpine and on the COS host with no libraries. Latest lines: v3.11.7 (2026-12-02) and v4.0.0 (2026-11-24). |
| Mounting | `jacobsa/fuse` first tries a direct `mount(2)` on `/dev/fuse` and only falls back to `fusermount3`/`fusermount` on `EPERM`. A root host unit never needs `fusermount` to mount. |
| Foreground | Without `--foreground` gcsfuse daemonizes (re-execs itself), which would make systemd lose the main process. The unit must pass `--foreground`. Logs then go to stdout, so to the journal. |
| Credentials | Application Default Credentials: `GOOGLE_APPLICATION_CREDENTIALS`, then gcloud's well-known file, then the GCE metadata server. `--key-file` takes a service account key. `--token-url` (hidden) fetches tokens from a URL; Google's own CSI driver uses it. |
| Prefix | `--only-dir <dir>` mounts one prefix. gcsfuse applies `path.Clean(dir) + "/"`, so a trailing slash is harmless. The prefix does not have to exist. |
| Directories | Without `--implicit-dirs`, a directory exists only if a `dir/` placeholder object does. Objects written through the API (the worker staging `stg/`) have none. |
| Ownership | `--uid`/`--gid` (default: the gcsfuse process's) and `--file-mode`/`--dir-mode` (default 0644/0755) are fixed for the whole mount. `chmod`/`chown` are silently ignored. gcsfuse does not check permissions itself and has no privilege drop. `-o allow_other` is needed for any other user, root included. |
| Writes, new file | Streaming writes (default since v3.0): data is uploaded as it is written, from memory blocks (32 MiB each, `--write-global-max-blocks` default 4). Above that many files open for writing at once, further files fall back to staged writes. The object is finalized on `close`; `fsync` does not finalize it. |
| Writes, existing file | Any write to an existing object, an out-of-order write, a read or a downward truncate during a streaming write moves the file to staged writes: the whole object is downloaded to `--temp-dir`, edited there, and re-uploaded as a new generation on `close`/`fsync`. Append and overwrite are therefore correct at any size, at the cost of a full re-upload (an append to an object of at least 2 MiB uploads only the new part, composed server-side). |
| Durability | `close` and `fsync` return only after the upload (the `FLUSH` op is synchronous). An upload error is returned to the caller of `close` as `EIO`. Nothing is uploaded in the background after close. |
| Temp dir | Default is the system temp dir. On COS `/tmp` is tmpfs, so staged writes would use RAM. Temp files are anonymous (created then unlinked), so they never outlive the process. |
| Unmount | After the kernel unmounts the target, `Join` returns and gcsfuse exits 0. No dirty data is left then, because the kernel refuses a non-lazy unmount while files are open and every close has already uploaded. |
| SIGTERM | gcsfuse calls `fusermount -u` on its mount point and force-exits **with status 0 after 30 s** whatever happened. It needs `fusermount` on the host for this. |
| Exit codes | 0 after a clean unmount (and after a forced SIGTERM exit). Non-zero when the mount fails at start (bad flag, no credentials, 403 on the bucket). A failed upload never changes the exit code. |
| Caches | Metadata (stat) cache TTL 60 s, negative entries 5 s, kernel list cache off. A change made to the bucket by another writer can be hidden for up to 60 s. |
| Rename | Renaming a directory fails in a flat-namespace bucket unless `--rename-dir-limit` is set; it is then a non-atomic copy and delete of each object. Hierarchical-namespace buckets rename atomically. |

## Decisions

### 1. Credentials

gcsfuse runs in a transient systemd unit on the host, so ADC reaches the real GCE metadata server
and gets the **node pool's service account**. No secret is needed. Grant that account
`roles/storage.objectUser` on the bucket.

- Trade-off: Workload Identity does not apply. The gke-metadata-server only serves pods, and the
  plugin pod's Kubernetes service account token is not visible to a host unit. Every volume on the
  node uses the same identity, and anything else with host-network access on that node can use it
  too. That is acceptable for #604: all sandboxes mount the same bucket, and the sandbox pods (gVisor,
  no host network) cannot reach the node's token.
- A keyless per-pod identity is possible later: declare `tokenRequests` on the `CSIDriver` so kubelet
  hands the pod's service account token to NodePublish, write it to a file on the node, and point
  the unit's `GOOGLE_APPLICATION_CREDENTIALS` at an `external_account` (workload identity
  federation) credential file that reads it. It needs `requiresRepublish` to refresh the token.
  Not done here.
- The secret reference is optional for gcsfuse. The node server builds an S3 client from the secret
  only for the S3 mounters. Dynamic provisioning (the controller) still needs S3 credentials, so
  gcsfuse is for inline volumes and pre-provisioned PVs.
- `--key-file` is filtered out in systemd mode (it reads a host file), like GeeseFS's `shared-config`.

### 2. Bucket and prefix

`bucketName` is the bucket argument. `prefix`, with leading and trailing slashes trimmed, becomes
`--only-dir`; an empty prefix mounts the whole bucket. A read-only inline volume (`csi.readOnly: true`)
adds `-o ro`. A user-supplied `--only-dir` is always dropped, because the prefix is the volume's
boundary.

### 3. Unit naming and the unpublish wait

The unit is `gcsfuse-<escaped volumeID>.service`. NodeUnpublish does not know which mounter a
volume used, so `WaitForUnitStopped` and `SystemdUnmount` now look at one unit per known prefix
(`geesefs-`, `gcsfuse-`). A unit that does not exist reads as inactive, so the extra lookup is free.

NodeUnpublish unmounts the target, which makes gcsfuse exit, then waits for the unit to stop. With
gcsfuse there is little to wait for: uploads happened on close. The wait still covers the process
shutting down. `TimeoutStopSec=600` is shared with GeeseFS.

### 4. Fixes for both systemd mounters

- **Binary copy race.** The copy to the plugin directory is now serialized by a mutex, written to a
  temp file in the same directory and renamed into place, and skipped when size and mtime match.
  systemd can never exec a half-written file, and a running binary is replaced without `ETXTBSY`.
- **Unit ends `failed` after a clean stop.** The drop-in is now `ExecStopPost=-/bin/umount -f -l
  <target>`. The `-` prefix makes systemd ignore the exit status (32 when already unmounted). A
  `failed` unit now means the mounter itself failed.

The systemd start code is shared by both mounters (`pkg/mounter/systemd.go`). GeeseFS behaviour is
otherwise unchanged.

### 5. Options

Defaults, placed before the user's `options` so the user can override them:

| Flag | Why |
|---|---|
| `--implicit-dirs` | Objects written through the API have no directory placeholders. |
| `-o allow_other` | The pod's users are not the mounting user. |
| `--uid 65534 --gid 65534` | Same owner as GeeseFS (`--setuid/--setgid 65534`), so tools see the same thing on kind and GKE. |
| `--file-mode 0777 --dir-mode 0777` | As in #604. gVisor checks mode bits itself, `chmod` is ignored, and tools must be able to execute what they write. |
| `--rename-dir-limit 200000` | Otherwise `mv` of a directory fails in a flat bucket. A sandbox prefix has one writer, so the non-atomic rename is acceptable. |

Set by the driver after the user's options: `--foreground`, `--temp-dir`, `--only-dir`, `-o ro`.

Filtered from the user's options:

- always: `foreground`, `only-dir`;
- in systemd mode (they touch the host's file system): `log-file`, `cache-dir`, `temp-dir`,
  `key-file`, `config-file`, `kernel-params-file`, `wire-log`, `workload-insight-output-file`.

`--no-systemd` runs gcsfuse inside the plugin container, as for GeeseFS, and allows those options.

**Temp dir:** `<plugin dir>/gcsfuse-tmp/<escaped volumeID>` on the node disk
(`/var/lib/kubelet/plugins/ru.yandex.s3.csi/...`), created at mount and removed after the unit
stops in NodeUnpublish/NodeUnstage, or when the mount fails. Staged writes need free node disk for
the full size of each file being modified.

Metadata cache settings are left at gcsfuse's defaults: each mount starts with an empty cache and
is the only writer of `out/` while it is mounted.

### 6. Image

A build stage downloads the pinned `.deb` for `TARGETARCH`, checks its SHA-256, and extracts
`/usr/bin/gcsfuse`. The binary is static, so the alpine base needs nothing new. Pinned to
**v3.11.7**, the latest patch of the v3 line; v4.0.0 is two weeks old. The host needs only
`/dev/fuse` and `/bin/umount`. `fusermount` on the host matters only for the SIGTERM path below.

### 7. Tests

Table-driven unit tests, no live GCS: argument construction, option filtering, prefix handling,
unit names, the binary copy, and the node server's choice of whether to build an S3 client.

## Known limits

- `systemctl stop` (the PV NodeUnstage path) sends SIGTERM. If the host has no `fusermount`,
  gcsfuse cannot unmount itself and exits after 30 s; `ExecStopPost` then unmounts. Inline volumes
  do not take this path.
- A mount that fails at start (for example 403 on the bucket) surfaces as `Timeout waiting for
  mount` after 30 s. The reason is in `journalctl -u 'gcsfuse-*'` on the node.
- A failed upload is reported to the tool as `EIO` on `close`, never by the unit's exit status.
  #604's check of the bucket listing against the manifest is still needed.
- `fsync` does not make a streaming-write file visible in the bucket; only `close` does.
