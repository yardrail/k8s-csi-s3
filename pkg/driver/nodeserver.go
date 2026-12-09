/*
Copyright 2017 The Kubernetes Authors.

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

package driver

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"time"

	"github.com/golang/glog"
	"github.com/yandex-cloud/k8s-csi-s3/pkg/metrics"
	"github.com/yandex-cloud/k8s-csi-s3/pkg/mounter"
	"github.com/yandex-cloud/k8s-csi-s3/pkg/s3"
	mount "k8s.io/mount-utils"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type nodeServer struct {
	csi.UnimplementedNodeServer
	driver *driver

	// metrics and now default to metrics.Default and time.Now; tests set them.
	metrics *metrics.Metrics
	now     func() time.Time
}

// Seams for tests: the host mount table and systemd.
var (
	newMountInterface  = func() mount.Interface { return mount.New("") }
	waitForUnitStopped = mounter.WaitForUnitStopped
	releaseVolume      = mounter.ReleaseVolume
)

// volumeMounterType returns the type of mounter a volume with this context
// uses. The secret never names one (s3.ConfigFromSecret), so the context decides.
func volumeMounterType(volumeContext map[string]string) string {
	return mounter.Type(&s3.FSMeta{Mounter: volumeContext[mounter.TypeKey]}, nil)
}

func (ns *nodeServer) trace(method, op, volumeID, target string) *opTrace {
	m, now := ns.metrics, ns.now
	if m == nil {
		m = metrics.Default
	}
	if now == nil {
		now = time.Now
	}
	return newOpTrace(m, now, method, op, volumeID, target)
}

func getMeta(bucketName, prefix string, context map[string]string) *s3.FSMeta {
	mountOptions := make([]string, 0)
	mountOptStr := context[mounter.OptionsKey]
	if mountOptStr != "" {
		re, _ := regexp.Compile(`([^\s"]+|"([^"\\]+|\\")*")+`)
		re2, _ := regexp.Compile(`"([^"\\]+|\\")*"`)
		re3, _ := regexp.Compile(`\\(.)`)
		for _, opt := range re.FindAll([]byte(mountOptStr), -1) {
			// Unquote options
			opt = re2.ReplaceAllFunc(opt, func(q []byte) []byte {
				return re3.ReplaceAll(q[1:len(q)-1], []byte("$1"))
			})
			mountOptions = append(mountOptions, string(opt))
		}
	}
	capacity, _ := strconv.ParseInt(context["capacity"], 10, 64)
	return &s3.FSMeta{
		BucketName:    bucketName,
		Prefix:        prefix,
		Mounter:       context[mounter.TypeKey],
		MountOptions:  mountOptions,
		CapacityBytes: capacity,
	}
}

func (ns *nodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (_ *csi.NodePublishVolumeResponse, err error) {
	volumeID := req.GetVolumeId()
	targetPath := req.GetTargetPath()
	stagingTargetPath := req.GetStagingTargetPath()
	t := ns.trace("NodePublishVolume", metrics.OpPublish, volumeID, targetPath)
	t.mounter = volumeMounterType(req.GetVolumeContext())
	defer func() { t.finish(err) }()

	// Check arguments
	if req.GetVolumeCapability() == nil {
		return nil, status.Error(codes.InvalidArgument, "Volume capability missing in request")
	}
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}
	if len(targetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Target path missing in request")
	}

	// CSI inline ephemeral volume: no staging path, mount directly to target.
	if len(stagingTargetPath) == 0 {
		t.set("ephemeral", true)
		var notMnt bool
		if err := t.step("check_mount", func() (err error) { notMnt, err = checkMount(targetPath); return err }); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if !notMnt {
			t.set("already_mounted", true)
			return &csi.NodePublishVolumeResponse{}, nil
		}
		bucketName, prefix := bucketPrefixFromContext(req.VolumeContext, volumeID)
		cfg, err := mounterConfig(req.VolumeContext, req.GetSecrets())
		if err != nil {
			return nil, err
		}
		meta := getMeta(bucketName, prefix, req.VolumeContext)
		meta.ReadOnly = req.GetReadonly()
		m, err := mounter.New(meta, cfg)
		if err != nil {
			return nil, err
		}
		glog.V(3).Infof("Ephemeral volume %v: mounting %v/%v to %v", volumeID, bucketName, prefix, targetPath)
		if err := t.step("mount", func() error { return m.Mount(targetPath, volumeID) }); err != nil {
			return nil, err
		}
		return &csi.NodePublishVolumeResponse{}, nil
	}

	// PV/PVC flow: bind-mount from staging path.
	var notMnt bool
	if err := t.step("check_staging", func() (err error) { notMnt, err = checkMount(stagingTargetPath); return err }); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if notMnt {
		bucketName, prefix := volumeIDToBucketPrefix(volumeID)
		cfg, err := mounterConfig(req.VolumeContext, req.GetSecrets())
		if err != nil {
			return nil, err
		}
		meta := getMeta(bucketName, prefix, req.VolumeContext)
		m, err := mounter.New(meta, cfg)
		if err != nil {
			return nil, err
		}
		if err := t.step("mount_staging", func() error { return m.Mount(stagingTargetPath, volumeID) }); err != nil {
			return nil, err
		}
	}

	if err := t.step("check_mount", func() (err error) { notMnt, err = checkMount(targetPath); return err }); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !notMnt {
		t.set("already_mounted", true)
		return &csi.NodePublishVolumeResponse{}, nil
	}

	readOnly := req.GetReadonly()
	mountFlags := req.GetVolumeCapability().GetMount().GetMountFlags()
	attrib := req.GetVolumeContext()

	glog.V(4).Infof("target %v\nreadonly %v\nvolumeId %v\nattributes %v\nmountflags %v\n",
		targetPath, readOnly, volumeID, attrib, mountFlags)

	cmd := exec.Command("mount", "--bind", stagingTargetPath, targetPath)
	cmd.Stderr = os.Stderr
	glog.V(3).Infof("Binding volume %v from %v to %v", volumeID, stagingTargetPath, targetPath)
	var out []byte
	if err := t.step("bind_mount", func() (err error) { out, err = cmd.Output(); return err }); err != nil {
		return nil, fmt.Errorf("Error running mount --bind %v %v: %s", stagingTargetPath, targetPath, out)
	}

	glog.V(4).Infof("s3: volume %s successfully mounted to %s", volumeID, targetPath)

	return &csi.NodePublishVolumeResponse{}, nil
}

func (ns *nodeServer) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (_ *csi.NodeUnpublishVolumeResponse, err error) {
	volumeID := req.GetVolumeId()
	targetPath := req.GetTargetPath()
	t := ns.trace("NodeUnpublishVolume", metrics.OpUnpublish, volumeID, targetPath)
	defer func() { t.finish(err) }()

	// Check arguments
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}
	if len(targetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Target path missing in request")
	}

	if err := t.step("unmount", func() error { return unmountIfMounted(newMountInterface(), targetPath) }); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	res, err := t.waitForUnit(volumeID, targetPath, unpublishTimeout())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if res.Released {
		releaseVolume(volumeID)
	}
	glog.V(4).Infof("s3: volume %s has been unmounted from %s.", volumeID, targetPath)
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// unmountIfMounted unmounts path if it is a mount point, including a FUSE mount
// whose daemon is gone. A missing path is not an error.
func unmountIfMounted(m mount.Interface, path string) error {
	notMnt, err := m.IsLikelyNotMountPoint(path)
	switch {
	case os.IsNotExist(err):
		return nil
	case mount.IsCorruptedMnt(err):
		// dead FUSE daemon: still mounted, unmount below
	case err != nil:
		return err
	case notMnt:
		return nil
	}
	glog.V(3).Infof("Unmounting %v", path)
	return m.Unmount(path)
}

func unpublishTimeout() time.Duration {
	if d, err := time.ParseDuration(os.Getenv("UNPUBLISH_TIMEOUT")); err == nil && d > 0 {
		return d
	}
	return 10 * time.Minute
}

func (ns *nodeServer) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (_ *csi.NodeStageVolumeResponse, err error) {
	volumeID := req.GetVolumeId()
	stagingTargetPath := req.GetStagingTargetPath()
	t := ns.trace("NodeStageVolume", metrics.OpStage, volumeID, stagingTargetPath)
	t.mounter = volumeMounterType(req.GetVolumeContext())
	defer func() { t.finish(err) }()
	bucketName, prefix := volumeIDToBucketPrefix(volumeID)

	// Check arguments
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}

	if len(stagingTargetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Target path missing in request")
	}

	if req.VolumeCapability == nil {
		return nil, status.Error(codes.InvalidArgument, "NodeStageVolume Volume Capability must be provided")
	}

	var notMnt bool
	if err := t.step("check_mount", func() (err error) { notMnt, err = checkMount(stagingTargetPath); return err }); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !notMnt {
		t.set("already_mounted", true)
		return &csi.NodeStageVolumeResponse{}, nil
	}
	cfg, err := mounterConfig(req.VolumeContext, req.GetSecrets())
	if err != nil {
		return nil, err
	}

	meta := getMeta(bucketName, prefix, req.VolumeContext)
	m, err := mounter.New(meta, cfg)
	if err != nil {
		return nil, err
	}
	if err := t.step("mount", func() error { return m.Mount(stagingTargetPath, volumeID) }); err != nil {
		return nil, err
	}

	return &csi.NodeStageVolumeResponse{}, nil
}

func (ns *nodeServer) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (_ *csi.NodeUnstageVolumeResponse, err error) {
	volumeID := req.GetVolumeId()
	stagingTargetPath := req.GetStagingTargetPath()
	t := ns.trace("NodeUnstageVolume", metrics.OpUnstage, volumeID, stagingTargetPath)
	defer func() { t.finish(err) }()

	// Check arguments
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}
	if len(stagingTargetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Target path missing in request")
	}

	var proc *os.Process
	if err := t.step("find_process", func() (err error) { proc, err = mounter.FindFuseMountProcess(stagingTargetPath); return err }); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if proc != nil {
		// The mounter runs inside this container (no systemd): unmount and wait for it.
		if err := t.step("fuse_unmount", func() error { return mounter.FuseUnmount(stagingTargetPath) }); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		mounter.ReleaseVolume(volumeID)
		return &csi.NodeUnstageVolumeResponse{}, nil
	}

	// The mounter runs in a systemd unit on the host. Unmount the staging path here,
	// as root, rather than stopping the unit: the mounter then flushes dirty data and
	// exits on its own. Stopping the unit makes the mounter unmount itself, which it
	// can't do unprivileged under /var/lib/kubelet, and systemd kills it after
	// TimeoutStopSec with the data still unflushed.
	if err := t.step("unmount", func() error { return unmountIfMounted(newMountInterface(), stagingTargetPath) }); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	res, err := t.waitForUnit(volumeID, stagingTargetPath, unpublishTimeout())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if res.Released {
		releaseVolume(volumeID)
	}
	glog.V(4).Infof("s3: volume %s has been unmounted from stage path %v.", volumeID, stagingTargetPath)

	return &csi.NodeUnstageVolumeResponse{}, nil
}

// NodeGetCapabilities returns the supported capabilities of the node server
func (ns *nodeServer) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	nscap := &csi.NodeServiceCapability{
		Type: &csi.NodeServiceCapability_Rpc{
			Rpc: &csi.NodeServiceCapability_RPC{
				Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
			},
		},
	}

	return &csi.NodeGetCapabilitiesResponse{
		Capabilities: []*csi.NodeServiceCapability{
			nscap,
		},
	}, nil
}

func (ns *nodeServer) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	return &csi.NodeExpandVolumeResponse{}, status.Error(codes.Unimplemented, "NodeExpandVolume is not implemented")
}

func (ns *nodeServer) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return &csi.NodeGetInfoResponse{
		NodeId: ns.driver.nodeID,
	}, nil
}

func (ns *nodeServer) NodeGetVolumeStats(ctx context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "NodeGetVolumeStats is not implemented")
}

// mounterConfig returns the configuration the volume's mounter needs. The S3
// mounters require the secret to describe a usable S3 endpoint. A mounter with
// its own credentials (gcsfuse) does not, and its volumes may have no secret.
func mounterConfig(volumeContext, secrets map[string]string) (*s3.Config, error) {
	if !mounter.UsesS3Credentials(volumeContext[mounter.TypeKey]) {
		return s3.ConfigFromSecret(secrets), nil
	}
	s3Client, err := s3.NewClientFromSecret(secrets)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize S3 client: %s", err)
	}
	return s3Client.Config, nil
}

func bucketPrefixFromContext(ctx map[string]string, volumeID string) (string, string) {
	if b := ctx["bucketName"]; b != "" {
		return b, ctx["prefix"]
	}
	return volumeIDToBucketPrefix(volumeID)
}

func checkMount(targetPath string) (bool, error) {
	notMnt, err := mount.New("").IsLikelyNotMountPoint(targetPath)
	if err != nil {
		if os.IsNotExist(err) {
			if err = os.MkdirAll(targetPath, 0750); err != nil {
				return false, err
			}
			notMnt = true
		} else {
			return false, err
		}
	}
	return notMnt, nil
}
