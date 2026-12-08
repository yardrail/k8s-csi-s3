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

func (ns *nodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	targetPath := req.GetTargetPath()
	stagingTargetPath := req.GetStagingTargetPath()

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
		notMnt, err := checkMount(targetPath)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if !notMnt {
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
		if err := m.Mount(targetPath, volumeID); err != nil {
			return nil, err
		}
		return &csi.NodePublishVolumeResponse{}, nil
	}

	// PV/PVC flow: bind-mount from staging path.
	notMnt, err := checkMount(stagingTargetPath)
	if err != nil {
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
		if err := m.Mount(stagingTargetPath, volumeID); err != nil {
			return nil, err
		}
	}

	notMnt, err = checkMount(targetPath)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !notMnt {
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
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("Error running mount --bind %v %v: %s", stagingTargetPath, targetPath, out)
	}

	glog.V(4).Infof("s3: volume %s successfully mounted to %s", volumeID, targetPath)

	return &csi.NodePublishVolumeResponse{}, nil
}

func (ns *nodeServer) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	targetPath := req.GetTargetPath()

	// Check arguments
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}
	if len(targetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Target path missing in request")
	}

	if err := unmountIfMounted(mount.New(""), targetPath); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	released, err := mounter.WaitForUnitStopped(volumeID, targetPath, unpublishTimeout())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if released {
		mounter.ReleaseVolume(volumeID)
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

func (ns *nodeServer) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	stagingTargetPath := req.GetStagingTargetPath()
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

	notMnt, err := checkMount(stagingTargetPath)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !notMnt {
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
	if err := m.Mount(stagingTargetPath, volumeID); err != nil {
		return nil, err
	}

	return &csi.NodeStageVolumeResponse{}, nil
}

func (ns *nodeServer) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	stagingTargetPath := req.GetStagingTargetPath()

	// Check arguments
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}
	if len(stagingTargetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Target path missing in request")
	}

	proc, err := mounter.FindFuseMountProcess(stagingTargetPath)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if proc != nil {
		// The mounter runs inside this container (no systemd): unmount and wait for it.
		if err := mounter.FuseUnmount(stagingTargetPath); err != nil {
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
	if err := unmountIfMounted(mount.New(""), stagingTargetPath); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	released, err := mounter.WaitForUnitStopped(volumeID, stagingTargetPath, unpublishTimeout())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if released {
		mounter.ReleaseVolume(volumeID)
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
