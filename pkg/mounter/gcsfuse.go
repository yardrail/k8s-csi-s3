package mounter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	systemd "github.com/coreos/go-systemd/v22/dbus"
	"github.com/golang/glog"

	"github.com/yandex-cloud/k8s-csi-s3/pkg/s3"
)

const (
	gcsfuseCmd        = "gcsfuse"
	gcsfuseUnitPrefix = "gcsfuse-"
	// gcsfuseTempSubdir holds one directory per volume, under the plugin directory,
	// where gcsfuse stages writes to existing objects before uploading them. It is
	// on the node's disk: the host's /tmp may be a tmpfs.
	gcsfuseTempSubdir = "gcsfuse-tmp"
)

// gcsfuseDefaultArgs come before the volume's own options, which can override them.
var gcsfuseDefaultArgs = []string{
	// Objects written through the GCS API have no directory placeholder objects.
	"--implicit-dirs",
	"-o", "allow_other",
	// nobody/nogroup, the owner GeeseFS mounts show.
	"--uid", "65534",
	"--gid", "65534",
	// gcsfuse ignores chmod, so the modes set here are the only ones files ever have.
	"--file-mode", "0777",
	"--dir-mode", "0777",
	// Without a limit, renaming a directory fails in a flat-namespace bucket.
	"--rename-dir-limit", "200000",
}

// gcsfuseManagedOptions are set by the driver; a volume cannot override them.
// The value says whether the option takes an argument.
var gcsfuseManagedOptions = map[string]bool{
	"foreground": false,
	// The prefix is the volume's boundary inside the bucket.
	"only-dir": true,
}

// gcsfuseHostPathOptions name files or directories. They are dropped when gcsfuse
// runs on the host, where they would reach the node's file system. All take an argument.
var gcsfuseHostPathOptions = map[string]bool{
	"cache-dir":                    true,
	"config-file":                  true,
	"kernel-params-file":           true,
	"key-file":                     true,
	"log-file":                     true,
	"temp-dir":                     true,
	"wire-log":                     true,
	"workload-insight-output-file": true,
}

// Implements Mounter
//
// gcsfuse talks to the GCS native API with Application Default Credentials. As a
// systemd unit on a GCE node that is the node's service account, from the metadata
// server. The S3 endpoint and keys in the volume's secret are not used.
type gcsfuseMounter struct {
	meta *s3.FSMeta
}

func newGcsfuseMounter(meta *s3.FSMeta, cfg *s3.Config) (Mounter, error) {
	return &gcsfuseMounter{meta: meta}, nil
}

// gcsfuseOptionKey returns the option name of a command line argument such as
// "--log-file=/x", "-log_file" or "--foreground", and whether a value is attached.
func gcsfuseOptionKey(opt string) (key string, hasValue bool) {
	key = strings.TrimPrefix(strings.TrimPrefix(opt, "-"), "-")
	key, _, hasValue = strings.Cut(key, "=")
	return strings.ReplaceAll(key, "_", "-"), hasValue
}

// filterGcsfuseOptions splits the volume's mount options into those passed to
// gcsfuse and those allowed only when gcsfuse runs inside the plugin container.
// Options the driver sets itself are dropped. useSystemd is false when the
// options include --no-systemd.
func filterGcsfuseOptions(options []string) (args, hostPathArgs []string, useSystemd bool) {
	useSystemd = true
	for i := 0; i < len(options); i++ {
		opt := options[i]
		if opt == "--no-systemd" {
			useSystemd = false
			continue
		}
		if len(opt) == 0 || opt == "-" || opt == "--" {
			continue
		}
		if opt[0] != '-' {
			args = append(args, opt)
			continue
		}
		key, hasValue := gcsfuseOptionKey(opt)
		takesValue, managed := gcsfuseManagedOptions[key]
		_, hostPath := gcsfuseHostPathOptions[key]
		if !managed && !hostPath {
			args = append(args, opt)
			continue
		}
		removed := []string{opt}
		if (takesValue || hostPath) && !hasValue && i+1 < len(options) {
			// The value is the next argument: it goes wherever the option goes.
			i++
			removed = append(removed, options[i])
		}
		if hostPath {
			hostPathArgs = append(hostPathArgs, removed...)
		}
	}
	return args, hostPathArgs, useSystemd
}

// gcsfuseArgs builds the gcsfuse arguments that follow the binary name: the
// defaults, the volume's options, then what the driver controls. foreground
// keeps gcsfuse from starting a daemon and returning. tempDir is omitted when empty.
func gcsfuseArgs(meta *s3.FSMeta, options []string, foreground bool, tempDir, target string) []string {
	var args []string
	if foreground {
		args = append(args, "--foreground")
	}
	args = append(args, gcsfuseDefaultArgs...)
	args = append(args, options...)
	if tempDir != "" {
		args = append(args, "--temp-dir", tempDir)
	}
	// gcsfuse appends the trailing slash itself.
	if prefix := strings.Trim(meta.Prefix, "/"); prefix != "" {
		args = append(args, "--only-dir", prefix)
	}
	if meta.ReadOnly {
		args = append(args, "-o", "ro")
	}
	return append(args, meta.BucketName, target)
}

// gcsfuseTempDirName is the volume's directory name under gcsfuseTempSubdir.
func gcsfuseTempDirName(volumeID string) string {
	return systemd.PathBusEscape(volumeID)
}

func (gcsfuse *gcsfuseMounter) Mount(target, volumeID string) error {
	options, hostPathOptions, useSystemd := filterGcsfuseOptions(gcsfuse.meta.MountOptions)
	if !useSystemd {
		// Host path options are allowed when running inside the container
		return gcsfuse.mountDirect(target, append(options, hostPathOptions...))
	}
	// Try to start gcsfuse using systemd so it doesn't get killed when the container exits
	ctx := context.Background()
	err := systemdAvailable(ctx, systemdBus)
	if errors.Is(err, errNoSystemd) {
		glog.Errorf("Failed to connect to systemd dbus service: %v, starting gcsfuse directly", err)
		return gcsfuse.mountDirect(target, options)
	}
	if err != nil {
		// systemd is there but did not answer: don't start a mounter that dies with this container.
		return fmt.Errorf("Failed to connect to systemd dbus service: %v", err)
	}
	if err = copyBinary("/usr/bin/"+gcsfuseCmd, containerPluginDir+"/"+gcsfuseCmd); err != nil {
		return err
	}
	tempDirName := gcsfuseTempDirName(volumeID)
	if err = os.MkdirAll(filepath.Join(containerPluginDir, gcsfuseTempSubdir, tempDirName), 0700); err != nil {
		return err
	}
	hostTempDir := filepath.Join(hostPluginDir(), gcsfuseTempSubdir, tempDirName)
	args := append(
		[]string{filepath.Join(hostPluginDir(), gcsfuseCmd)},
		gcsfuseArgs(gcsfuse.meta, options, true, hostTempDir, target)...,
	)
	glog.Info("Starting gcsfuse using systemd: " + strings.Join(args, " "))
	unit := &systemdMount{
		label:    "gcsfuse",
		unitName: systemdUnitName(gcsfuseUnitPrefix, volumeID),
		volumeID: volumeID,
		args:     args,
		target:   target,
	}
	if err = unit.start(ctx, systemdBus); err != nil {
		// Leave the directory if a unit still holds it: unpublish removes it later.
		if res, waitErr := WaitForUnitStopped(volumeID, target, 0); waitErr == nil && res.Released {
			ReleaseVolume(volumeID)
		}
		return err
	}
	return nil
}

// mountDirect runs gcsfuse inside the plugin container. Writes are staged in the
// container's temporary directory unless the options name another.
func (gcsfuse *gcsfuseMounter) mountDirect(target string, options []string) error {
	// Not in the foreground: gcsfuse starts a daemon and returns once it has mounted.
	return fuseMount(target, gcsfuseCmd, gcsfuseArgs(gcsfuse.meta, options, false, "", target), nil)
}

// RemoveTempDir removes the directory a systemd-run mounter staged the volume's
// writes in. Call it once the mounter has stopped. It is a no-op for a volume
// that has none.
func RemoveTempDir(volumeID string) {
	dir := filepath.Join(containerPluginDir, gcsfuseTempSubdir, gcsfuseTempDirName(volumeID))
	if err := os.RemoveAll(dir); err != nil {
		glog.Warningf("Failed to remove %s: %v", dir, err)
	}
}
