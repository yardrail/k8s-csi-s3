package mounter

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	systemd "github.com/coreos/go-systemd/v22/dbus"
	dbus "github.com/godbus/dbus/v5"
	"github.com/golang/glog"
)

const (
	// containerPluginDir is where the plugin container sees the host's plugin directory.
	containerPluginDir = "/csi"
	defaultPluginDir   = "/var/lib/kubelet/plugins/ru.yandex.s3.csi"
)

// systemdUnitPrefixes lists the unit name prefix of every mounter that runs as a
// transient systemd unit on the host. NodeUnpublish and NodeUnstage are not told
// which mounter a volume used, so they look for a unit under each prefix.
var systemdUnitPrefixes = []string{geesefsUnitPrefix, gcsfuseUnitPrefix}

var copyBinaryMu sync.Mutex

// systemdUnitName returns the transient unit that runs the mounter for volumeID.
func systemdUnitName(prefix, volumeID string) string {
	return prefix + systemd.PathBusEscape(volumeID) + ".service"
}

func systemdUnitNames(volumeID string) []string {
	names := make([]string, 0, len(systemdUnitPrefixes))
	for _, prefix := range systemdUnitPrefixes {
		names = append(names, systemdUnitName(prefix, volumeID))
	}
	return names
}

// hostPluginDir is the plugin directory as the host (and so systemd) sees it.
func hostPluginDir() string {
	if dir := os.Getenv("PLUGIN_DIR"); dir != "" {
		return dir
	}
	return defaultPluginDir
}

// copyBinary installs the mounter binary where the host's systemd can execute it.
// It does nothing when the destination already has the source's size and mtime.
// Otherwise it writes a temporary file and renames it into place, so a concurrent
// mount never executes a partly written file and a running binary can be replaced.
func copyBinary(from, to string) error {
	copyBinaryMu.Lock()
	defer copyBinaryMu.Unlock()

	st, err := os.Stat(from)
	if err != nil {
		return fmt.Errorf("Failed to stat %s: %v", from, err)
	}
	st2, err := os.Stat(to)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("Failed to stat %s: %v", to, err)
	}
	if err == nil && st2.Size() == st.Size() && st2.ModTime().Equal(st.ModTime()) {
		return nil
	}
	if err := copyFileAtomic(from, to, st.ModTime()); err != nil {
		return fmt.Errorf("Error copying %s to %s: %v", from, to, err)
	}
	return nil
}

func copyFileAtomic(from, to string, modTime time.Time) error {
	src, err := os.Open(from)
	if err != nil {
		return err
	}
	defer src.Close()
	tmp, err := os.CreateTemp(filepath.Dir(to), "."+filepath.Base(to)+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // fails harmlessly once the file is renamed
	if _, err = io.Copy(tmp, src); err != nil {
		tmp.Close()
		return err
	}
	if err = tmp.Chmod(0755); err != nil {
		tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Chtimes(tmp.Name(), modTime, modTime); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), to)
}

// systemdMount describes a FUSE mounter to run as a transient systemd unit on the host.
type systemdMount struct {
	// label names the mounter in the unit description and in errors, e.g. "GeeseFS".
	label    string
	unitName string
	volumeID string
	// args is the full command line. Its last element must be the mount target.
	args   []string
	env    []string
	target string
}

// mountWait waits for the mounter's FUSE mount to appear; replaced in tests.
var mountWait = waitForMount

// systemdRuntimeUnitDir is where the drop-ins of the mounter units are written.
var systemdRuntimeUnitDir = "/run/systemd/system"

func unitDropInDir(unitName string) string {
	return filepath.Join(systemdRuntimeUnitDir, unitName+".d")
}

// ReleaseVolume removes the per-volume state left on the host once no mounter
// unit for volumeID is active: the units' drop-in directories and the gcsfuse
// temp directory.
func ReleaseVolume(volumeID string) {
	for _, unitName := range systemdUnitNames(volumeID) {
		dir := unitDropInDir(unitName)
		if err := os.RemoveAll(dir); err != nil {
			glog.Warningf("Failed to remove %s: %v", dir, err)
		}
	}
	RemoveTempDir(volumeID)
}

// stopPropsDropIn is the unit drop-in applied when the unit stops. The umount is
// forced and lazy to clean up a possibly dead mountpoint. Its exit status is
// ignored ("-"): it fails when the mounter has already unmounted the target, and
// that must not mark a cleanly stopped unit as failed.
func stopPropsDropIn(target string) string {
	return "[Service]\nExecStopPost=-/bin/umount -f -l " + target + "\nTimeoutStopSec=20\n"
}

// systemdAvailable connects the shared systemd connection. It returns
// errNoSystemd when there is no systemd to connect to.
func systemdAvailable(ctx context.Context, bus *unitBus) error {
	_, _, err := bus.connect(ctx)
	return err
}

// start runs the mounter under systemd, so that it survives a restart of the
// plugin container, and waits for the mount to appear.
func (m *systemdMount) start(ctx context.Context, bus *unitBus) error {
	release := bus.hold()
	defer release()

	newProps := []systemd.Property{
		{
			Name:  "Description",
			Value: dbus.MakeVariant(m.label + " mount for Kubernetes volume " + m.volumeID),
		},
		systemd.PropExecStart(m.args, false),
		{
			Name:  "CollectMode",
			Value: dbus.MakeVariant("inactive-or-failed"),
		},
	}
	if len(m.env) > 0 {
		newProps = append(newProps, systemd.Property{
			Name:  "Environment",
			Value: dbus.MakeVariant(m.env),
		})
	}
	reuse, err := m.prepareUnit(ctx, bus)
	if err != nil {
		return err
	}
	if reuse {
		// Already mounted at right location, wait for mount
		return mountWait(m.target, 30*time.Second)
	}
	unitPath := unitDropInDir(m.unitName)
	err = os.MkdirAll(unitPath, 0755)
	if err != nil {
		return fmt.Errorf("Error creating directory %s: %v", unitPath, err)
	}
	err = os.WriteFile(unitPath+"/50-StopProps.conf", []byte(stopPropsDropIn(m.target)), 0600)
	if err != nil {
		return fmt.Errorf("Error writing %v/50-StopProps.conf: %v", unitPath, err)
	}
	err = bus.startTransientUnit(ctx, m.unitName, newProps)
	if err != nil {
		return fmt.Errorf("Error starting systemd unit %s on host: %v", m.unitName, err)
	}
	return mountWait(m.target, 30*time.Second)
}

// prepareUnit looks for a loaded unit of the same name. It reports reuse when
// the unit is active at m.target, fails when it is active elsewhere, and stops
// and resets any other leftover so that the name can be started again. A unit
// that is not loaded costs one call and is never loaded for the lookup.
func (m *systemdMount) prepareUnit(ctx context.Context, bus *unitBus) (reuse bool, err error) {
	for attempt := 0; ; attempt++ {
		q, err := bus.listUnits(ctx, nil, []string{m.unitName})
		if err != nil {
			// As before for an unreadable unit: try to start it.
			glog.Warningf("Unable to look up unit %s, starting it: %v", m.unitName, err)
			return false, nil
		}
		u, loaded := q.units[m.unitName]
		if !loaded || u.LoadState == "not-found" {
			return false, nil
		}
		if s := u.ActiveState; s != "active" && s != "activating" && s != "reloading" {
			// Stop and garbage collect the unit if automatic collection didn't work for some reason
			bus.stopUnit(ctx, m.unitName)
			bus.resetFailedUnit(ctx, m.unitName)
			return false, nil
		}
		// Unit is already active
		curPath, err := bus.execStartTarget(ctx, nil, m.unitName)
		if err != nil {
			glog.Warningf("Unable to read ExecStart of %s: %v", m.unitName, err)
		}
		if curPath == m.target {
			return true, nil
		}
		if curPath == "" && attempt == 0 {
			continue // the unit may have stopped since it was listed: look again
		}
		// FIXME This may mean that the same bucket&path are used for multiple PVs. Support it somehow
		return false, fmt.Errorf(
			"%v for volume %v is already mounted on host, but"+
				" in a different directory. We want %v, but it's in %v",
			m.label, m.volumeID, m.target, curPath,
		)
	}
}

// execStartTarget returns the last argument of a unit's ExecStart property: the
// mount target, for the mounter units started by systemdMount.start.
func execStartTarget(execStart interface{}) string {
	prevExec, ok := execStart.([][]interface{})
	if !ok || len(prevExec) == 0 || len(prevExec[0]) < 2 {
		return ""
	}
	execArgs, ok := prevExec[0][1].([]string)
	if !ok || len(execArgs) < 2 {
		return ""
	}
	return execArgs[len(execArgs)-1]
}
