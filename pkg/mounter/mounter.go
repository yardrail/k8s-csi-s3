package mounter

import (
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	systemd "github.com/coreos/go-systemd/v22/dbus"
	"github.com/golang/glog"
	"github.com/mitchellh/go-ps"
	mount "k8s.io/mount-utils"

	"github.com/yandex-cloud/k8s-csi-s3/pkg/s3"
)

// Mounter interface which can be implemented
// by the different mounter types
type Mounter interface {
	Mount(target, volumeID string) error
}

const (
	s3fsMounterType    = "s3fs"
	geesefsMounterType = "geesefs"
	rcloneMounterType  = "rclone"
	gcsfuseMounterType = "gcsfuse"
	TypeKey            = "mounter"
	BucketKey          = "bucket"
	OptionsKey         = "options"
)

// New returns a new mounter depending on the mounterType parameter
func New(meta *s3.FSMeta, cfg *s3.Config) (Mounter, error) {
	switch Type(meta, cfg) {
	case geesefsMounterType:
		return newGeeseFSMounter(meta, cfg)

	case s3fsMounterType:
		return newS3fsMounter(meta, cfg)

	case rcloneMounterType:
		return newRcloneMounter(meta, cfg)

	case gcsfuseMounterType:
		return newGcsfuseMounter(meta, cfg)

	default:
		// default to GeeseFS
		return newGeeseFSMounter(meta, cfg)
	}
}

// Type returns the mounter type New picks for a volume: meta's mounter, else
// cfg's, else geesefs. Unknown names are reported as geesefs, as New uses it.
func Type(meta *s3.FSMeta, cfg *s3.Config) string {
	mounter := meta.Mounter
	// Fall back to mounterType in cfg
	if len(mounter) == 0 && cfg != nil {
		mounter = cfg.Mounter
	}
	switch mounter {
	case s3fsMounterType, rcloneMounterType, gcsfuseMounterType:
		return mounter
	default:
		return geesefsMounterType
	}
}

// UsesS3Credentials reports whether the named mounter authenticates with the S3
// endpoint and keys from the volume's secret. gcsfuse does not: it uses the
// node's Google credentials, so its volumes need no secret.
func UsesS3Credentials(mounterType string) bool {
	return mounterType != gcsfuseMounterType
}

func fuseMount(path string, command string, args []string, envs []string) error {
	cmd := exec.Command(command, args...)
	cmd.Stderr = os.Stderr
	// cmd.Environ() returns envs inherited from the current process
	cmd.Env = append(cmd.Environ(), envs...)
	glog.V(3).Infof("Mounting fuse with command: %s and args: %s", command, args)

	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("Error fuseMount command: %s\nargs: %s\noutput: %s", command, args, out)
	}

	return waitForMount(path, 10*time.Second)
}

func Unmount(path string) error {
	if err := mount.New("").Unmount(path); err != nil {
		return err
	}
	return nil
}

// unitConn is the part of the systemd D-Bus connection used to inspect mounter units.
type unitConn interface {
	GetUnitProperties(unit string) (map[string]interface{}, error)
	GetUnitTypeProperties(unit, unitType string) (map[string]interface{}, error)
}

// unitPollInterval is how often a unit's state is polled while waiting for it to stop.
var unitPollInterval = 500 * time.Millisecond

// UnitWaitOutcome classifies what WaitForUnitStopped found and did.
type UnitWaitOutcome string

const (
	// UnitWaitNoSystemd: no systemd connection, so no mounter unit to wait for.
	UnitWaitNoSystemd UnitWaitOutcome = "no_systemd"
	// UnitWaitGone: no unit for the volume was active, e.g. the mounter had
	// already exited (and been collected) before the wait began.
	UnitWaitGone UnitWaitOutcome = "gone"
	// UnitWaitStopped: a unit at the target was active and was waited for until it stopped.
	UnitWaitStopped UnitWaitOutcome = "stopped"
	// UnitWaitOtherTarget: the volume's unit serves another path (the PV
	// staging path) and was left running for NodeUnstageVolume.
	UnitWaitOtherTarget UnitWaitOutcome = "other_target"
	// UnitWaitTimeout: a unit at the target was still active at the deadline.
	UnitWaitTimeout UnitWaitOutcome = "timeout"
)

// UnitWait reports the result of WaitForUnitStopped.
type UnitWait struct {
	Outcome UnitWaitOutcome
	// Mounter is the type of the mounter whose unit was found active
	// ("geesefs", "gcsfuse"), or "" when none was.
	Mounter string
	// Released reports that, afterwards, no unit for the volume is active
	// anywhere, so per-volume state can be removed with ReleaseVolume.
	Released bool
}

// WaitForUnitStopped waits until no mounter systemd unit for volumeID that is
// mounted at target is active. A mounter finishes writing dirty data after its
// FUSE mount is unmounted and then exits, so an inactive unit means the flush is
// over. That is the inline-volume case, where the unit mounts the target directly.
//
// In the PV flow the unit is mounted at the staging path and target is only a
// bind mount of it: the unit keeps serving the staging path until
// NodeUnstageVolume stops it, so it is not waited for here.
//
// NodeUnstageVolume passes the staging path as target, so there it waits for
// the PV's unit after unmounting the staging path.
//
// On a timeout the error is non-nil and the result's Outcome is UnitWaitTimeout.
func WaitForUnitStopped(volumeID, target string, timeout time.Duration) (UnitWait, error) {
	conn, err := systemd.New()
	if err != nil {
		return UnitWait{Outcome: UnitWaitNoSystemd, Released: true}, nil
	}
	defer conn.Close()
	return waitForUnitsAtTarget(conn, systemdUnitNames(volumeID), target, time.Now().Add(timeout), timeout)
}

func waitForUnitsAtTarget(conn unitConn, unitNames []string, target string, deadline time.Time, timeout time.Duration) (UnitWait, error) {
	res := UnitWait{Outcome: UnitWaitGone, Released: true}
	for _, unitName := range unitNames {
		props, err := conn.GetUnitProperties(unitName)
		if err != nil || !unitActive(props) {
			continue // unit gone (CollectMode=inactive-or-failed) or already stopped
		}
		res.Mounter = unitMounterType(unitName)
		if unitTarget := activeUnitTarget(conn, unitName); unitTarget != "" && unitTarget != target {
			glog.Infof("Unit %s serves %s, not %s: left for NodeUnstageVolume", unitName, unitTarget, target)
			res.Released = false
			if res.Outcome == UnitWaitGone {
				res.Outcome = UnitWaitOtherTarget
			}
			continue
		}
		if err := waitForUnitStopped(conn, unitName, deadline, timeout); err != nil {
			return UnitWait{Outcome: UnitWaitTimeout, Mounter: res.Mounter}, err
		}
		res.Outcome = UnitWaitStopped
	}
	return res, nil
}

// unitMounterType returns the mounter type a unit name belongs to, or "".
func unitMounterType(unitName string) string {
	switch {
	case strings.HasPrefix(unitName, geesefsUnitPrefix):
		return geesefsMounterType
	case strings.HasPrefix(unitName, gcsfuseUnitPrefix):
		return gcsfuseMounterType
	}
	return ""
}

// activeUnitTarget returns the mount target of a unit's ExecStart (its last
// argument), or "" when it can't be read; the caller then waits, as before.
func activeUnitTarget(conn unitConn, unitName string) string {
	props, err := conn.GetUnitTypeProperties(unitName, "Service")
	if err != nil {
		glog.Warningf("Unable to read ExecStart of %s, waiting for it: %v", unitName, err)
		return ""
	}
	return execStartTarget(props["ExecStart"])
}

func unitActive(props map[string]interface{}) bool {
	state, _ := props["ActiveState"].(string)
	return state != "" && state != "inactive" && state != "failed"
}

func waitForUnitStopped(conn unitConn, unitName string, deadline time.Time, timeout time.Duration) error {
	for {
		props, err := conn.GetUnitProperties(unitName)
		if err != nil {
			return nil // unit gone (CollectMode=inactive-or-failed)
		}
		if !unitActive(props) {
			glog.Infof("Unit %s stopped (state %q)", unitName, props["ActiveState"])
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timeout after %v waiting for %s to stop (state %q)", timeout, unitName, props["ActiveState"])
		}
		time.Sleep(unitPollInterval)
	}
}

func FuseUnmount(path string) error {
	if err := mount.New("").Unmount(path); err != nil {
		return err
	}
	// as fuse quits immediately, we will try to wait until the process is done
	process, err := FindFuseMountProcess(path)
	if err != nil {
		glog.Errorf("Error getting PID of fuse mount: %s", err)
		return nil
	}
	if process == nil {
		glog.Warningf("Unable to find PID of fuse mount %s, it must have finished already", path)
		return nil
	}
	glog.Infof("Found fuse pid %v of mount %s, checking if it still runs", process.Pid, path)
	return waitForProcess(process, 20)
}

func waitForMount(path string, timeout time.Duration) error {
	var elapsed time.Duration
	var interval = 10 * time.Millisecond
	for {
		notMount, err := mount.New("").IsLikelyNotMountPoint(path)
		if err != nil {
			return err
		}
		if !notMount {
			return nil
		}
		time.Sleep(interval)
		elapsed = elapsed + interval
		if elapsed >= timeout {
			return errors.New("Timeout waiting for mount")
		}
	}
}

func FindFuseMountProcess(path string) (*os.Process, error) {
	processes, err := ps.Processes()
	if err != nil {
		return nil, err
	}
	for _, p := range processes {
		cmdLine, err := getCmdLine(p.Pid())
		if err != nil {
			glog.Errorf("Unable to get cmdline of PID %v: %s", p.Pid(), err)
			continue
		}
		if strings.Contains(cmdLine, path) {
			glog.Infof("Found matching pid %v on path %s", p.Pid(), path)
			return os.FindProcess(p.Pid())
		}
	}
	return nil, nil
}

func waitForProcess(p *os.Process, limit int) error {
	for backoff := 0; backoff < limit; backoff++ {
		cmdLine, err := getCmdLine(p.Pid)
		if err != nil {
			glog.Warningf("Error checking cmdline of PID %v, assuming it is dead: %s", p.Pid, err)
			p.Wait()
			return nil
		}
		if cmdLine == "" {
			glog.Warning("Fuse process seems dead, returning")
			p.Wait()
			return nil
		}
		if err := p.Signal(syscall.Signal(0)); err != nil {
			glog.Warningf("Fuse process does not seem active or we are unprivileged: %s", err)
			p.Wait()
			return nil
		}
		glog.Infof("Fuse process with PID %v still active, waiting...", p.Pid)
		time.Sleep(time.Duration(math.Pow(1.5, float64(backoff))*100) * time.Millisecond)
	}
	p.Release()
	return fmt.Errorf("Timeout waiting for PID %v to end", p.Pid)
}

func getCmdLine(pid int) (string, error) {
	cmdLineFile := fmt.Sprintf("/proc/%v/cmdline", pid)
	cmdLine, err := os.ReadFile(cmdLineFile)
	if err != nil {
		return "", err
	}
	return string(cmdLine), nil
}

func createLoopDevice(device string) error {
	if _, err := os.Stat(device); !os.IsNotExist(err) {
		return nil
	}
	args := []string{
		device,
		"b", "7", "0",
	}
	cmd := exec.Command("mknod", args...)

	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("Error configuring loop device: %s", out)
	}
	return nil
}
