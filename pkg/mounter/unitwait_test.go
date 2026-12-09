package mounter

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// fakeUnits is a unitConn whose units report a sequence of ActiveStates, one per
// GetUnitProperties call, then stay on the last one. Missing units return an error.
type fakeUnits struct {
	states     map[string][]string
	targets    map[string]string
	typeErr    error
	stateCalls map[string]int
}

func (f *fakeUnits) GetUnitProperties(unit string) (map[string]interface{}, error) {
	seq, ok := f.states[unit]
	if !ok {
		return nil, errors.New("no such unit")
	}
	if f.stateCalls == nil {
		f.stateCalls = map[string]int{}
	}
	i := f.stateCalls[unit]
	f.stateCalls[unit]++
	if i >= len(seq) {
		i = len(seq) - 1
	}
	return map[string]interface{}{"ActiveState": seq[i]}, nil
}

func (f *fakeUnits) GetUnitTypeProperties(unit, unitType string) (map[string]interface{}, error) {
	if f.typeErr != nil {
		return nil, f.typeErr
	}
	args := []string{"/plugin/gcsfuse", "--foreground", "bucket", f.targets[unit]}
	return map[string]interface{}{"ExecStart": [][]interface{}{{"/plugin/gcsfuse", args, false}}}, nil
}

func TestWaitForUnitsAtTarget(t *testing.T) {
	unitPollInterval = time.Millisecond
	const unit, target, staging = "gcsfuse-vol.service", "/pods/x/volumes/out", "/plugins/staging/vol"

	tests := []struct {
		name         string
		conn         *fakeUnits
		timeout      time.Duration
		at           string // path waited on; target when empty
		wantReleased bool
		wantOutcome  UnitWaitOutcome
		wantMounter  string
		wantErr      bool
		minCalls     int // GetUnitProperties calls on the unit: >2 means it was waited for
		maxCalls     int
	}{
		{
			name:        "inline: waits for the unit at the target to stop",
			wantOutcome: UnitWaitStopped, wantMounter: "gcsfuse",
			conn:         &fakeUnits{states: map[string][]string{unit: {"active", "active", "deactivating", "inactive"}}, targets: map[string]string{unit: target}},
			timeout:      time.Minute,
			wantReleased: true, minCalls: 4, maxCalls: 4,
		},
		{
			name:        "PV flow: unit serves the staging path, not waited for and not released",
			wantOutcome: UnitWaitOtherTarget, wantMounter: "gcsfuse",
			conn:         &fakeUnits{states: map[string][]string{unit: {"active"}}, targets: map[string]string{unit: staging}},
			timeout:      time.Minute,
			wantReleased: false, minCalls: 1, maxCalls: 1,
		},
		{
			name:        "unstage: waits for the unit at the staging path to stop",
			wantOutcome: UnitWaitStopped, wantMounter: "gcsfuse",
			conn:         &fakeUnits{states: map[string][]string{unit: {"active", "deactivating", "inactive"}}, targets: map[string]string{unit: staging}},
			timeout:      time.Minute,
			at:           staging,
			wantReleased: true, minCalls: 3, maxCalls: 3,
		},
		{
			name:        "unstage: unit at the staging path never stops: timeout error",
			wantOutcome: UnitWaitTimeout, wantMounter: "gcsfuse",
			conn:    &fakeUnits{states: map[string][]string{unit: {"active"}}, targets: map[string]string{unit: staging}},
			timeout: 0,
			at:      staging,
			wantErr: true, minCalls: 2, maxCalls: 2,
		},
		{
			name:        "no unit: released",
			wantOutcome: UnitWaitGone, wantMounter: "",
			conn:         &fakeUnits{states: map[string][]string{}},
			timeout:      time.Minute,
			wantReleased: true,
		},
		{
			name:        "already stopped: released",
			wantOutcome: UnitWaitGone, wantMounter: "",
			conn:         &fakeUnits{states: map[string][]string{unit: {"failed"}}, targets: map[string]string{unit: target}},
			timeout:      time.Minute,
			wantReleased: true, minCalls: 1, maxCalls: 1,
		},
		{
			name:        "unreadable ExecStart: waits, as before",
			wantOutcome: UnitWaitStopped, wantMounter: "gcsfuse",
			conn:         &fakeUnits{states: map[string][]string{unit: {"active", "inactive"}}, typeErr: errors.New("dbus")},
			timeout:      time.Minute,
			wantReleased: true, minCalls: 2, maxCalls: 2,
		},
		{
			name:        "unit at the target never stops: timeout error",
			wantOutcome: UnitWaitTimeout, wantMounter: "gcsfuse",
			conn:    &fakeUnits{states: map[string][]string{unit: {"active"}}, targets: map[string]string{unit: target}},
			timeout: 0,
			wantErr: true, minCalls: 2, maxCalls: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			at := tt.at
			if at == "" {
				at = target
			}
			res, err := waitForUnitsAtTarget(tt.conn, []string{"geesefs-vol.service", unit}, at, time.Now().Add(tt.timeout), tt.timeout)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && res.Released != tt.wantReleased {
				t.Errorf("released = %v, want %v", res.Released, tt.wantReleased)
			}
			if res.Outcome != tt.wantOutcome || res.Mounter != tt.wantMounter {
				t.Errorf("outcome, mounter = %q, %q, want %q, %q", res.Outcome, res.Mounter, tt.wantOutcome, tt.wantMounter)
			}
			if calls := tt.conn.stateCalls[unit]; calls < tt.minCalls || (tt.maxCalls > 0 && calls > tt.maxCalls) {
				t.Errorf("GetUnitProperties(%s) called %d times, want %d..%d", unit, calls, tt.minCalls, tt.maxCalls)
			}
		})
	}
}

func TestExecStartTarget(t *testing.T) {
	ok := [][]interface{}{{"/bin/x", []string{"/bin/x", "-f", "bucket:prefix", "/mnt/target"}, false}}
	if got := execStartTarget(ok); got != "/mnt/target" {
		t.Errorf("execStartTarget = %q, want /mnt/target", got)
	}
	for _, bad := range []interface{}{nil, "x", [][]interface{}{}, [][]interface{}{{"/bin/x"}}, [][]interface{}{{"/bin/x", []string{"/bin/x"}, false}}} {
		if got := execStartTarget(bad); got != "" {
			t.Errorf("execStartTarget(%v) = %q, want empty", bad, got)
		}
	}
}

func TestReleaseVolumeRemovesDropIns(t *testing.T) {
	old := systemdRuntimeUnitDir
	systemdRuntimeUnitDir = t.TempDir()
	defer func() { systemdRuntimeUnitDir = old }()

	const volumeID = "yardrail-workflows/run-1"
	other := unitDropInDir(systemdUnitName("geesefs", "yardrail-workflows/run-2"))
	dirs := []string{other}
	for _, unitName := range systemdUnitNames(volumeID) {
		dirs = append(dirs, unitDropInDir(unitName))
	}
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "50-StopProps.conf"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	ReleaseVolume(volumeID)

	for _, dir := range dirs[1:] {
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Errorf("%s still exists (err %v)", dir, err)
		}
	}
	if _, err := os.Stat(other); err != nil {
		t.Errorf("another volume's drop-in %s was removed: %v", other, err)
	}
}

func TestUnitMounterType(t *testing.T) {
	for unit, want := range map[string]string{
		systemdUnitName(geesefsUnitPrefix, "v"): "geesefs",
		systemdUnitName(gcsfuseUnitPrefix, "v"): "gcsfuse",
		"other.service":                         "",
	} {
		if got := unitMounterType(unit); got != want {
			t.Errorf("unitMounterType(%q) = %q, want %q", unit, got, want)
		}
	}
}
