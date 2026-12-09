package mounter

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	dbus "github.com/godbus/dbus/v5"
)

// fastWaits shrinks the wait's timers and fixes the monotonic clock at 3.5s.
func fastWaits(t *testing.T) {
	t.Helper()
	old := []time.Duration{unitRecheckMin, unitRecheckMax, unitRetryMin, unitRetryMax, unitPollInterval}
	unitRecheckMin, unitRecheckMax, unitRetryMin, unitRetryMax, unitPollInterval = 20*time.Millisecond, 40*time.Millisecond, time.Millisecond, 5*time.Millisecond, time.Millisecond
	oldMono := monotonicNow
	monotonicNow = func() (uint64, bool) { return 3_500_000, true }
	t.Cleanup(func() {
		unitRecheckMin, unitRecheckMax, unitRetryMin, unitRetryMax, unitPollInterval = old[0], old[1], old[2], old[3], old[4]
		monotonicNow = oldMono
	})
}

// noRecheck makes a missed signal hang the wait instead of being covered by a listing.
func noRecheck() { unitRecheckMin, unitRecheckMax = time.Hour, time.Hour }

// after runs f in a goroutine once the n-th call of member has been answered.
func (f *fakeSystemd) after(member string, n int, fn func()) {
	f.afterCall = func(m string, i int) {
		if m == member && i == n {
			go fn()
		}
	}
}

func wait(t *testing.T, bus *unitBus, at string, timeout time.Duration) (UnitWait, error) {
	t.Helper()
	return waitForUnitsAtTarget(context.Background(), bus, tNames, at, timeout)
}

func TestWaitSignalInactive(t *testing.T) {
	fastWaits(t)
	noRecheck()
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.after("Get", 1, func() {
		f.setState(tUnit, "deactivating", 0)
		f.setState(tUnit, "inactive", 0)
	})
	res, err := wait(t, newUnitBus(f.dial), tTarget, time.Minute)
	if err != nil || res.Outcome != UnitWaitStopped || res.DetectedBy != DetectedSignal || !res.Released || res.Mounter != "gcsfuse" {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if f.count("ListUnitsByPatterns") != 1 || f.count("Get") != 1 || res.DBusCalls != 2 || f.dialCount() != 1 {
		t.Errorf("calls = %v, dials = %d, DBusCalls = %d", f.calls, f.dialCount(), res.DBusCalls)
	}
	if res.Phases == nil {
		t.Error("no phases")
	}
}

func TestWaitRemovedOnly(t *testing.T) {
	fastWaits(t)
	noRecheck()
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.after("Get", 1, func() { f.remove(tUnit, true) })
	res, err := wait(t, newUnitBus(f.dial), tTarget, time.Minute)
	if err != nil || res.Outcome != UnitWaitStopped || res.DetectedBy != DetectedRemoved || res.Phases != nil {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if f.count("ListUnitsByPatterns") != 1 || f.count("Get") != 1 {
		t.Errorf("calls = %v", f.calls)
	}
}

func TestWaitRemovedSilently(t *testing.T) {
	fastWaits(t)
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.after("Get", 1, func() { f.remove(tUnit, false) })
	res, err := wait(t, newUnitBus(f.dial), tTarget, time.Minute)
	if err != nil || res.Outcome != UnitWaitStopped || res.DetectedBy != DetectedPoll || !res.Released {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if f.count("ListUnitsByPatterns") < 2 || f.count("Get") != 1 {
		t.Errorf("calls = %v", f.calls)
	}
}

func TestWaitStaleSignalIgnoredThenPoll(t *testing.T) {
	fastWaits(t)
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.afterCall = func(member string, n int) {
		switch {
		case member == "ListUnitsByPatterns" && n == 1:
			// An "inactive" of an earlier unit of this name, numbered before the answer.
			f.signal(propertiesIface, "PropertiesChanged", propsSignal(unitObjectPath(tUnit), unitIface, unitState("inactive", 1), 0))
		case member == "ListUnitsByPatterns" && n == 3:
			f.remove(tUnit, false) // the signal is lost: only the 4th listing shows it
		}
	}
	res, err := wait(t, newUnitBus(f.dial), tTarget, time.Minute)
	if err != nil || res.Outcome != UnitWaitStopped || res.DetectedBy != DetectedPoll {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if n := f.count("ListUnitsByPatterns"); n != 4 {
		t.Errorf("listed %d times, want 4", n)
	}
	if n := f.count("Get"); n != 1 {
		t.Errorf("ExecStart read %d times, want 1", n)
	}
}

func TestWaitPhases(t *testing.T) {
	fastWaits(t)
	noRecheck()
	var mu sync.Mutex
	now := uint64(1_500_000) // the wait starts at 1.5s, then the clock reads 3.5s
	monotonicNow = func() (uint64, bool) {
		mu.Lock()
		defer mu.Unlock()
		v := now
		now = 3_500_000
		return v, true
	}
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.after("Get", 1, func() { f.setState(tUnit, "inactive", 0) }) // exit 2.0s, inactive 3.0s
	res, err := wait(t, newUnitBus(f.dial), tTarget, time.Minute)
	if err != nil || res.DetectedBy != DetectedSignal {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	want := UnitStopPhases{MounterExit: 500 * time.Millisecond, StopPost: time.Second, Detect: 500 * time.Millisecond}
	if res.Phases == nil || *res.Phases != want {
		t.Errorf("phases = %+v, want %+v", res.Phases, want)
	}
}

func TestWaitStopPhasesNeedBothTimestamps(t *testing.T) {
	fastWaits(t)
	for _, s := range []unitStop{{inactiveEnter: 3_000_000}, {execMainExit: 2_000_000}} {
		if p := stopPhases(1_000_000, s); p != nil {
			t.Errorf("stopPhases(%+v) = %+v, want nil", s, p)
		}
	}
	// A timestamp before the start of the wait counts as 0, not negative.
	p := stopPhases(2_500_000, unitStop{execMainExit: 2_000_000, inactiveEnter: 3_000_000})
	if p == nil || p.MounterExit != 0 || p.StopPost != time.Second || p.Detect != 500*time.Millisecond {
		t.Errorf("phases = %+v", p)
	}
	monotonicNow = func() (uint64, bool) { return 0, false }
	if p := stopPhases(0, unitStop{execMainExit: 2_000_000, inactiveEnter: 3_000_000}); p != nil {
		t.Errorf("no clock: phases = %+v, want nil", p)
	}
}

func TestWaitDeactivatingOnlyTimesOut(t *testing.T) {
	fastWaits(t)
	noRecheck()
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.after("Get", 1, func() { f.setState(tUnit, "deactivating", 0) })
	res, err := wait(t, newUnitBus(f.dial), tTarget, 30*time.Millisecond)
	if err == nil || res.Outcome != UnitWaitTimeout || res.DetectedBy != "" || res.Released || res.Mounter != "gcsfuse" {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if f.count("ListUnitsByPatterns") < 1 || f.count("Get") != 1 {
		t.Errorf("calls = %v", f.calls)
	}
}

func TestWaitUnstage(t *testing.T) {
	fastWaits(t)
	noRecheck()
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tStaging}
	f.after("Get", 1, func() { f.setState(tUnit, "inactive", 0) })
	res, err := wait(t, newUnitBus(f.dial), tStaging, time.Minute)
	if err != nil || res.Outcome != UnitWaitStopped || res.DetectedBy != DetectedSignal || !res.Released {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if f.count("ListUnitsByPatterns") != 1 || f.count("Get") != 1 {
		t.Errorf("calls = %v", f.calls)
	}
}

func TestWaitExecStartUnreadable(t *testing.T) {
	fastWaits(t)
	noRecheck()
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tStaging}
	f.callErr["Get"] = errors.New("dbus: no reply")
	f.after("Get", 1, func() { f.setState(tUnit, "inactive", 0) })
	res, err := wait(t, newUnitBus(f.dial), tTarget, time.Minute)
	if err != nil || res.Outcome != UnitWaitStopped || res.DetectedBy != DetectedSignal || res.Mounter != "gcsfuse" {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if f.count("ListUnitsByPatterns") != 1 || f.count("Get") != 1 {
		t.Errorf("calls = %v", f.calls)
	}
}

func TestWaitConnectionLost(t *testing.T) {
	fastWaits(t)
	noRecheck()
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.after("Get", 1, func() {
		f.remove(tUnit, false)
		f.drop()
	})
	bus := newUnitBus(f.dial)
	rec := &recObserver{}
	bus.observer = rec
	res, err := wait(t, bus, tTarget, time.Minute)
	if err != nil || res.Outcome != UnitWaitStopped || res.DetectedBy != DetectedPoll {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if _, reconnects := rec.snapshot(); f.dialCount() != 2 || reconnects != 1 {
		t.Errorf("dials = %d, reconnects = %d, want 2, 1", f.dialCount(), reconnects)
	}
	if f.count("ListUnitsByPatterns") != 2 || f.count("Get") != 1 {
		t.Errorf("calls = %v", f.calls)
	}
}

func TestWaitIgnoresOtherUnits(t *testing.T) {
	fastWaits(t)
	noRecheck()
	const otherUnit = "gcsfuse-other.service"
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.units[otherUnit] = &fakeUnit{state: "active", target: tTarget}
	f.after("Get", 1, func() {
		f.setState(otherUnit, "inactive", 0)
		f.remove(otherUnit, true)
	})
	res, err := wait(t, newUnitBus(f.dial), tTarget, 50*time.Millisecond)
	if err == nil || res.Outcome != UnitWaitTimeout {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
}

func TestWaitConcurrent(t *testing.T) {
	fastWaits(t)
	f := newFakeSystemd()
	bus := newUnitBus(f.dial)
	const n = 100
	names := make([][]string, n)
	for i := range names {
		names[i] = systemdUnitNames("vol-" + string(rune('a'+i%26)) + string(rune('a'+i/26)))
		f.units[names[i][1]] = &fakeUnit{state: "active", target: tTarget}
	}
	var wg sync.WaitGroup
	errs := make(chan string, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := waitForUnitsAtTarget(context.Background(), bus, names[i], tTarget, time.Minute)
			if err != nil || res.Outcome != UnitWaitStopped {
				errs <- names[i][1]
			}
		}(i)
	}
	go func() {
		for f.count("Get") < n {
			time.Sleep(time.Millisecond)
		}
		for i := range names {
			if i%2 == 0 {
				f.setState(names[i][1], "inactive", 0)
			}
			f.remove(names[i][1], true)
		}
	}()
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Errorf("waiter of %s failed", e)
	}
	if f.dialCount() != 1 {
		t.Errorf("dials = %d, want 1", f.dialCount())
	}
}

func TestWaitTable(t *testing.T) {
	tests := []struct {
		name        string
		unit        *fakeUnit
		at          string
		timeout     time.Duration
		dialErr     error
		wantOutcome UnitWaitOutcome
		wantMounter string
		wantBy      string
		wantRel     bool
		wantErr     string // "": no error
		wantList    int
		wantGet     int
	}{
		{name: "no unit", wantOutcome: UnitWaitGone, wantBy: DetectedInitial, wantRel: true, wantList: 1},
		{name: "failed unit", unit: &fakeUnit{state: "failed", target: tTarget}, wantOutcome: UnitWaitGone, wantBy: DetectedInitial, wantRel: true, wantList: 1},
		{name: "inactive unit", unit: &fakeUnit{state: "inactive", target: tTarget}, wantOutcome: UnitWaitGone, wantBy: DetectedInitial, wantRel: true, wantList: 1},
		{name: "other target", unit: &fakeUnit{state: "active", target: tStaging}, wantOutcome: UnitWaitOtherTarget, wantMounter: "gcsfuse", wantList: 1, wantGet: 1},
		{
			name: "deadline 0", unit: &fakeUnit{state: "active", target: tTarget}, wantOutcome: UnitWaitTimeout, wantMounter: "gcsfuse",
			wantErr: `timeout after 0s waiting for gcsfuse-vol.service to stop (state "active")`, wantList: 1, wantGet: 1,
		},
		{name: "no systemd", dialErr: errNoSystemd, wantOutcome: UnitWaitNoSystemd, wantRel: true},
		{
			name: "dial fails otherwise", dialErr: errors.New("connection reset"), timeout: 20 * time.Millisecond, wantOutcome: UnitWaitTimeout,
			wantErr: "timeout after 20ms waiting for systemd to list the mounter units: connection reset",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fastWaits(t)
			f := newFakeSystemd()
			f.dialErr = tt.dialErr
			if tt.unit != nil {
				f.units[tUnit] = tt.unit
			}
			at := tt.at
			if at == "" {
				at = tTarget
			}
			res, err := wait(t, newUnitBus(f.dial), at, tt.timeout)
			if tt.wantErr == "" && err != nil || tt.wantErr != "" && (err == nil || err.Error() != tt.wantErr) {
				t.Fatalf("err = %v, want %q", err, tt.wantErr)
			}
			if res.Outcome != tt.wantOutcome || res.Mounter != tt.wantMounter || res.DetectedBy != tt.wantBy || res.Released != tt.wantRel {
				t.Fatalf("res = %+v", res)
			}
			if f.count("ListUnitsByPatterns") != tt.wantList || f.count("Get") != tt.wantGet || res.DBusCalls != tt.wantList+tt.wantGet {
				t.Errorf("calls = %v, DBusCalls = %d", f.calls, res.DBusCalls)
			}
		})
	}
}

func TestWaitRetriesFailedList(t *testing.T) {
	fastWaits(t)
	noRecheck()
	unitRetryMin, unitPollInterval = 30*time.Millisecond, time.Hour
	f := newFakeSystemd()
	f.callErr["ListUnitsByPatterns"] = errors.New("dbus: timeout")
	f.afterCall = func(member string, n int) {
		if member == "ListUnitsByPatterns" && n == 1 {
			f.mu.Lock()
			delete(f.callErr, member)
			f.mu.Unlock()
		}
	}
	start := time.Now()
	res, err := wait(t, newUnitBus(f.dial), tTarget, time.Minute)
	elapsed := time.Since(start)
	if err != nil || res.Outcome != UnitWaitGone || res.DetectedBy != DetectedInitial || !res.Released {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if f.count("ListUnitsByPatterns") != 2 || elapsed < unitRetryMin || elapsed > time.Second {
		t.Errorf("listed %d times in %v, want 2 after %v", f.count("ListUnitsByPatterns"), elapsed, unitRetryMin)
	}
}

func TestWaitFailedListIsNotGone(t *testing.T) {
	fastWaits(t)
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.after("Get", 1, func() {
		f.mu.Lock()
		f.callErr["ListUnitsByPatterns"] = errors.New("dbus: timeout")
		f.mu.Unlock()
		f.remove(tUnit, false)
	})
	res, err := wait(t, newUnitBus(f.dial), tTarget, 50*time.Millisecond)
	if err == nil || res.Outcome != UnitWaitTimeout || res.Released {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
}

func TestWaitSignalsOff(t *testing.T) {
	fastWaits(t)
	SetUnitWaitSignals(false)
	t.Cleanup(func() { SetUnitWaitSignals(true) })
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	bus := newUnitBus(f.dial)
	var watches int
	f.afterCall = func(member string, n int) {
		if member == "Get" {
			bus.mu.Lock()
			watches = len(bus.watches)
			bus.mu.Unlock()
			f.remove(tUnit, true)
		}
	}
	res, err := wait(t, bus, tTarget, time.Minute)
	if err != nil || res.Outcome != UnitWaitStopped || res.DetectedBy != DetectedPoll {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if watches != 0 || f.count("ListUnitsByPatterns") < 2 || f.count("Get") != 1 {
		t.Errorf("watches = %d, calls = %v", watches, f.calls)
	}
}

func TestWaitTwoMounters(t *testing.T) {
	fastWaits(t)
	noRecheck()
	f := newFakeSystemd()
	f.units["geesefs-vol.service"] = &fakeUnit{state: "active", target: tStaging}
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.after("Get", 2, func() { f.setState(tUnit, "inactive", 0) })
	res, err := wait(t, newUnitBus(f.dial), tTarget, time.Minute)
	if err != nil || res.Outcome != UnitWaitStopped || res.DetectedBy != DetectedSignal || res.Released {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if f.count("ListUnitsByPatterns") != 1 || f.count("Get") != 2 {
		t.Errorf("calls = %v", f.calls)
	}
}

func TestWaitSystemdGoneAfterSeen(t *testing.T) {
	fastWaits(t)
	f := newFakeSystemd()
	bus := newUnitBus(f.dial)
	if _, err := bus.listUnits(context.Background(), nil, tNames); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.dialErr = errNoSystemd // its sockets are gone while it restarts
	f.mu.Unlock()
	f.drop()
	for {
		bus.mu.Lock()
		gone := bus.conn == nil
		bus.mu.Unlock()
		if gone {
			break
		}
		time.Sleep(time.Millisecond)
	}
	res, err := wait(t, bus, tTarget, 20*time.Millisecond)
	if err == nil || res.Outcome != UnitWaitTimeout || res.Released || errors.Is(err, errNoSystemd) {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
}

func TestWaitWithoutPatterns(t *testing.T) {
	fastWaits(t)
	noRecheck()
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.callErr["ListUnitsByPatterns"] = dbus.Error{Name: "org.freedesktop.DBus.Error.UnknownMethod"}
	f.after("Get", 1, func() { f.setState(tUnit, "inactive", 0) })
	bus := newUnitBus(f.dial)
	res, err := wait(t, bus, tTarget, time.Minute)
	if err != nil || res.Outcome != UnitWaitStopped || res.DetectedBy != DetectedSignal {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if f.count("ListUnitsByPatterns") != 1 || f.count("ListUnits") != 1 || f.count("Get") != 1 || !bus.noPatterns {
		t.Errorf("calls = %v, noPatterns = %v", f.calls, bus.noPatterns)
	}
	if res, _ := wait(t, bus, tTarget, time.Minute); res.Outcome != UnitWaitGone || f.count("ListUnitsByPatterns") != 1 {
		t.Errorf("second wait: res = %+v, calls = %v", res, f.calls)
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
