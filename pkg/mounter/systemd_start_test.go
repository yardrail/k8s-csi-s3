package mounter

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	systemd "github.com/coreos/go-systemd/v22/dbus"
)

// startMount runs systemdMount.start for tUnit at tTarget against f, with
// drop-ins in a temporary directory and the mount wait stubbed out. It returns
// start's error and whether the mount was waited for.
func startMount(t *testing.T, f *fakeSystemd) (err error, waited bool) {
	t.Helper()
	oldDir, oldWait := systemdRuntimeUnitDir, mountWait
	systemdRuntimeUnitDir = t.TempDir()
	mountWait = func(target string, _ time.Duration) error {
		if target != tTarget {
			t.Errorf("waited for a mount at %s", target)
		}
		waited = true
		return nil
	}
	t.Cleanup(func() { systemdRuntimeUnitDir, mountWait = oldDir, oldWait })

	m := &systemdMount{
		label:    "GeeseFS",
		unitName: tUnit,
		volumeID: "vol",
		args:     []string{"/csi/geesefs", "-f", "bucket", tTarget},
		env:      []string{"AWS_ACCESS_KEY_ID=x"},
		target:   tTarget,
	}
	bus := newUnitBus(f.dial)
	err = m.start(context.Background(), bus)
	if bus.users != 0 {
		t.Errorf("bus users = %d after start", bus.users)
	}
	return err, waited
}

func TestStartFreshUnit(t *testing.T) {
	f := newFakeSystemd()
	err, waited := startMount(t, f)
	if err != nil || !waited {
		t.Fatalf("err = %v, waited = %v", err, waited)
	}
	if got, want := f.callLog(), []string{"ListUnitsByPatterns", "StartTransientUnit"}; !reflect.DeepEqual(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
	dropIn, err := os.ReadFile(filepath.Join(unitDropInDir(tUnit), "50-StopProps.conf"))
	if err != nil || string(dropIn) != stopPropsDropIn(tTarget) {
		t.Errorf("drop-in = %q, %v", dropIn, err)
	}
	args := f.args["StartTransientUnit"]
	if len(args) != 4 || args[0] != tUnit || args[1] != "replace" {
		t.Fatalf("StartTransientUnit args = %#v", args)
	}
	var names []string
	for _, p := range args[2].([]systemd.Property) {
		names = append(names, p.Name)
		switch p.Name {
		case "ExecStart":
			want := systemd.PropExecStart([]string{"/csi/geesefs", "-f", "bucket", tTarget}, false)
			if !reflect.DeepEqual(p.Value, want.Value) {
				t.Errorf("ExecStart = %v, want %v", p.Value, want.Value)
			}
		case "CollectMode":
			if p.Value.Value() != "inactive-or-failed" {
				t.Errorf("CollectMode = %v", p.Value.Value())
			}
		case "Environment":
			if !reflect.DeepEqual(p.Value.Value(), []string{"AWS_ACCESS_KEY_ID=x"}) {
				t.Errorf("Environment = %v", p.Value.Value())
			}
		}
	}
	if want := []string{"Description", "ExecStart", "CollectMode", "Environment"}; !reflect.DeepEqual(names, want) {
		t.Errorf("properties = %v, want %v", names, want)
	}
	if aux, ok := args[3].([]systemd.PropertyCollection); !ok || len(aux) != 0 {
		t.Errorf("aux = %#v", args[3])
	}
}

func TestStartReusesActiveUnitAtTarget(t *testing.T) {
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	err, waited := startMount(t, f)
	if err != nil || !waited {
		t.Fatalf("err = %v, waited = %v", err, waited)
	}
	if got, want := f.callLog(), []string{"ListUnitsByPatterns", "Get"}; !reflect.DeepEqual(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
	if _, err := os.Stat(unitDropInDir(tUnit)); !os.IsNotExist(err) {
		t.Errorf("drop-in written for a reused unit: %v", err)
	}
}

func TestStartActiveUnitElsewhere(t *testing.T) {
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: "/elsewhere"}
	err, waited := startMount(t, f)
	want := "GeeseFS for volume vol is already mounted on host, but in a different directory. We want " + tTarget + ", but it's in /elsewhere"
	if err == nil || err.Error() != want || waited {
		t.Fatalf("err = %v, waited = %v; want %q", err, waited, want)
	}
	if got, want := f.callLog(), []string{"ListUnitsByPatterns", "Get"}; !reflect.DeepEqual(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
}

func TestStartClearsLeftover(t *testing.T) {
	for _, state := range []string{"failed", "inactive", "deactivating"} {
		t.Run(state, func(t *testing.T) {
			f := newFakeSystemd()
			f.units[tUnit] = &fakeUnit{state: state, target: tTarget}
			if err, waited := startMount(t, f); err != nil || !waited {
				t.Fatalf("err = %v, waited = %v", err, waited)
			}
			want := []string{"ListUnitsByPatterns", "StopUnit", "ResetFailedUnit", "StartTransientUnit"}
			if got := f.callLog(); !reflect.DeepEqual(got, want) {
				t.Errorf("calls = %v, want %v", got, want)
			}
			if args := f.args["StopUnit"]; len(args) != 2 || args[0] != tUnit || args[1] != "replace" {
				t.Errorf("StopUnit args = %#v", args)
			}
		})
	}
}

func TestStartLeftoverErrorsIgnored(t *testing.T) {
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "failed"}
	f.callErr["StopUnit"] = errors.New("not loaded")
	f.callErr["ResetFailedUnit"] = errors.New("not loaded")
	if err, waited := startMount(t, f); err != nil || !waited {
		t.Fatalf("err = %v, waited = %v", err, waited)
	}
}

func TestStartNotFoundStub(t *testing.T) {
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "inactive", loadState: "not-found"}
	if err, waited := startMount(t, f); err != nil || !waited {
		t.Fatalf("err = %v, waited = %v", err, waited)
	}
	if got, want := f.callLog(), []string{"ListUnitsByPatterns", "StartTransientUnit"}; !reflect.DeepEqual(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
}

func TestStartListError(t *testing.T) {
	f := newFakeSystemd()
	f.callErr["ListUnitsByPatterns"] = errors.New("dbus: timeout")
	if err, waited := startMount(t, f); err != nil || !waited {
		t.Fatalf("err = %v, waited = %v", err, waited)
	}
	if got, want := f.callLog(), []string{"ListUnitsByPatterns", "StartTransientUnit"}; !reflect.DeepEqual(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
}

func TestStartUnitStoppedSinceListed(t *testing.T) {
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active"} // ExecStart can't be read: it is going away
	f.afterCall = func(member string, n int) {
		if member == "Get" {
			f.remove(tUnit, false)
		}
	}
	if err, waited := startMount(t, f); err != nil || !waited {
		t.Fatalf("err = %v, waited = %v", err, waited)
	}
	want := []string{"ListUnitsByPatterns", "Get", "ListUnitsByPatterns", "StartTransientUnit"}
	if got := f.callLog(); !reflect.DeepEqual(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
}

func TestStartActiveUnitUnreadableTwice(t *testing.T) {
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active"}
	err, waited := startMount(t, f)
	if err == nil || waited {
		t.Fatalf("err = %v, waited = %v", err, waited)
	}
	want := []string{"ListUnitsByPatterns", "Get", "ListUnitsByPatterns", "Get"}
	if got := f.callLog(); !reflect.DeepEqual(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
}

func TestStartError(t *testing.T) {
	f := newFakeSystemd()
	f.callErr["StartTransientUnit"] = errors.New("boom")
	err, waited := startMount(t, f)
	if want := "Error starting systemd unit " + tUnit + " on host: boom"; err == nil || err.Error() != want || waited {
		t.Fatalf("err = %v, waited = %v; want %q", err, waited, want)
	}
}

func TestSystemdAvailable(t *testing.T) {
	for _, tt := range []struct {
		dialErr  error
		wantNone bool // errNoSystemd: the mounters fall back to a direct mount
		wantErr  bool
	}{
		{dialErr: nil},
		{dialErr: errNoSystemd, wantNone: true, wantErr: true},
		{dialErr: errors.New("authentication failed"), wantErr: true},
	} {
		f := newFakeSystemd()
		f.dialErr = tt.dialErr
		err := systemdAvailable(context.Background(), newUnitBus(f.dial))
		if (err != nil) != tt.wantErr || errors.Is(err, errNoSystemd) != tt.wantNone {
			t.Errorf("dial error %v: err = %v", tt.dialErr, err)
		}
		if f.count("ListUnitsByPatterns") != 0 {
			t.Errorf("dial error %v: made calls %v", tt.dialErr, f.calls)
		}
	}
}
