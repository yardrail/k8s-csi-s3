package mounter

import (
	"context"
	"errors"
	"os"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	dbus "github.com/godbus/dbus/v5"
)

func propsSignal(path dbus.ObjectPath, iface string, changed map[string]dbus.Variant, seq dbus.Sequence) *dbus.Signal {
	return &dbus.Signal{Path: path, Name: propertiesIface + ".PropertiesChanged", Sequence: seq,
		Body: []interface{}{iface, changed, []string{}}}
}

func removedSignal(name string, seq dbus.Sequence) *dbus.Signal {
	return &dbus.Signal{Path: systemdObjectPath, Name: managerIface + ".UnitRemoved", Sequence: seq,
		Body: []interface{}{name, unitObjectPath(name)}}
}

func unitState(state string, enter uint64) map[string]dbus.Variant {
	return map[string]dbus.Variant{"ActiveState": dbus.MakeVariant(state), "InactiveEnterTimestampMonotonic": dbus.MakeVariant(enter)}
}

// routerBus is a bus on its first connection, for feeding signals to route.
func routerBus() *unitBus {
	b := newUnitBus(nil)
	b.gen = 1
	return b
}

func notified(w *unitWatch) bool {
	select {
	case <-w.notify:
		return true
	default:
		return false
	}
}

func (w *unitWatch) stopOf(unitName string) (unitStop, bool) {
	w.bus.mu.Lock()
	defer w.bus.mu.Unlock()
	s, ok := w.stops[w.paths[unitName]]
	return s, ok
}

func TestRouteStopStates(t *testing.T) {
	path := unitObjectPath(tUnit)
	for _, state := range []string{"inactive", "failed"} {
		b := routerBus()
		w := b.watch([]string{tUnit})
		b.route(1, propertiesIface, "PropertiesChanged", propsSignal(path, unitIface, unitState(state, 42), 7))
		s, ok := w.stopOf(tUnit)
		want := unitStop{gen: 1, seq: 7, by: DetectedSignal, inactiveEnter: 42}
		if !ok || s != want {
			t.Errorf("%s: stop = %+v, %v, want %+v", state, s, ok, want)
		}
		if !notified(w) || notified(w) {
			t.Errorf("%s: want exactly one notification", state)
		}
	}
}

func TestRouteNoStop(t *testing.T) {
	path := unitObjectPath(tUnit)
	for _, state := range []string{"active", "deactivating", "activating"} {
		b := routerBus()
		w := b.watch([]string{tUnit})
		b.route(1, propertiesIface, "PropertiesChanged", propsSignal(path, unitIface, unitState(state, 0), 7))
		if _, ok := w.stopOf(tUnit); ok || notified(w) {
			t.Errorf("%s: recorded a stop", state)
		}
	}
}

func TestRouteServiceExitTimestamp(t *testing.T) {
	b := routerBus()
	w := b.watch([]string{tUnit})
	path := unitObjectPath(tUnit)
	b.route(1, propertiesIface, "PropertiesChanged", propsSignal(path, serviceIface,
		map[string]dbus.Variant{"ExecMainExitTimestampMonotonic": dbus.MakeVariant(uint64(11))}, 3))
	if notified(w) {
		t.Error("Service signal notified")
	}
	if _, ok := w.stopOf(tUnit); ok {
		t.Error("Service signal recorded a stop")
	}
	b.route(1, propertiesIface, "PropertiesChanged", propsSignal(path, unitIface, unitState("inactive", 22), 4))
	if s, _ := w.stopOf(tUnit); s.execMainExit != 11 || s.inactiveEnter != 22 {
		t.Errorf("stop = %+v, want exit 11, enter 22", s)
	}
}

func TestRouteUnitRemoved(t *testing.T) {
	b := routerBus()
	w := b.watch([]string{tUnit})
	b.route(1, managerIface, "UnitRemoved", removedSignal(tUnit, 5))
	if s, ok := w.stopOf(tUnit); !ok || s != (unitStop{gen: 1, seq: 5, by: DetectedRemoved}) || !notified(w) {
		t.Fatalf("stop = %+v, %v", s, ok)
	}

	// After a signalled stop, the removal keeps what the stop told, with its own sequence.
	b = routerBus()
	w = b.watch([]string{tUnit})
	b.route(1, propertiesIface, "PropertiesChanged", propsSignal(unitObjectPath(tUnit), unitIface, unitState("inactive", 22), 4))
	b.route(1, managerIface, "UnitRemoved", removedSignal(tUnit, 9))
	if s, _ := w.stopOf(tUnit); s != (unitStop{gen: 1, seq: 9, by: DetectedSignal, inactiveEnter: 22}) {
		t.Errorf("stop = %+v", s)
	}
}

func TestRouteIgnores(t *testing.T) {
	path := unitObjectPath(tUnit)
	signals := []struct {
		name          string
		iface, member string
		sig           *dbus.Signal
	}{
		{"unwatched path", propertiesIface, "PropertiesChanged", propsSignal(unitObjectPath("other.service"), unitIface, unitState("inactive", 1), 2)},
		{"unwatched removal", managerIface, "UnitRemoved", removedSignal("other.service", 2)},
		{"JobRemoved", managerIface, "JobRemoved", &dbus.Signal{Path: systemdObjectPath, Body: []interface{}{uint32(1), dbus.ObjectPath("/j"), tUnit, "done"}}},
		{"UnitNew", managerIface, "UnitNew", &dbus.Signal{Path: systemdObjectPath, Body: []interface{}{tUnit, path}}},
		{"properties outside units", propertiesIface, "PropertiesChanged", propsSignal(systemdObjectPath, unitIface, unitState("inactive", 1), 2)},
		{"short properties body", propertiesIface, "PropertiesChanged", &dbus.Signal{Path: path, Body: []interface{}{unitIface}}},
		{"empty properties body", propertiesIface, "PropertiesChanged", &dbus.Signal{Path: path}},
		{"short removal body", managerIface, "UnitRemoved", &dbus.Signal{Path: systemdObjectPath, Body: []interface{}{tUnit}}},
		{"removal path wrong type", managerIface, "UnitRemoved", &dbus.Signal{Path: systemdObjectPath, Body: []interface{}{tUnit, string(path)}}},
		{"interface wrong type", propertiesIface, "PropertiesChanged", &dbus.Signal{Path: path, Body: []interface{}{42, unitState("inactive", 1), []string{}}}},
		{"changed wrong type", propertiesIface, "PropertiesChanged", &dbus.Signal{Path: path, Body: []interface{}{unitIface, "x", []string{}}}},
		{"nil changed map", propertiesIface, "PropertiesChanged", &dbus.Signal{Path: path, Body: []interface{}{unitIface, map[string]dbus.Variant(nil), []string{}}}},
		{"state wrong type", propertiesIface, "PropertiesChanged", propsSignal(path, unitIface, map[string]dbus.Variant{"ActiveState": dbus.MakeVariant(1)}, 2)},
		{"service nil map", propertiesIface, "PropertiesChanged", &dbus.Signal{Path: path, Body: []interface{}{serviceIface, map[string]dbus.Variant(nil), []string{}}}},
	}
	for _, s := range signals {
		b := routerBus()
		w := b.watch([]string{tUnit})
		b.route(1, s.iface, s.member, s.sig)
		if _, ok := w.stopOf(tUnit); ok || notified(w) {
			t.Errorf("%s: recorded a stop", s.name)
		}
	}
}

func TestRouteStaleGeneration(t *testing.T) {
	b := routerBus()
	w := b.watch([]string{tUnit})
	b.gen = 2 // redialed: signals of connection 1 are late
	b.route(1, propertiesIface, "PropertiesChanged", propsSignal(unitObjectPath(tUnit), unitIface, unitState("inactive", 1), 9))
	b.route(1, managerIface, "UnitRemoved", removedSignal(tUnit, 10))
	if _, ok := w.stopOf(tUnit); ok || notified(w) {
		t.Error("recorded a stop of an old connection")
	}
}

func TestRouteNeverBlocks(t *testing.T) {
	b := routerBus()
	w := b.watch([]string{tUnit})
	defer w.close()
	path := unitObjectPath(tUnit)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= 10000; i++ {
			b.route(1, propertiesIface, "PropertiesChanged", propsSignal(path, unitIface, unitState("inactive", 1), dbus.Sequence(i)))
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("route blocked with nobody reading")
	}
	if s, _ := w.stopOf(tUnit); s.seq != 10000 {
		t.Errorf("stop seq = %d, want the newest", s.seq)
	}
}

func TestWatchStoppedComparesWithAnswer(t *testing.T) {
	b := routerBus()
	w := b.watch([]string{tUnit})
	b.route(1, propertiesIface, "PropertiesChanged", propsSignal(unitObjectPath(tUnit), unitIface, unitState("inactive", 1), 5))
	for _, tt := range []struct {
		q    unitQuery
		want bool
	}{
		{unitQuery{gen: 1, seq: 4}, true},
		{unitQuery{gen: 1, seq: 5}, false},
		{unitQuery{gen: 1, seq: 6}, false},
		{unitQuery{gen: 2, seq: 1}, false},
		{unitQuery{}, false},
	} {
		if _, got := w.stopped(tUnit, tt.q); got != tt.want {
			t.Errorf("stopped after %+v = %v, want %v", tt.q, got, tt.want)
		}
	}
	if _, ok := w.stopped("geesefs-vol.service", unitQuery{gen: 1}); ok {
		t.Error("an unwatched unit is stopped")
	}
}

func TestTwoWatchesOneUnit(t *testing.T) {
	b := routerBus()
	w1, w2 := b.watch([]string{tUnit}), b.watch(tNames)
	path := unitObjectPath(tUnit)
	b.route(1, propertiesIface, "PropertiesChanged", propsSignal(path, unitIface, unitState("inactive", 1), 3))
	if !notified(w1) || !notified(w2) {
		t.Fatal("not both watches notified")
	}
	w1.close()
	if len(b.watches[path]) != 1 {
		t.Fatalf("watches of the unit = %d, want 1", len(b.watches[path]))
	}
	b.route(1, managerIface, "UnitRemoved", removedSignal(tUnit, 4))
	if s, _ := w2.stopOf(tUnit); s.seq != 4 || !notified(w2) {
		t.Errorf("remaining watch: stop = %+v", s)
	}
	w2.close()
	if len(b.watches) != 0 {
		t.Errorf("watches = %v, want none", b.watches)
	}
}

func TestBusNoCallNoDial(t *testing.T) {
	f := newFakeSystemd()
	b := newUnitBus(f.dial)
	b.hold()()
	b.watch(tNames).close()
	if f.dialCount() != 0 {
		t.Errorf("dials = %d, want 0", f.dialCount())
	}
}

func TestBusConcurrentConnectDialsOnce(t *testing.T) {
	f := newFakeSystemd()
	f.dialGate = make(chan struct{})
	b := newUnitBus(f.dial)
	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, err := b.connect(context.Background()); err != nil {
				errs <- err
			}
		}()
	}
	time.Sleep(10 * time.Millisecond)
	close(f.dialGate)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if f.dialCount() != 1 {
		t.Errorf("dials = %d, want 1", f.dialCount())
	}
}

func TestBusIdleClose(t *testing.T) {
	old := unitBusIdleTimeout
	unitBusIdleTimeout = 10 * time.Millisecond
	defer func() { unitBusIdleTimeout = old }()
	f := newFakeSystemd()
	bus := newUnitBus(f.dial)
	rec := &recObserver{}
	bus.observer = rec
	release := bus.hold()
	if _, err := bus.listUnits(context.Background(), nil, tNames); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	done := f.done
	f.mu.Unlock()
	time.Sleep(30 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("closed while held")
	default:
	}
	release()
	release() // idempotent
	if bus.users != 0 {
		t.Fatalf("users = %d after a double release", bus.users)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("not closed when idle")
	}
	if _, err := bus.listUnits(context.Background(), nil, tNames); err != nil {
		t.Fatal(err)
	}
	if _, reconnects := rec.snapshot(); f.dialCount() != 2 || reconnects != 0 {
		t.Errorf("dials = %d, reconnects = %d, want 2, 0", f.dialCount(), reconnects)
	}
}

func TestBusPeerClose(t *testing.T) {
	f := newFakeSystemd()
	bus := newUnitBus(f.dial)
	rec := &recObserver{}
	bus.observer = rec
	defer bus.hold()()
	q, err := bus.listUnits(context.Background(), nil, tNames)
	if err != nil {
		t.Fatal(err)
	}
	f.drop()
	select {
	case <-q.lost:
	case <-time.After(time.Second):
		t.Fatal("q.lost not closed")
	}
	// connLost runs right after: wait until the bus forgot the connection.
	for i := 0; ; i++ {
		bus.mu.Lock()
		gone := bus.conn == nil
		bus.mu.Unlock()
		if gone {
			break
		}
		if i > 1000 {
			t.Fatal("connection not forgotten")
		}
		time.Sleep(time.Millisecond)
	}
	q2, err := bus.listUnits(context.Background(), nil, tNames)
	if err != nil {
		t.Fatal(err)
	}
	if _, reconnects := rec.snapshot(); f.dialCount() != 2 || reconnects != 1 || q2.gen != q.gen+1 {
		t.Errorf("dials = %d, reconnects = %d, gen %d -> %d", f.dialCount(), reconnects, q.gen, q2.gen)
	}
}

func TestBusDialError(t *testing.T) {
	f := newFakeSystemd()
	f.dialGate = make(chan struct{})
	f.dialErr = errors.New("refused")
	b := newUnitBus(f.dial)
	var wg sync.WaitGroup
	errs := make([]error, 10)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, errs[i] = b.connect(context.Background())
		}(i)
	}
	time.Sleep(10 * time.Millisecond)
	close(f.dialGate)
	wg.Wait()
	for i, err := range errs {
		if err == nil || err.Error() != "refused" {
			t.Errorf("waiter %d: err = %v", i, err)
		}
	}
	n := f.dialCount()
	f.mu.Lock()
	f.dialErr = nil
	f.mu.Unlock()
	if _, _, err := b.connect(context.Background()); err != nil || f.dialCount() != n+1 {
		t.Errorf("after a failed dial: err = %v, dials = %d, want %d", err, f.dialCount(), n+1)
	}
}

func TestBusDialSlowerThanCaller(t *testing.T) {
	f := newFakeSystemd()
	f.dialGate = make(chan struct{})
	b := newUnitBus(f.dial)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, _, err := b.connect(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	close(f.dialGate)
	if conn, _, err := b.connect(context.Background()); err != nil || conn == nil {
		t.Fatalf("later caller: err = %v", err)
	}
	if f.dialCount() != 1 {
		t.Errorf("dials = %d, want 1", f.dialCount())
	}
}

func TestBusCallTimeout(t *testing.T) {
	old := unitCallTimeout
	unitCallTimeout = 10 * time.Millisecond
	defer func() { unitCallTimeout = old }()
	f := newFakeSystemd()
	f.block = "ListUnitsByPatterns"
	b := newUnitBus(f.dial)
	rec := &recObserver{}
	b.observer = rec
	st := &busStats{}
	if _, err := b.listUnits(context.Background(), st, tNames); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	if calls, _ := rec.snapshot(); calls[callListUnits] != 1 || st.calls != 1 || st.max < 10*time.Millisecond {
		t.Errorf("observed %v, stats %+v", calls, st)
	}
}

func TestBusObservesEveryCall(t *testing.T) {
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	b := newUnitBus(f.dial)
	rec := &recObserver{}
	b.observer = rec
	st := &busStats{}
	if _, err := b.listUnits(context.Background(), st, tNames); err != nil {
		t.Fatal(err)
	}
	if _, err := b.execStartTarget(context.Background(), st, tUnit); err != nil {
		t.Fatal(err)
	}
	want := map[string]int{callDial: 1, callListUnits: 1, callGetExecStart: 1}
	if calls, _ := rec.snapshot(); !reflect.DeepEqual(calls, want) || st.calls != 2 {
		t.Errorf("observed %v, want %v; stats %+v", calls, want, st)
	}
}

func TestBusListUnits(t *testing.T) {
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "deactivating"}
	f.units["unrelated.service"] = &fakeUnit{state: "active"}
	b := newUnitBus(f.dial)
	q, err := b.listUnits(context.Background(), nil, tNames)
	if err != nil {
		t.Fatal(err)
	}
	if len(q.units) != 1 || q.units[tUnit].ActiveState != "deactivating" || q.units[tUnit].Path != unitObjectPath(tUnit) {
		t.Errorf("units = %+v", q.units)
	}
	if q.gen != 1 || q.seq != 1 || q.lost == nil {
		t.Errorf("gen, seq = %d, %d, want 1, 1", q.gen, q.seq)
	}
	args := f.args["ListUnitsByPatterns"]
	if len(args) != 2 || !reflect.DeepEqual(args[0], []string{}) || !reflect.DeepEqual(args[1], tNames) {
		t.Errorf("args = %#v", args)
	}
	if q, _ := b.listUnits(context.Background(), nil, tNames); q.seq != 2 {
		t.Errorf("second listing seq = %d, want 2", q.seq)
	}
}

func TestBusListUnitsWithoutPatterns(t *testing.T) {
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active"}
	f.callErr["ListUnitsByPatterns"] = dbus.Error{Name: "org.freedesktop.DBus.Error.UnknownMethod"}
	b := newUnitBus(f.dial)
	for i := 0; i < 2; i++ {
		q, err := b.listUnits(context.Background(), nil, tNames)
		if err != nil {
			t.Fatal(err)
		}
		if len(q.units) != 1 || q.units[tUnit].ActiveState != "active" {
			t.Errorf("units = %+v", q.units)
		}
	}
	if f.count("ListUnitsByPatterns") != 1 || f.count("ListUnits") != 2 {
		t.Errorf("calls = %v, want ListUnitsByPatterns once then ListUnits", f.calls)
	}
}

func TestBusExecStartTarget(t *testing.T) {
	f := newFakeSystemd()
	f.units[tUnit] = &fakeUnit{state: "active", target: tTarget}
	f.units["geesefs-vol.service"] = &fakeUnit{state: "active"} // no ExecStart
	b := newUnitBus(f.dial)
	if got, err := b.execStartTarget(context.Background(), nil, tUnit); err != nil || got != tTarget {
		t.Errorf("execStartTarget = %q, %v", got, err)
	}
	if got, err := b.execStartTarget(context.Background(), nil, "geesefs-vol.service"); err != nil || got != "" {
		t.Errorf("empty ExecStart: execStartTarget = %q, %v", got, err)
	}
	args := f.args["Get"]
	if len(args) != 2 || args[0] != serviceIface || args[1] != "ExecStart" {
		t.Errorf("args = %#v", args)
	}
}

func TestNoSuchSocket(t *testing.T) {
	for err, want := range map[error]bool{
		&os.PathError{Op: "dial", Path: "/run/systemd/private", Err: syscall.ENOENT}: true,
		&os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}:              true,
		&os.SyscallError{Syscall: "connect", Err: syscall.EACCES}:                    false,
		context.DeadlineExceeded: false,
	} {
		if got := noSuchSocket(err); got != want {
			t.Errorf("noSuchSocket(%v) = %v, want %v", err, got, want)
		}
	}
}

func TestDialSystemdNoSockets(t *testing.T) {
	if _, err := os.Stat("/run/systemd/private"); err == nil {
		t.Skip("this machine has systemd")
	}
	t.Setenv("DBUS_SYSTEM_BUS_ADDRESS", "unix:path="+t.TempDir()+"/none")
	if _, err := dialSystemd(context.Background(), routerBus().signals()); !errors.Is(err, errNoSystemd) {
		t.Errorf("err = %v, want errNoSystemd", err)
	}
}

func (b *unitBus) signals() dbus.SignalHandler { return busSignals{bus: b, gen: b.gen} }
