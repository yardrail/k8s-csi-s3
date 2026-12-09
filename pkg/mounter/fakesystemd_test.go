package mounter

import (
	"context"
	"strings"
	"sync"
	"time"

	dbus "github.com/godbus/dbus/v5"
)

// fakeSystemd plays PID 1 behind a busConn: it answers the calls unitBus makes
// from its unit table and numbers replies and signals with one sequence, as a
// real connection's reader does.
type fakeSystemd struct {
	mu      sync.Mutex
	seq     dbus.Sequence
	units   map[string]*fakeUnit
	handler dbus.SignalHandler
	done    chan struct{}
	dials   int
	dialErr error
	// dialGate, when set, holds every dial until it is closed.
	dialGate chan struct{}
	calls    map[string]int
	callErr  map[string]error
	// block makes calls of this member wait for their ctx to end.
	block string
	// log is every call's member, in order; args the last arguments per member.
	log  []string
	args map[string][]interface{}
	// afterCall runs after a call's reply is numbered, before it is returned.
	afterCall func(member string, n int)
}

type fakeUnit struct {
	state, target string
	loadState     string // "loaded" when empty
}

func newFakeSystemd() *fakeSystemd {
	return &fakeSystemd{units: map[string]*fakeUnit{}, calls: map[string]int{}, callErr: map[string]error{}, args: map[string][]interface{}{}}
}

func (f *fakeSystemd) dial(ctx context.Context, h dbus.SignalHandler) (busConn, error) {
	f.mu.Lock()
	gate := f.dialGate
	f.mu.Unlock()
	if gate != nil {
		<-gate
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dials++
	if f.dialErr != nil {
		return nil, f.dialErr
	}
	// A new connection numbers its messages from 1, as godbus does.
	f.handler, f.done, f.seq = h, make(chan struct{}), 0
	return &fakeConn{f: f, done: f.done}, nil
}

type fakeConn struct {
	f    *fakeSystemd
	done chan struct{}
	once sync.Once
}

func (c *fakeConn) Done() <-chan struct{} { return c.done }
func (c *fakeConn) Close() error          { c.once.Do(func() { close(c.done) }); return nil }

func (c *fakeConn) Call(ctx context.Context, path dbus.ObjectPath, method string, args ...interface{}) *dbus.Call {
	f := c.f
	member := method[strings.LastIndex(method, ".")+1:]
	f.mu.Lock()
	f.calls[member]++
	f.log = append(f.log, member)
	f.args[member] = args
	n := f.calls[member]
	call := &dbus.Call{Method: method, Args: args}
	if member == f.block {
		f.mu.Unlock()
		<-ctx.Done()
		call.Err = ctx.Err()
		return call
	}
	select {
	case <-c.done:
		call.Err = dbus.ErrClosed
		f.mu.Unlock()
		return call
	default:
	}
	f.seq++
	call.ResponseSequence = f.seq
	switch {
	case f.callErr[member] != nil:
		call.Err = f.callErr[member]
	case member == "ListUnitsByPatterns":
		call.Body = []interface{}{f.rows(args[1].([]string))}
	case member == "ListUnits":
		call.Body = []interface{}{f.rows(nil)}
	case member == "Get":
		var cmds [][]interface{}
		for name, u := range f.units {
			if unitObjectPath(name) == path && u.target != "" {
				cmds = [][]interface{}{{"/plugin/gcsfuse", []string{"/plugin/gcsfuse", "--foreground", "bucket", u.target}, false}}
			}
		}
		call.Body = []interface{}{dbus.MakeVariant(cmds)}
	case member == "StopUnit":
		call.Body = []interface{}{dbus.ObjectPath("/org/freedesktop/systemd1/job/1")}
	case member == "ResetFailedUnit":
	case member == "StartTransientUnit":
		f.units[args[0].(string)] = &fakeUnit{state: "active"}
		call.Body = []interface{}{dbus.ObjectPath("/org/freedesktop/systemd1/job/2")}
	}
	hook := f.afterCall
	f.mu.Unlock()
	if hook != nil {
		hook(member, n)
	}
	return call
}

// rows lists the units of names as ListUnitsByPatterns does; with names nil,
// every unit and one more of the node, as ListUnits does. Called with f.mu held.
func (f *fakeSystemd) rows(names []string) [][]interface{} {
	row := func(name string, u *fakeUnit) []interface{} {
		load := u.loadState
		if load == "" {
			load = "loaded"
		}
		return []interface{}{name, "", load, u.state, "", "", unitObjectPath(name), uint32(0), "", dbus.ObjectPath("/")}
	}
	rows := [][]interface{}{}
	if names == nil {
		for name, u := range f.units {
			rows = append(rows, row(name, u))
		}
		return append(rows, row("other.service", &fakeUnit{state: "active"}))
	}
	for _, name := range names {
		if u, ok := f.units[name]; ok {
			rows = append(rows, row(name, u))
		}
	}
	return rows
}

func (f *fakeSystemd) signal(iface, member string, sig *dbus.Signal) {
	f.mu.Lock()
	h := f.handler
	f.mu.Unlock()
	h.DeliverSignal(iface, member, sig)
}

// setState changes a unit's state and signals it, Service first, as systemd does.
// seq 0 numbers the signals next in the stream; another value forges that number.
func (f *fakeSystemd) setState(name, state string, seq dbus.Sequence) {
	f.mu.Lock()
	f.units[name].state = state
	next := func() dbus.Sequence {
		if seq != 0 {
			return seq
		}
		f.seq++
		return f.seq
	}
	path := unitObjectPath(name)
	service := &dbus.Signal{Path: path, Name: propertiesIface + ".PropertiesChanged", Sequence: next(), Body: []interface{}{
		serviceIface, map[string]dbus.Variant{"ExecMainExitTimestampMonotonic": dbus.MakeVariant(uint64(2_000_000))}, []string{"ExecStart"}}}
	unit := &dbus.Signal{Path: path, Name: propertiesIface + ".PropertiesChanged", Sequence: next(), Body: []interface{}{
		unitIface, map[string]dbus.Variant{"ActiveState": dbus.MakeVariant(state), "InactiveEnterTimestampMonotonic": dbus.MakeVariant(uint64(3_000_000))}, []string{}}}
	f.mu.Unlock()
	f.signal(propertiesIface, "PropertiesChanged", service)
	f.signal(propertiesIface, "PropertiesChanged", unit)
}

// remove unloads a unit and, with signal, signals UnitRemoved.
func (f *fakeSystemd) remove(name string, signal bool) {
	f.mu.Lock()
	delete(f.units, name)
	f.seq++
	sig := &dbus.Signal{Path: systemdObjectPath, Name: managerIface + ".UnitRemoved", Sequence: f.seq, Body: []interface{}{name, unitObjectPath(name)}}
	f.mu.Unlock()
	if signal {
		f.signal(managerIface, "UnitRemoved", sig)
	}
}

// drop closes the connection from systemd's side.
func (f *fakeSystemd) drop() {
	f.mu.Lock()
	done := f.done
	f.mu.Unlock()
	close(done)
}

func (f *fakeSystemd) count(member string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[member]
}

func (f *fakeSystemd) dialCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dials
}

func (f *fakeSystemd) callLog() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.log...)
}

// recObserver records what the bus reports.
type recObserver struct {
	mu         sync.Mutex
	reconnects int
	calls      map[string]int
}

func (r *recObserver) ObserveSystemdCall(call string, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.calls == nil {
		r.calls = map[string]int{}
	}
	r.calls[call]++
}

func (r *recObserver) IncSystemdReconnect() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconnects++
}

func (r *recObserver) snapshot() (map[string]int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	calls := map[string]int{}
	for k, v := range r.calls {
		calls[k] = v
	}
	return calls, r.reconnects
}

const (
	tUnit    = "gcsfuse-vol.service"
	tTarget  = "/pods/x/volumes/out"
	tStaging = "/plugins/staging/vol"
)

var tNames = []string{"geesefs-vol.service", tUnit}
