package mounter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	systemd "github.com/coreos/go-systemd/v22/dbus"
	dbus "github.com/godbus/dbus/v5"
	"github.com/golang/glog"
)

const (
	systemdDest       = "org.freedesktop.systemd1"
	systemdObjectPath = dbus.ObjectPath("/org/freedesktop/systemd1")
	managerIface      = "org.freedesktop.systemd1.Manager"
	unitIface         = "org.freedesktop.systemd1.Unit"
	serviceIface      = "org.freedesktop.systemd1.Service"
	propertiesIface   = "org.freedesktop.DBus.Properties"
	unitPathPrefix    = "/org/freedesktop/systemd1/unit/"
	privateBusAddress = "unix:path=/run/systemd/private"
)

// Names of the systemd calls, the "call" label of the call duration histogram.
const (
	callDial               = "dial"
	callListUnits          = "list_units"
	callGetExecStart       = "get_exec_start"
	callStopUnit           = "stop_unit"
	callResetFailedUnit    = "reset_failed_unit"
	callStartTransientUnit = "start_transient_unit"
)

// errNoSystemd means neither systemd's private socket nor the system bus
// exists: the node (or this container) has no systemd to talk to.
var errNoSystemd = errors.New("systemd is not reachable")

var (
	// unitCallTimeout bounds one D-Bus call, unitDialTimeout one connection attempt.
	unitCallTimeout = 30 * time.Second
	unitDialTimeout = 30 * time.Second
	// unitBusIdleTimeout is how long the connection is kept with no user.
	// While it is open, systemd sends it every unit signal of the node.
	unitBusIdleTimeout = 30 * time.Second
)

// busConn is the part of a D-Bus connection to systemd that unitBus uses.
type busConn interface {
	// Call invokes method ("interface.Member") on systemd's object at path.
	Call(ctx context.Context, path dbus.ObjectPath, method string, args ...interface{}) *dbus.Call
	// Done is closed when the connection is, by either side.
	Done() <-chan struct{}
	Close() error
}

// busDialer connects to systemd. Signals of the connection go to h, called
// from the connection's reader: h must not block.
type busDialer func(ctx context.Context, h dbus.SignalHandler) (busConn, error)

// SystemdObserver receives the timings of the shared systemd connection.
type SystemdObserver interface {
	ObserveSystemdCall(call string, d time.Duration)
	IncSystemdReconnect()
}

type nopObserver struct{}

func (nopObserver) ObserveSystemdCall(string, time.Duration) {}
func (nopObserver) IncSystemdReconnect()                     {}

// busStats counts the D-Bus calls made on behalf of one operation.
type busStats struct {
	calls int
	max   time.Duration
}

// unitStatus is an element of the reply of Manager.ListUnits*: (ssssssouso).
type unitStatus struct {
	Name        string
	Description string
	LoadState   string
	ActiveState string
	SubState    string
	Followed    string
	Path        dbus.ObjectPath
	JobID       uint32
	JobType     string
	JobPath     dbus.ObjectPath
}

// unitQuery is an answer of systemd and its position in the connection's
// message stream. Signals of the same connection (gen) with a higher sequence
// number were sent after the answer; all others are older than it.
type unitQuery struct {
	gen   uint64
	seq   dbus.Sequence
	units map[string]unitStatus // by unit name; only loaded units
	// lost is closed when the connection that answered is.
	lost <-chan struct{}
}

// unitBus is the plugin's shared connection to systemd. It is dialed on first
// use, closed after unitBusIdleTimeout without users and dialed again when
// needed. All methods are safe for concurrent use.
type unitBus struct {
	dial     busDialer
	observer SystemdObserver

	mu      sync.Mutex
	conn    busConn
	gen     uint64        // generation of conn; bumped by every dial
	dialing chan struct{} // non-nil while a dial is in flight; closed when it ends
	dialErr error         // result of the last finished dial
	lost    bool          // the last connection was closed by the peer
	seen    bool          // a dial has succeeded: systemd exists on this node
	users   int
	idle    *time.Timer
	watches map[dbus.ObjectPath]map[*unitWatch]struct{}
	// noPatterns: this systemd has no ListUnitsByPatterns (< v230).
	noPatterns bool
}

func newUnitBus(dial busDialer) *unitBus {
	return &unitBus{
		dial:     dial,
		observer: nopObserver{},
		watches:  map[dbus.ObjectPath]map[*unitWatch]struct{}{},
	}
}

// systemdBus is the process-wide connection.
var systemdBus = newUnitBus(dialSystemd)

// SetSystemdObserver sets where the shared connection reports its timings.
// Call it before the first volume operation.
func SetSystemdObserver(o SystemdObserver) {
	systemdBus.mu.Lock()
	defer systemdBus.mu.Unlock()
	systemdBus.observer = o
}

func unitObjectPath(unitName string) dbus.ObjectPath {
	return dbus.ObjectPath(unitPathPrefix + systemd.PathBusEscape(unitName))
}

// hold keeps the connection from being closed for idleness until release is called.
func (b *unitBus) hold() (release func()) {
	b.mu.Lock()
	b.users++
	if b.idle != nil {
		b.idle.Stop()
		b.idle = nil
	}
	b.mu.Unlock()
	var once sync.Once
	return func() { once.Do(b.unhold) }
}

func (b *unitBus) unhold() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.users--
	if b.users > 0 || b.conn == nil {
		return
	}
	gen := b.gen
	b.idle = time.AfterFunc(unitBusIdleTimeout, func() { b.closeIdle(gen) })
}

func (b *unitBus) closeIdle(gen uint64) {
	b.mu.Lock()
	if b.users > 0 || b.conn == nil || b.gen != gen {
		b.mu.Unlock()
		return
	}
	conn := b.conn
	b.conn, b.idle = nil, nil
	b.mu.Unlock()
	glog.V(4).Infof("Closing idle systemd connection")
	conn.Close()
}

// connect returns the connection, dialing it if needed. Concurrent callers
// share one dial; each waits for it no longer than its ctx allows.
func (b *unitBus) connect(ctx context.Context) (busConn, uint64, error) {
	for {
		b.mu.Lock()
		if b.conn != nil {
			conn, gen := b.conn, b.gen
			b.mu.Unlock()
			return conn, gen, nil
		}
		dialing := b.dialing
		if dialing == nil {
			dialing = make(chan struct{})
			b.dialing = dialing
			b.gen++
			go b.runDial(b.gen, dialing)
		}
		b.mu.Unlock()

		select {
		case <-dialing:
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
		b.mu.Lock()
		conn, gen, err := b.conn, b.gen, b.dialErr
		b.mu.Unlock()
		if conn != nil {
			return conn, gen, nil
		}
		if err != nil {
			return nil, 0, err
		}
		// The new connection is already gone: dial again.
	}
}

func (b *unitBus) runDial(gen uint64, dialing chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), unitDialTimeout)
	defer cancel()
	start := time.Now()
	conn, err := b.dial(ctx, busSignals{bus: b, gen: gen})

	b.mu.Lock()
	b.observer.ObserveSystemdCall(callDial, time.Since(start))
	if err != nil && b.seen && errors.Is(err, errNoSystemd) {
		// It was there before: it is restarting, not absent.
		err = fmt.Errorf("systemd went away: %v", strings.TrimPrefix(err.Error(), errNoSystemd.Error()+": "))
	}
	b.dialing, b.dialErr = nil, err
	if err == nil {
		b.conn, b.seen = conn, true
		if b.lost {
			b.lost = false
			b.observer.IncSystemdReconnect()
		}
		if b.users == 0 {
			b.idle = time.AfterFunc(unitBusIdleTimeout, func() { b.closeIdle(gen) })
		}
	}
	b.mu.Unlock()
	close(dialing)

	if err != nil {
		glog.Warningf("Failed to connect to systemd: %v", err)
		return
	}
	go func() {
		<-conn.Done()
		b.connLost(conn)
	}()
}

// connLost forgets a connection that closed on its own and wakes the waiters,
// whose signals went with it.
func (b *unitBus) connLost(conn busConn) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.conn != conn {
		return // closed by closeIdle, or already replaced
	}
	glog.Warningf("Connection to systemd lost")
	b.conn, b.lost = nil, true
	if b.idle != nil {
		b.idle.Stop()
		b.idle = nil
	}
}

// call makes one D-Bus call on the shared connection.
func (b *unitBus) call(ctx context.Context, st *busStats, name string, path dbus.ObjectPath, method string, args ...interface{}) (*dbus.Call, busConn, uint64, error) {
	conn, gen, err := b.connect(ctx)
	if err != nil {
		return nil, nil, 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, unitCallTimeout)
	defer cancel()
	start := time.Now()
	call := conn.Call(ctx, path, method, args...)
	d := time.Since(start)
	b.mu.Lock()
	observer := b.observer
	b.mu.Unlock()
	observer.ObserveSystemdCall(name, d)
	if st != nil {
		st.calls++
		if d > st.max {
			st.max = d
		}
	}
	return call, conn, gen, call.Err
}

// listUnits returns the loaded units among names. Unlike a property read of a
// unit's object, it never makes systemd load a unit.
func (b *unitBus) listUnits(ctx context.Context, st *busStats, names []string) (unitQuery, error) {
	b.mu.Lock()
	noPatterns := b.noPatterns
	b.mu.Unlock()

	var call *dbus.Call
	var conn busConn
	var gen uint64
	var err error
	if !noPatterns {
		// Unit names made by systemdUnitName hold no glob characters.
		call, conn, gen, err = b.call(ctx, st, callListUnits, systemdObjectPath, managerIface+".ListUnitsByPatterns", []string{}, names)
		var dErr dbus.Error
		if errors.As(err, &dErr) && dErr.Name == "org.freedesktop.DBus.Error.UnknownMethod" {
			b.mu.Lock()
			b.noPatterns = true
			b.mu.Unlock()
			noPatterns = true
		}
	}
	if noPatterns {
		call, conn, gen, err = b.call(ctx, st, callListUnits, systemdObjectPath, managerIface+".ListUnits")
	}
	if err != nil {
		return unitQuery{}, err
	}
	var listed []unitStatus
	if err := call.Store(&listed); err != nil {
		return unitQuery{}, fmt.Errorf("unexpected reply of ListUnits: %v", err)
	}
	q := unitQuery{gen: gen, seq: call.ResponseSequence, units: make(map[string]unitStatus, len(names)), lost: conn.Done()}
	for _, u := range listed {
		for _, name := range names {
			if u.Name == name {
				q.units[name] = u
			}
		}
	}
	return q, nil
}

// execStartTarget returns the mount target of a loaded mounter unit: the last
// argument of its ExecStart.
func (b *unitBus) execStartTarget(ctx context.Context, st *busStats, unitName string) (string, error) {
	call, _, _, err := b.call(ctx, st, callGetExecStart, unitObjectPath(unitName), propertiesIface+".Get", serviceIface, "ExecStart")
	if err != nil {
		return "", err
	}
	var v dbus.Variant
	if err := call.Store(&v); err != nil {
		return "", err
	}
	return execStartTarget(v.Value()), nil
}

// dialSystemd connects to systemd's private socket and, failing that, to the
// system bus.
func dialSystemd(ctx context.Context, h dbus.SignalHandler) (busConn, error) {
	conn, privErr := dialBus(ctx, h, func(opts ...dbus.ConnOption) (*dbus.Conn, error) {
		return dbus.Dial(privateBusAddress, opts...)
	}, false)
	if privErr == nil {
		// systemd sends every signal to a private connection: nothing to subscribe to.
		return godbusConn{conn}, nil
	}
	conn, busErr := dialBus(ctx, h, dbus.SystemBusPrivate, true)
	if busErr != nil {
		if noSuchSocket(privErr) && noSuchSocket(busErr) {
			return nil, fmt.Errorf("%w: %v; %v", errNoSystemd, privErr, busErr)
		}
		return nil, fmt.Errorf("private socket: %v; system bus: %v", privErr, busErr)
	}
	glog.Infof("Connected to systemd over the system bus (private socket: %v)", privErr)
	c := godbusConn{conn}
	err := conn.AddMatchSignalContext(ctx, dbus.WithMatchSender(systemdDest), dbus.WithMatchPathNamespace(systemdObjectPath))
	if err == nil {
		err = c.Call(ctx, systemdObjectPath, managerIface+".Subscribe").Err
	}
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("subscribing to systemd signals: %v", err)
	}
	return c, nil
}

// dialBus opens and authenticates a connection. The connection lives until it
// is closed; ctx only bounds the setup.
func dialBus(ctx context.Context, h dbus.SignalHandler, open func(...dbus.ConnOption) (*dbus.Conn, error), hello bool) (*dbus.Conn, error) {
	connCtx, cancel := context.WithCancel(context.Background())
	// Cancelling connCtx closes the connection, which unblocks Auth and Hello.
	stop := context.AfterFunc(ctx, cancel)
	conn, err := open(dbus.WithContext(connCtx), dbus.WithSignalHandler(h))
	if err == nil {
		// The uid, not a user name: no lookup, as in go-systemd.
		err = conn.Auth([]dbus.Auth{dbus.AuthExternal(strconv.Itoa(os.Getuid()))})
		if err == nil && hello {
			err = conn.Hello()
		}
		if err != nil {
			conn.Close()
		}
	}
	if !stop() && err == nil {
		conn.Close()
		err = ctx.Err()
	}
	if err != nil {
		cancel()
		return nil, err
	}
	return conn, nil
}

func noSuchSocket(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED)
}

type godbusConn struct{ c *dbus.Conn }

func (g godbusConn) Call(ctx context.Context, path dbus.ObjectPath, method string, args ...interface{}) *dbus.Call {
	return g.c.Object(systemdDest, path).CallWithContext(ctx, method, 0, args...)
}
func (g godbusConn) Done() <-chan struct{} { return g.c.Context().Done() }
func (g godbusConn) Close() error          { return g.c.Close() }

// busSignals is the dbus.SignalHandler of one connection of the bus.
type busSignals struct {
	bus *unitBus
	gen uint64
}

func (s busSignals) DeliverSignal(iface, member string, sig *dbus.Signal) {
	s.bus.route(s.gen, iface, member, sig)
}

// Reasons a unit was seen stopped, the "by" label of the detection counter.
const (
	DetectedInitial = "initial"
	DetectedSignal  = "signal"
	DetectedRemoved = "removed"
	DetectedPoll    = "poll"
)

// unitStop is the newest evidence that a watched unit stopped.
type unitStop struct {
	gen uint64
	seq dbus.Sequence
	by  string
	// CLOCK_MONOTONIC microseconds, as systemd reports them; 0 when unknown.
	execMainExit  uint64
	inactiveEnter uint64
}

// unitWatch collects the stop signals of some units. Its state is guarded by bus.mu.
type unitWatch struct {
	bus    *unitBus
	paths  map[string]dbus.ObjectPath // by unit name
	notify chan struct{}              // capacity 1: something changed
	stops  map[dbus.ObjectPath]unitStop
	// execMainExit is the last ExecMainExitTimestampMonotonic seen per unit.
	execMainExit map[dbus.ObjectPath]uint64
}

// watch starts collecting the stop signals of unitNames. It does not connect:
// call it before the query whose answer the signals are compared with.
func (b *unitBus) watch(unitNames []string) *unitWatch {
	w := &unitWatch{
		bus:          b,
		paths:        make(map[string]dbus.ObjectPath, len(unitNames)),
		notify:       make(chan struct{}, 1),
		stops:        map[dbus.ObjectPath]unitStop{},
		execMainExit: map[dbus.ObjectPath]uint64{},
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, name := range unitNames {
		p := unitObjectPath(name)
		w.paths[name] = p
		if b.watches[p] == nil {
			b.watches[p] = map[*unitWatch]struct{}{}
		}
		b.watches[p][w] = struct{}{}
	}
	return w
}

func (w *unitWatch) close() {
	b := w.bus
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, p := range w.paths {
		delete(b.watches[p], w)
		if len(b.watches[p]) == 0 {
			delete(b.watches, p)
		}
	}
}

// stopped reports whether unitName was seen stopped after the answer q.
func (w *unitWatch) stopped(unitName string, q unitQuery) (unitStop, bool) {
	w.bus.mu.Lock()
	defer w.bus.mu.Unlock()
	s, ok := w.stops[w.paths[unitName]]
	return s, ok && s.gen == q.gen && s.seq > q.seq
}

// route handles a signal in the connection's reader goroutine: it only updates
// the watches of the unit and never blocks.
func (b *unitBus) route(gen uint64, iface, member string, sig *dbus.Signal) {
	var path dbus.ObjectPath
	removed := false
	switch {
	case iface == propertiesIface && member == "PropertiesChanged" && strings.HasPrefix(string(sig.Path), unitPathPrefix):
		path = sig.Path
	case iface == managerIface && member == "UnitRemoved":
		// (s name, o path)
		if len(sig.Body) < 2 {
			return
		}
		path, _ = sig.Body[1].(dbus.ObjectPath)
		removed = true
	default:
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	watches := b.watches[path]
	if gen != b.gen || len(watches) == 0 {
		return
	}
	if removed {
		for w := range watches {
			s := unitStop{gen: gen, seq: sig.Sequence, by: DetectedRemoved}
			if prev, ok := w.stops[path]; ok && prev.gen == gen {
				// Keep what the unit's last state change told.
				s.by, s.execMainExit, s.inactiveEnter = prev.by, prev.execMainExit, prev.inactiveEnter
			}
			w.stops[path] = s
			w.wake()
		}
		return
	}
	// (s interface, a{sv} changed, as invalidated)
	if len(sig.Body) < 2 {
		return
	}
	changedIface, _ := sig.Body[0].(string)
	changed, _ := sig.Body[1].(map[string]dbus.Variant)
	switch changedIface {
	case serviceIface:
		// systemd sends the Service signal right before the Unit one.
		if exit, ok := changed["ExecMainExitTimestampMonotonic"].Value().(uint64); ok && exit != 0 {
			for w := range watches {
				w.execMainExit[path] = exit
			}
		}
	case unitIface:
		state, _ := changed["ActiveState"].Value().(string)
		if state != "inactive" && state != "failed" {
			return
		}
		enter, _ := changed["InactiveEnterTimestampMonotonic"].Value().(uint64)
		for w := range watches {
			w.stops[path] = unitStop{
				gen: gen, seq: sig.Sequence, by: DetectedSignal,
				execMainExit: w.execMainExit[path], inactiveEnter: enter,
			}
			w.wake()
		}
	}
}

func (w *unitWatch) wake() {
	select {
	case w.notify <- struct{}{}:
	default:
	}
}

// stopUnit queues a stop job for a loaded unit. Errors are logged only: the
// caller is clearing a leftover and StartTransientUnit reports what matters.
func (b *unitBus) stopUnit(ctx context.Context, unitName string) {
	if _, _, _, err := b.call(ctx, nil, callStopUnit, systemdObjectPath, managerIface+".StopUnit", unitName, "replace"); err != nil {
		glog.V(4).Infof("StopUnit %s: %v", unitName, err)
	}
}

func (b *unitBus) resetFailedUnit(ctx context.Context, unitName string) {
	if _, _, _, err := b.call(ctx, nil, callResetFailedUnit, systemdObjectPath, managerIface+".ResetFailedUnit", unitName); err != nil {
		glog.V(4).Infof("ResetFailedUnit %s: %v", unitName, err)
	}
}

// startTransientUnit creates and starts a transient unit. It returns once the
// start job is queued, not when it has finished.
func (b *unitBus) startTransientUnit(ctx context.Context, unitName string, props []systemd.Property) error {
	_, _, _, err := b.call(ctx, nil, callStartTransientUnit, systemdObjectPath, managerIface+".StartTransientUnit",
		unitName, "replace", props, []systemd.PropertyCollection{})
	return err
}
