package mounter

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync/atomic"
	"time"

	"github.com/golang/glog"
)

var (
	// unitPollInterval is how often the units are listed again while waiting
	// with signals disabled (--unit-wait-signals=false).
	unitPollInterval = 500 * time.Millisecond
	// With signals, listing again only covers a lost signal: start at
	// unitRecheckMin and back off to unitRecheckMax.
	unitRecheckMin = 5 * time.Second
	unitRecheckMax = 15 * time.Second
	// After a failed query, retry from unitRetryMin, doubling to unitRetryMax.
	unitRetryMin = 250 * time.Millisecond
	unitRetryMax = 5 * time.Second
)

// unitWaitSignals is whether a wait learns that a unit stopped from systemd's
// signals (the default). Off, it lists the units every unitPollInterval.
var unitWaitSignals atomic.Bool

func init() { unitWaitSignals.Store(true) }

// SetUnitWaitSignals sets how WaitForUnitStopped learns that a unit stopped:
// from systemd's signals (true, the default) or by listing the units every
// 500 ms (false). It is the node plugin's --unit-wait-signals flag.
func SetUnitWaitSignals(on bool) { unitWaitSignals.Store(on) }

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
	// UnitWaitTimeout: a unit at the target was still active at the deadline,
	// or systemd did not answer until then.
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

	// DetectedBy says how the wait learned that no unit was active at the
	// target: DetectedInitial (the first query), DetectedSignal, DetectedRemoved
	// or DetectedPoll (a later query). Empty for the other outcomes.
	DetectedBy string
	// DBusCalls and DBusMaxCall count the calls to systemd and the slowest.
	DBusCalls   int
	DBusMaxCall time.Duration
	// Phases splits the wait of a unit whose stop was signalled with both
	// timestamps; nil otherwise.
	Phases *UnitStopPhases
}

// UnitStopPhases splits the time from the start of the wait (the unmount) to
// its end, by systemd's timestamps of the unit.
type UnitStopPhases struct {
	// MounterExit: until the mounter process exited (data flushed).
	MounterExit time.Duration
	// StopPost: from then until the unit was inactive (ExecStopPost, cleanup).
	StopPost time.Duration
	// Detect: from then until the wait saw it.
	Detect time.Duration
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
// The units are listed once, then the wait follows systemd's signals on the
// shared connection, listing again only now and then in case a signal was
// lost (or every unitPollInterval with --unit-wait-signals=false). A failed call to
// systemd is not taken for a stopped unit: it is retried until the deadline.
//
// On a timeout the error is non-nil and the result's Outcome is UnitWaitTimeout.
func WaitForUnitStopped(volumeID, target string, timeout time.Duration) (UnitWait, error) {
	return waitForUnitsAtTarget(context.Background(), systemdBus, systemdUnitNames(volumeID), target, timeout)
}

// waitForUnitsAtTarget is WaitForUnitStopped on bus. The wait ends at timeout
// or when ctx ends, whichever is first; with timeout 0 it still lists the units once.
func waitForUnitsAtTarget(ctx context.Context, bus *unitBus, unitNames []string, target string, timeout time.Duration) (res UnitWait, err error) {
	startMono, _ := monotonicNow()
	deadline := time.Now().Add(timeout)
	st := &busStats{}
	defer func() { res.DBusCalls, res.DBusMaxCall = st.calls, st.max }()

	release := bus.hold()
	defer release()
	signals := unitWaitSignals.Load()
	var w *unitWatch
	var notify <-chan struct{}
	if signals {
		// Before the first query: no stop can fall between the two.
		w = bus.watch(unitNames)
		defer w.close()
		notify = w.notify
	}

	res = UnitWait{Outcome: UnitWaitGone, Released: true, DetectedBy: DetectedInitial}
	pending := map[string]string{} // units active at the target -> last state
	other := map[string]bool{}     // active units serving another path
	stopped := func(name, by string) {
		delete(pending, name)
		res.Outcome, res.DetectedBy = UnitWaitStopped, by
	}
	recheck, retry := unitRecheckMin, unitRetryMin
	answered := false
	for {
		q, qErr := bus.listUnits(ctx, st, unitNames)
		switch {
		case qErr == nil:
			answered, retry = true, unitRetryMin
			for name := range pending {
				if u, ok := q.units[name]; !ok || !unitStateActive(u.ActiveState) {
					glog.Infof("Unit %s stopped (state %q)", name, u.ActiveState)
					stopped(name, DetectedPoll)
				}
			}
			for _, name := range unitNames {
				u, ok := q.units[name]
				if !ok || !unitStateActive(u.ActiveState) {
					continue
				}
				if other[name] {
					continue
				}
				if _, known := pending[name]; known {
					pending[name] = u.ActiveState
					continue
				}
				res.Mounter = unitMounterType(name)
				unitTarget, tErr := bus.execStartTarget(ctx, st, name)
				if tErr != nil {
					glog.Warningf("Unable to read ExecStart of %s, waiting for it: %v", name, tErr)
				}
				if unitTarget != "" && unitTarget != target {
					glog.Infof("Unit %s serves %s, not %s: left for NodeUnstageVolume", name, unitTarget, target)
					other[name] = true
					res.Released = false
					if res.Outcome == UnitWaitGone {
						res.Outcome, res.DetectedBy = UnitWaitOtherTarget, ""
					}
					continue
				}
				pending[name] = u.ActiveState
			}
		case errors.Is(qErr, errNoSystemd) && !answered:
			return UnitWait{Outcome: UnitWaitNoSystemd, Released: true}, nil
		default:
			// Not an answer: the units may still be active.
			glog.Warningf("Failed to list units %v: %v", unitNames, qErr)
		}
		if answered && len(pending) == 0 {
			return res, nil
		}

		// Wait for a stop signal, the next query or the deadline.
		delay := unitPollInterval
		switch {
		case qErr != nil:
			delay, retry = retry, min(2*retry, unitRetryMax)
		case signals:
			delay, recheck = jitter(recheck), min(recheck*3/2, unitRecheckMax)
		}
		left := time.Until(deadline)
		if left <= 0 {
			return UnitWait{Outcome: UnitWaitTimeout, Mounter: res.Mounter}, timeoutError(timeout, pending, qErr)
		}
		timer := time.NewTimer(min(delay, left))
	wait:
		for {
			select {
			case <-notify:
				for name := range pending {
					if s, ok := w.stopped(name, q); ok {
						glog.Infof("Unit %s stopped (%s)", name, s.by)
						stopped(name, s.by)
						res.Phases = stopPhases(startMono, s)
					}
				}
				if qErr == nil && len(pending) == 0 {
					timer.Stop()
					return res, nil
				}
			case <-q.lost:
				// The signals went with the connection: ask again.
				q.lost = nil
				timer.Reset(min(unitRetryMin, left))
			case <-timer.C:
				break wait
			case <-ctx.Done():
				timer.Stop()
				return UnitWait{Outcome: UnitWaitTimeout, Mounter: res.Mounter}, ctx.Err()
			}
		}
	}
}

// timeoutError reports a unit still active at the deadline or, when none was
// seen, the last failed query.
func timeoutError(timeout time.Duration, pending map[string]string, lastErr error) error {
	for name, state := range pending {
		return fmt.Errorf("timeout after %v waiting for %s to stop (state %q)", timeout, name, state)
	}
	return fmt.Errorf("timeout after %v waiting for systemd to list the mounter units: %v", timeout, lastErr)
}

// stopPhases splits the wait by the unit's timestamps, or returns nil when the
// stop signal carried none or the clock can't be read.
func stopPhases(startMono uint64, s unitStop) *UnitStopPhases {
	now, ok := monotonicNow()
	if !ok || s.execMainExit == 0 || s.inactiveEnter == 0 {
		return nil
	}
	usec := func(from, to uint64) time.Duration {
		if to <= from {
			return 0
		}
		return time.Duration(to-from) * time.Microsecond
	}
	return &UnitStopPhases{
		MounterExit: usec(startMono, s.execMainExit),
		StopPost:    usec(s.execMainExit, s.inactiveEnter),
		Detect:      usec(s.inactiveEnter, now),
	}
}

// jitter returns d changed by up to 20% either way, so that waiters that
// started together don't query together.
func jitter(d time.Duration) time.Duration {
	return d - d/5 + time.Duration(rand.Int63n(int64(2*d/5)+1))
}

// unitStateActive reports whether a unit in state still runs its mounter.
func unitStateActive(state string) bool {
	return state != "" && state != "inactive" && state != "failed"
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
