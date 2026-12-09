//go:build systemd_integration && linux

// These tests start transient units on the host's systemd. Run them as root
// where systemd is PID 1, e.g. in a throwaway kind node container; see
// test/kind/README.md:
//
//	GOOS=linux CGO_ENABLED=0 go test -c -tags systemd_integration -o unitbus.test ./pkg/mounter
//	docker cp unitbus.test <node>:/unitbus.test
//	docker exec <node> /unitbus.test -test.run 'TestSystemdIntegration' -test.v -bench.units 200
package mounter

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	systemd "github.com/coreos/go-systemd/v22/dbus"
	dbus "github.com/godbus/dbus/v5"
)

var (
	benchUnits = flag.Int("bench.units", 100, "units stopped together in the benchmark")
	benchFlush = flag.Duration("bench.flush", 2*time.Second, "how long each unit takes to exit after its stop is requested")
)

func itProps(target string, flush time.Duration) []systemd.Property {
	// The process plays a mounter: on SIGTERM it "flushes" for a while and
	// exits. The last argument is the mount target, as in a real unit.
	script := fmt.Sprintf(`trap 'sleep %g; exit 0' TERM; sleep 100000 & wait`, flush.Seconds())
	return []systemd.Property{
		systemd.PropExecStart([]string{"/bin/sh", "-c", script, "sh", target}, false),
		{Name: "CollectMode", Value: dbus.MakeVariant("inactive-or-failed")},
		{Name: "KillMode", Value: dbus.MakeVariant("mixed")},
	}
}

func itKill(t testing.TB, bus *unitBus, name string) {
	if _, _, _, err := bus.call(context.Background(), nil, "kill_unit", systemdObjectPath, managerIface+".KillUnit", name, "main", int32(15)); err != nil {
		t.Errorf("KillUnit %s: %v", name, err)
	}
}

func itWaitActive(t testing.TB, bus *unitBus, names []string) {
	t.Helper()
	for i := 0; i < 200; i++ {
		q, err := bus.listUnits(context.Background(), nil, names)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, u := range q.units {
			if u.ActiveState == "active" {
				n++
			}
		}
		if n == len(names) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("units did not become active")
}

// itLeftovers returns the loaded units the tests started, which should all
// have been collected (CollectMode=inactive-or-failed).
func itLeftovers(t testing.TB, bus *unitBus) []string {
	t.Helper()
	call, _, _, err := bus.call(context.Background(), nil, callListUnits, systemdObjectPath, managerIface+".ListUnitsByPatterns",
		[]string{}, []string{geesefsUnitPrefix + "it*", gcsfuseUnitPrefix + "it*"})
	if err != nil {
		t.Fatal(err)
	}
	var listed []unitStatus
	if err := call.Store(&listed); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, u := range listed {
		names = append(names, u.Name+" "+u.ActiveState)
	}
	return names
}

// itNoLeftovers fails when units the tests started are still loaded a few
// seconds after they stopped.
func itNoLeftovers(t testing.TB, bus *unitBus) {
	t.Helper()
	var left []string
	for i := 0; i < 50; i++ {
		if left = itLeftovers(t, bus); len(left) == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Errorf("units left over: %v", left)
}

func TestSystemdIntegrationSmoke(t *testing.T) {
	ctx := context.Background()
	bus := newUnitBus(dialSystemd)
	defer bus.hold()()
	const volumeID, target = "it-smoke/1", "/tmp/it-smoke-target"
	names := systemdUnitNames(volumeID)
	name := names[0]

	// A unit that is not loaded: listed as absent, and still absent afterwards
	// (a property read would have loaded a stub).
	for i := 0; i < 2; i++ {
		q, err := bus.listUnits(ctx, nil, names)
		if err != nil {
			t.Fatal(err)
		}
		if len(q.units) != 0 || q.seq == 0 {
			t.Fatalf("listing %d: units = %v, seq = %d", i, q.units, q.seq)
		}
	}
	res, err := waitForUnitsAtTarget(ctx, bus, names, target, time.Minute)
	if err != nil || res.Outcome != UnitWaitGone || res.DBusCalls != 1 {
		t.Fatalf("no unit: res = %+v, err = %v", res, err)
	}

	if err := bus.startTransientUnit(ctx, name, itProps(target, 300*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	itWaitActive(t, bus, []string{name})
	if got, err := bus.execStartTarget(ctx, nil, name); err != nil || got != target {
		t.Fatalf("execStartTarget = %q, %v", got, err)
	}
	if res, err := waitForUnitsAtTarget(ctx, bus, names, "/elsewhere", time.Minute); err != nil || res.Outcome != UnitWaitOtherTarget || res.Released {
		t.Fatalf("other target: res = %+v, err = %v", res, err)
	}
	if res, err := waitForUnitsAtTarget(ctx, bus, names, target, 0); err == nil || res.Outcome != UnitWaitTimeout {
		t.Fatalf("deadline 0: res = %+v, err = %v", res, err)
	}

	go func() {
		time.Sleep(200 * time.Millisecond)
		itKill(t, bus, name)
	}()
	start := time.Now()
	res, err = waitForUnitsAtTarget(ctx, bus, names, target, time.Minute)
	t.Logf("wait = %v, res = %+v, phases = %+v, err = %v", time.Since(start), res, res.Phases, err)
	if err != nil || res.Outcome != UnitWaitStopped || !res.Released {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if res.DetectedBy != DetectedSignal || res.DBusCalls != 2 {
		t.Errorf("detected by %q with %d calls, want signal with 2", res.DetectedBy, res.DBusCalls)
	}
	if p := res.Phases; p == nil || p.MounterExit < 400*time.Millisecond || p.MounterExit > 5*time.Second || p.Detect > 5*time.Second {
		t.Errorf("phases = %+v", p)
	}
	itNoLeftovers(t, bus)
}

// legacyWait is the wait as it was before the shared connection: its own
// go-systemd connection, property reads of both unit names, and a poll.
func legacyWait(unitNames []string, target string, timeout time.Duration) (calls int, err error) {
	conn, err := systemd.New()
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	calls = 1 // AddMatch in New
	deadline := time.Now().Add(timeout)
	for _, name := range unitNames {
		calls++
		props, err := conn.GetUnitProperties(name)
		if err != nil || !unitStateActive(fmt.Sprint(props["ActiveState"])) {
			continue
		}
		calls++
		if tp, err := conn.GetUnitTypeProperties(name, "Service"); err == nil {
			if tgt := execStartTarget(tp["ExecStart"]); tgt != "" && tgt != target {
				continue
			}
		}
		for {
			calls++
			props, err := conn.GetUnitProperties(name)
			if err != nil || !unitStateActive(fmt.Sprint(props["ActiveState"])) {
				break
			}
			if time.Now().After(deadline) {
				return calls, fmt.Errorf("timeout waiting for %s", name)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	return calls, nil
}

func pid1CPU(t testing.TB) time.Duration {
	b, err := os.ReadFile("/proc/1/stat")
	if err != nil {
		t.Fatal(err)
	}
	// Fields after the command, which may hold spaces: utime and stime are the 12th and 13th.
	f := strings.Fields(string(b[strings.LastIndexByte(string(b), ')')+2:]))
	utime, _ := strconv.ParseInt(f[11], 10, 64)
	stime, _ := strconv.ParseInt(f[12], 10, 64)
	return time.Duration(utime+stime) * 10 * time.Millisecond // USER_HZ = 100
}

// TestSystemdIntegrationBenchmark stops -bench.units units together and
// waits for each, the old way (legacy: a go-systemd connection per wait,
// property reads, 500ms poll) and with signals on the shared connection, and
// logs one RESULT line per run.
func TestSystemdIntegrationBenchmark(t *testing.T) {
	for _, mode := range []string{"legacy", "signals", "legacy", "signals"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			k := *benchUnits
			bus := newUnitBus(dialSystemd)
			defer bus.hold()()
			obs := &itObserver{}
			bus.observer = obs
			vols := make([]string, k)
			var first []string
			for i := range vols {
				vols[i] = fmt.Sprintf("it-bench-%s/%d", mode, i)
				name := systemdUnitNames(vols[i])[0]
				first = append(first, name)
				if err := bus.startTransientUnit(ctx, name, itProps("/tmp/it-bench", *benchFlush)); err != nil {
					t.Fatal(err)
				}
			}
			itWaitActive(t, bus, first)
			time.Sleep(time.Second)

			cpu0, t0 := pid1CPU(t), time.Now()
			waits := make([]time.Duration, k)
			calls := make([]int, k)
			var wg sync.WaitGroup
			for i := range vols {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					names := systemdUnitNames(vols[i])
					start := time.Now()
					if mode == "legacy" {
						n, err := legacyWait(names, "/tmp/it-bench", 2*time.Minute)
						if err != nil {
							t.Error(err)
						}
						calls[i] = n
					} else {
						res, err := waitForUnitsAtTarget(ctx, bus, names, "/tmp/it-bench", 2*time.Minute)
						if err != nil || res.Outcome != UnitWaitStopped {
							t.Errorf("res = %+v, err = %v", res, err)
						}
						calls[i] = res.DBusCalls
					}
					waits[i] = time.Since(start)
				}(i)
			}
			time.Sleep(500 * time.Millisecond)
			for _, name := range first {
				itKill(t, bus, name)
			}
			wg.Wait()
			wall, cpu := time.Since(t0), pid1CPU(t)-cpu0
			itNoLeftovers(t, bus)

			sort.Slice(waits, func(i, j int) bool { return waits[i] < waits[j] })
			total := 0
			for _, n := range calls {
				total += n
			}
			obs.mu.Lock()
			dials := obs.dials
			obs.mu.Unlock()
			t.Logf("RESULT mode=%s units=%d flush=%v wall=%v wait_p50=%v wait_p95=%v wait_max=%v dbus_calls_per_wait=%.1f pid1_cpu=%v shared_dials=%d",
				mode, k, *benchFlush, wall.Round(time.Millisecond), waits[k/2].Round(time.Millisecond), waits[k*95/100].Round(time.Millisecond),
				waits[k-1].Round(time.Millisecond), float64(total)/float64(k), cpu, dials)
		})
	}
}

// itObserver counts the dials of the shared connection.
type itObserver struct {
	mu    sync.Mutex
	dials int
}

func (o *itObserver) ObserveSystemdCall(call string, _ time.Duration) {
	if call == callDial {
		o.mu.Lock()
		o.dials++
		o.mu.Unlock()
	}
}

func (*itObserver) IncSystemdReconnect() {}
