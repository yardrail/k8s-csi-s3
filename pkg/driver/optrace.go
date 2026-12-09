package driver

import (
	"fmt"
	"strings"
	"time"

	"github.com/golang/glog"
	"github.com/yandex-cloud/k8s-csi-s3/pkg/metrics"
	"github.com/yandex-cloud/k8s-csi-s3/pkg/mounter"
)

// opTrace times one node operation and its sub-steps. finish logs a one-line
// summary at INFO and records the operation's metrics.
//
// It logs only the volume ID, target path, mounter type and timings: never the
// volume context or secrets, which may hold credentials (mount options, keys).
type opTrace struct {
	method   string // CSI method, e.g. NodeUnpublishVolume
	op       string // metrics operation label
	volumeID string
	target   string
	mounter  string

	metrics *metrics.Metrics
	now     func() time.Time
	start   time.Time
	done    func()
	steps   []stepTiming
	fields  []string // extra key=value pairs for the summary line
}

type stepTiming struct {
	name string
	d    time.Duration
}

func newOpTrace(m *metrics.Metrics, now func() time.Time, method, op, volumeID, target string) *opTrace {
	return &opTrace{
		method:   method,
		op:       op,
		volumeID: volumeID,
		target:   target,
		metrics:  m,
		now:      now,
		start:    now(),
		done:     m.Start(op),
	}
}

// step runs f as the named sub-step and records how long it took.
func (t *opTrace) step(name string, f func() error) error {
	start := t.now()
	err := f()
	d := t.now().Sub(start)
	t.steps = append(t.steps, stepTiming{name: name, d: d})
	if err != nil {
		glog.V(4).Infof("%s volume_id=%s step=%s duration=%s err=%q", t.method, t.volumeID, name, seconds(d), err.Error())
	} else {
		glog.V(4).Infof("%s volume_id=%s step=%s duration=%s", t.method, t.volumeID, name, seconds(d))
	}
	return err
}

// stepDuration returns how long the last step called name took.
func (t *opTrace) stepDuration(name string) time.Duration {
	for i := len(t.steps) - 1; i >= 0; i-- {
		if t.steps[i].name == name {
			return t.steps[i].d
		}
	}
	return 0
}

// set adds a key=value pair to the summary line.
func (t *opTrace) set(key string, value interface{}) {
	t.fields = append(t.fields, fmt.Sprintf("%s=%v", key, value))
}

// waitForUnit runs the wait-for-unit-stopped step and records its outcome: in
// the summary, as the operation's mounter (when known) and in the unit wait
// histogram; how the stop was seen, the D-Bus calls it took and, for a
// signalled stop, its phases, in the summary and the systemd metrics.
func (t *opTrace) waitForUnit(volumeID, path string, timeout time.Duration) (mounter.UnitWait, error) {
	var res mounter.UnitWait
	err := t.step("wait_unit", func() error {
		var err error
		res, err = waitForUnitStopped(volumeID, path, timeout)
		return err
	})
	if res.Mounter != "" {
		t.mounter = res.Mounter
	}
	t.set("unit_wait", res.Outcome)
	t.set("released", res.Released)
	if res.DetectedBy != "" {
		t.set("detected_by", res.DetectedBy)
		t.metrics.IncUnitWaitDetected(res.DetectedBy)
	}
	t.set("dbus_calls", res.DBusCalls)
	t.set("dbus_max", seconds(res.DBusMaxCall))
	if p := res.Phases; p != nil {
		t.set("mounter_exit", seconds(p.MounterExit))
		t.set("stop_post", seconds(p.StopPost))
		t.set("detect_lag", seconds(p.Detect))
		t.metrics.ObserveUnitStopPhase(res.Mounter, metrics.PhaseMounterExit, p.MounterExit)
		t.metrics.ObserveUnitStopPhase(res.Mounter, metrics.PhaseStopPost, p.StopPost)
		t.metrics.ObserveUnitStopPhase(res.Mounter, metrics.PhaseDetect, p.Detect)
	}
	t.metrics.ObserveUnitWait(res.Mounter, string(res.Outcome), t.stepDuration("wait_unit"))
	return res, err
}

// finish logs the summary line and records the operation's duration.
func (t *opTrace) finish(err error) {
	t.done()
	total := t.now().Sub(t.start)
	result := metrics.ResultSuccess
	if err != nil {
		result = metrics.ResultError
	}
	mounterName := t.mounter
	if mounterName == "" {
		mounterName = metrics.MounterUnknown
	}
	t.metrics.ObserveOperation(t.op, mounterName, result, total)

	var b strings.Builder
	fmt.Fprintf(&b, "%s volume_id=%s target=%s mounter=%s result=%s total=%s",
		t.method, t.volumeID, t.target, mounterName, result, seconds(total))
	for _, s := range t.steps {
		fmt.Fprintf(&b, " %s=%s", s.name, seconds(s.d))
	}
	for _, f := range t.fields {
		b.WriteString(" ")
		b.WriteString(f)
	}
	if err != nil {
		fmt.Fprintf(&b, " err=%q", err.Error())
	}
	glog.Info(b.String())
}

func seconds(d time.Duration) string {
	return fmt.Sprintf("%.3fs", d.Seconds())
}
