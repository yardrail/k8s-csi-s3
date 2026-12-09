package driver

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/expfmt"
	"k8s.io/mount-utils"

	"github.com/yandex-cloud/k8s-csi-s3/pkg/metrics"
	"github.com/yandex-cloud/k8s-csi-s3/pkg/mounter"
)

// fakeClock advances by step on every reading.
type fakeClock struct {
	t    time.Time
	step time.Duration
}

func (c *fakeClock) now() time.Time {
	c.t = c.t.Add(c.step)
	return c.t
}

func newTestNodeServer(t *testing.T) (*nodeServer, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	clock := &fakeClock{t: time.Unix(0, 0), step: time.Second}
	return &nodeServer{metrics: metrics.New(reg), now: clock.now}, reg
}

// stubUnpublish replaces the host seams NodeUnpublishVolume uses.
func stubUnpublish(t *testing.T, m mount.Interface, res mounter.UnitWait, waitErr error) (released *[]string) {
	t.Helper()
	oldMount, oldWait, oldRelease := newMountInterface, waitForUnitStopped, releaseVolume
	t.Cleanup(func() { newMountInterface, waitForUnitStopped, releaseVolume = oldMount, oldWait, oldRelease })
	var rel []string
	newMountInterface = func() mount.Interface { return m }
	waitForUnitStopped = func(string, string, time.Duration) (mounter.UnitWait, error) { return res, waitErr }
	releaseVolume = func(id string) { rel = append(rel, id) }
	return &rel
}

func TestOpTraceRecordsStepsAndMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	clock := &fakeClock{t: time.Unix(0, 0), step: time.Second}

	tr := newOpTrace(m, clock.now, "NodeStageVolume", metrics.OpStage, "vol", "/staging")
	if got := testutil.ToFloat64(m.InFlight(metrics.OpStage)); got != 1 {
		t.Fatalf("in flight = %v, want 1", got)
	}
	_ = tr.step("check_mount", func() error { return nil })
	_ = tr.step("mount", func() error { return errors.New("boom") })
	tr.mounter = "geesefs"
	tr.finish(errors.New("boom"))

	if got := testutil.ToFloat64(m.InFlight(metrics.OpStage)); got != 0 {
		t.Errorf("in flight after finish = %v, want 0", got)
	}
	if d := tr.stepDuration("mount"); d != time.Second {
		t.Errorf("mount step = %v, want 1s", d)
	}
	// The start reading, 2 per step, then finish: total spans 5 ticks.
	if n := testutil.CollectAndCount(reg, "csi_s3_node_operation_duration_seconds"); n != 1 {
		t.Fatalf("operation series = %d, want 1", n)
	}
	assertHistogram(t, reg, "csi_s3_node_operation_duration_seconds",
		map[string]string{"operation": "stage", "mounter": "geesefs", "result": "error"}, 1, 5)
}

func TestNodeUnpublishVolumeMetrics(t *testing.T) {
	timeoutErr := errors.New("timeout after 10m0s waiting for gcsfuse-vol.service to stop")
	tests := []struct {
		name         string
		m            *stubMounter
		res          mounter.UnitWait
		waitErr      error
		wantResult   string
		wantMounter  string
		wantWait     string // unit wait result label; "" when not waited
		wantReleased bool
	}{
		{
			name:       "unit waited for until stopped",
			m:          &stubMounter{notMnt: false},
			res:        mounter.UnitWait{Outcome: mounter.UnitWaitStopped, Mounter: "gcsfuse", Released: true},
			wantResult: "success", wantMounter: "gcsfuse", wantWait: "stopped", wantReleased: true,
		},
		{
			name:       "unit already gone",
			m:          &stubMounter{notMnt: true},
			res:        mounter.UnitWait{Outcome: mounter.UnitWaitGone, Released: true},
			wantResult: "success", wantMounter: "unknown", wantWait: "gone", wantReleased: true,
		},
		{
			name:       "PV bind mount: unit left for unstage",
			m:          &stubMounter{notMnt: false},
			res:        mounter.UnitWait{Outcome: mounter.UnitWaitOtherTarget, Mounter: "geesefs"},
			wantResult: "success", wantMounter: "geesefs", wantWait: "other_target",
		},
		{
			name:       "unit timed out",
			m:          &stubMounter{notMnt: false},
			res:        mounter.UnitWait{Outcome: mounter.UnitWaitTimeout, Mounter: "gcsfuse"},
			waitErr:    timeoutErr,
			wantResult: "error", wantMounter: "gcsfuse", wantWait: "timeout",
		},
		{
			name:       "unmount fails: no wait",
			m:          &stubMounter{notMnt: false, unmountErr: errors.New("busy")},
			wantResult: "error", wantMounter: "unknown",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			released := stubUnpublish(t, tt.m, tt.res, tt.waitErr)
			ns, reg := newTestNodeServer(t)

			_, err := ns.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
				VolumeId: "vol", TargetPath: "/pods/x/volumes/out",
			})
			if (err != nil) != (tt.wantResult == "error") {
				t.Fatalf("err = %v, want result %s", err, tt.wantResult)
			}
			if got := len(*released) > 0; got != tt.wantReleased {
				t.Errorf("released = %v, want %v", *released, tt.wantReleased)
			}
			assertHistogram(t, reg, "csi_s3_node_operation_duration_seconds",
				map[string]string{"operation": "unpublish", "mounter": tt.wantMounter, "result": tt.wantResult}, 1, -1)
			if tt.wantWait == "" {
				if n := testutil.CollectAndCount(reg, "csi_s3_unpublish_unit_wait_seconds"); n != 0 {
					t.Errorf("unit wait series = %d, want 0", n)
				}
				return
			}
			// The fake clock ticks 1s per reading: the wait step spans one tick.
			assertHistogram(t, reg, "csi_s3_unpublish_unit_wait_seconds",
				map[string]string{"mounter": tt.wantMounter, "result": tt.wantWait}, 1, 1)
		})
	}
}

func TestNodeUnpublishVolumeInvalidArgument(t *testing.T) {
	ns, reg := newTestNodeServer(t)
	if _, err := ns.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: "vol"}); err == nil {
		t.Fatal("want error for a missing target path")
	}
	assertHistogram(t, reg, "csi_s3_node_operation_duration_seconds",
		map[string]string{"operation": "unpublish", "mounter": "unknown", "result": "error"}, 1, -1)
}

// assertHistogram checks the histogram series with exactly labels has count
// observations summing to sum seconds (sum < 0: not checked).
func assertHistogram(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string, count uint64, sum float64) {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var seen []string
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			got := map[string]string{}
			var parts []string
			for _, lp := range m.GetLabel() {
				got[lp.GetName()] = lp.GetValue()
				parts = append(parts, lp.GetName()+"="+lp.GetValue())
			}
			seen = append(seen, strings.Join(parts, ","))
			if !sameLabels(got, labels) {
				continue
			}
			h := m.GetHistogram()
			if h.GetSampleCount() != count {
				t.Errorf("%s%v count = %d, want %d", name, labels, h.GetSampleCount(), count)
			}
			if sum >= 0 && h.GetSampleSum() != sum {
				t.Errorf("%s%v sum = %v, want %v", name, labels, h.GetSampleSum(), sum)
			}
			return
		}
	}
	t.Errorf("no %s series with labels %v; have %v", name, labels, seen)
}

func sameLabels(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func TestVolumeMounterType(t *testing.T) {
	for in, want := range map[string]string{"": "geesefs", "gcsfuse": "gcsfuse", "s3fs": "s3fs", "rclone": "rclone", "bogus": "geesefs"} {
		if got := volumeMounterType(map[string]string{mounter.TypeKey: in}); got != want {
			t.Errorf("volumeMounterType(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestOpTraceWaitForUnit(t *testing.T) {
	tests := []struct {
		name       string
		res        mounter.UnitWait
		err        error
		wantFields []string
		noFields   []string
		wantBy     string // detected counter label; "" for none
		wantPhases map[string]float64
	}{
		{
			name: "signalled stop",
			res: mounter.UnitWait{Outcome: mounter.UnitWaitStopped, Mounter: "gcsfuse", Released: true,
				DetectedBy: mounter.DetectedSignal, DBusCalls: 2, DBusMaxCall: 4 * time.Millisecond,
				Phases: &mounter.UnitStopPhases{MounterExit: 1500 * time.Millisecond, StopPost: 20 * time.Millisecond, Detect: 3 * time.Millisecond}},
			wantFields: []string{"unit_wait=stopped", "released=true", "detected_by=signal", "dbus_calls=2", "dbus_max=0.004s",
				"mounter_exit=1.500s", "stop_post=0.020s", "detect_lag=0.003s"},
			wantBy:     "signal",
			wantPhases: map[string]float64{metrics.PhaseMounterExit: 1.5, metrics.PhaseStopPost: 0.02, metrics.PhaseDetect: 0.003},
		},
		{
			name:       "gone",
			res:        mounter.UnitWait{Outcome: mounter.UnitWaitGone, Released: true, DetectedBy: mounter.DetectedInitial, DBusCalls: 1},
			wantFields: []string{"unit_wait=gone", "detected_by=initial", "dbus_calls=1"},
			noFields:   []string{"mounter_exit=", "stop_post=", "detect_lag="},
			wantBy:     "initial",
		},
		{
			name:       "timeout",
			res:        mounter.UnitWait{Outcome: mounter.UnitWaitTimeout, Mounter: "gcsfuse", DBusCalls: 30},
			err:        errors.New("timeout after 10m0s waiting for gcsfuse-vol.service to stop"),
			wantFields: []string{"unit_wait=timeout", "released=false", "dbus_calls=30"},
			noFields:   []string{"detected_by=", "mounter_exit="},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			old := waitForUnitStopped
			t.Cleanup(func() { waitForUnitStopped = old })
			waitForUnitStopped = func(string, string, time.Duration) (mounter.UnitWait, error) { return tt.res, tt.err }
			reg := prometheus.NewRegistry()
			clock := &fakeClock{t: time.Unix(0, 0), step: time.Second}
			tr := newOpTrace(metrics.New(reg), clock.now, "NodeUnpublishVolume", metrics.OpUnpublish, "vol", "/t")

			if _, err := tr.waitForUnit("vol", "/t", time.Minute); err != tt.err {
				t.Fatalf("err = %v", err)
			}
			fields := strings.Join(tr.fields, " ")
			for _, f := range tt.wantFields {
				if !strings.Contains(" "+fields+" ", " "+f+" ") {
					t.Errorf("no %s in %q", f, fields)
				}
			}
			for _, f := range tt.noFields {
				if strings.Contains(fields, f) {
					t.Errorf("%s in %q", f, fields)
				}
			}
			if n := testutil.CollectAndCount(reg, "csi_s3_unit_wait_detected_total"); tt.wantBy == "" && n != 0 || tt.wantBy != "" && n != 1 {
				t.Errorf("detected series = %d", n)
			}
			if tt.wantBy != "" {
				out, err := testutil.CollectAndFormat(reg, expfmt.TypeTextPlain, "csi_s3_unit_wait_detected_total")
				if err != nil || !strings.Contains(string(out), `csi_s3_unit_wait_detected_total{by="`+tt.wantBy+`"} 1`) {
					t.Errorf("detected counter:\n%s (%v)", out, err)
				}
			}
			if n := testutil.CollectAndCount(reg, "csi_s3_unit_stop_phase_seconds"); n != len(tt.wantPhases) {
				t.Errorf("phase series = %d, want %d", n, len(tt.wantPhases))
			}
			for phase, sum := range tt.wantPhases {
				assertHistogram(t, reg, "csi_s3_unit_stop_phase_seconds", map[string]string{"mounter": "gcsfuse", "phase": phase}, 1, sum)
			}
		})
	}
}
