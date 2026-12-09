package metrics

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/expfmt"
)

func TestMetricsLabels(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	done := m.Start(OpUnpublish)
	m.ObserveOperation(OpUnpublish, "", ResultSuccess, 2*time.Second)
	m.ObserveUnitWait("gcsfuse", "stopped", 1500*time.Millisecond)
	if got := testutil.ToFloat64(m.InFlight(OpUnpublish)); got != 1 {
		t.Errorf("in flight = %v, want 1", got)
	}
	done()

	want := `
# HELP csi_s3_node_operations_in_flight Node plugin volume operations currently in progress.
# TYPE csi_s3_node_operations_in_flight gauge
csi_s3_node_operations_in_flight{operation="unpublish"} 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "csi_s3_node_operations_in_flight"); err != nil {
		t.Error(err)
	}
	for name, labels := range map[string]string{
		"csi_s3_node_operation_duration_seconds": `mounter="unknown",operation="unpublish",result="success"`,
		"csi_s3_unpublish_unit_wait_seconds":     `mounter="gcsfuse",result="stopped"`,
	} {
		if n := testutil.CollectAndCount(reg, name); n != 1 {
			t.Errorf("%s series = %d, want 1", name, n)
		}
		out, err := testutil.CollectAndFormat(reg, expfmt.TypeTextPlain, name)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(out), name+"_count{"+labels+"} 1") {
			t.Errorf("%s: no count for {%s} in\n%s", name, labels, out)
		}
	}
}

func TestSystemdMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	if got := testutil.ToFloat64(m.systemdRedials); got != 0 {
		t.Errorf("reconnects = %v, want 0", got)
	}
	if err := testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP csi_s3_systemd_reconnects_total Connections to systemd made again after systemd closed the previous one.
# TYPE csi_s3_systemd_reconnects_total counter
csi_s3_systemd_reconnects_total 0
`), "csi_s3_systemd_reconnects_total"); err != nil {
		t.Errorf("reconnects not exported at 0: %v", err)
	}

	m.ObserveUnitStopPhase("gcsfuse", PhaseDetect, 3*time.Millisecond)
	m.ObserveSystemdCall("list_units", 2*time.Millisecond)
	m.IncUnitWaitDetected("signal")
	m.IncSystemdReconnect()

	for name, series := range map[string]string{
		"csi_s3_unit_stop_phase_seconds":       `csi_s3_unit_stop_phase_seconds_count{mounter="gcsfuse",phase="detect"} 1`,
		"csi_s3_systemd_call_duration_seconds": `csi_s3_systemd_call_duration_seconds_count{call="list_units"} 1`,
		"csi_s3_unit_wait_detected_total":      `csi_s3_unit_wait_detected_total{by="signal"} 1`,
		"csi_s3_systemd_reconnects_total":      `csi_s3_systemd_reconnects_total 1`,
	} {
		out, err := testutil.CollectAndFormat(reg, expfmt.TypeTextPlain, name)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(out), series) {
			t.Errorf("%s: no %s in\n%s", name, series, out)
		}
	}
}
