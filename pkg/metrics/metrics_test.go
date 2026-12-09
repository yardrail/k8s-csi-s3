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
