// Package metrics holds the node plugin's Prometheus metrics and the opt-in
// HTTP listener that serves them.
package metrics

import (
	"net/http"
	"time"

	"github.com/golang/glog"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Operation names, the "operation" label.
const (
	OpPublish   = "publish"
	OpUnpublish = "unpublish"
	OpStage     = "stage"
	OpUnstage   = "unstage"
)

// Result values of the "result" label of the operation histogram.
const (
	ResultSuccess = "success"
	ResultError   = "error"
)

// MounterUnknown labels an operation whose mounter can't be told, e.g. an
// unpublish that found no mounter unit.
const MounterUnknown = "unknown"

// durationBuckets spans 50 ms to 10 min (the default UNPUBLISH_TIMEOUT), finer
// where mounts and flushes usually land (a few seconds to a minute).
var durationBuckets = []float64{
	0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 7.5, 10, 15, 20, 30, 45, 60, 90, 120, 180, 300, 600,
}

// Metrics is the set of node plugin metrics.
type Metrics struct {
	opDuration *prometheus.HistogramVec
	unitWait   *prometheus.HistogramVec
	inFlight   *prometheus.GaugeVec
}

// New creates the metrics and registers them with reg.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		opDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "csi_s3_node_operation_duration_seconds",
			Help:    "Duration of node plugin volume operations (NodePublish/Unpublish/Stage/UnstageVolume).",
			Buckets: durationBuckets,
		}, []string{"operation", "mounter", "result"}),
		unitWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "csi_s3_unpublish_unit_wait_seconds",
			Help: "Time NodeUnpublishVolume/NodeUnstageVolume spent waiting for the mounter's systemd unit " +
				"to stop after unmounting (i.e. for the FUSE daemon to flush and exit), by outcome.",
			Buckets: durationBuckets,
		}, []string{"mounter", "result"}),
		inFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "csi_s3_node_operations_in_flight",
			Help: "Node plugin volume operations currently in progress.",
		}, []string{"operation"}),
	}
	reg.MustRegister(m.opDuration, m.unitWait, m.inFlight)
	return m
}

// ObserveOperation records the duration of a finished operation.
func (m *Metrics) ObserveOperation(op, mounter, result string, d time.Duration) {
	m.opDuration.WithLabelValues(op, mounterLabel(mounter), result).Observe(d.Seconds())
}

// ObserveUnitWait records the time spent waiting for a mounter unit to stop.
func (m *Metrics) ObserveUnitWait(mounter, result string, d time.Duration) {
	m.unitWait.WithLabelValues(mounterLabel(mounter), result).Observe(d.Seconds())
}

// Start marks an operation in flight; the returned func marks it done.
func (m *Metrics) Start(op string) (done func()) {
	g := m.InFlight(op)
	g.Inc()
	return g.Dec
}

// InFlight returns the in-flight gauge of op.
func (m *Metrics) InFlight(op string) prometheus.Gauge {
	return m.inFlight.WithLabelValues(op)
}

func mounterLabel(mounter string) string {
	if mounter == "" {
		return MounterUnknown
	}
	return mounter
}

var registry = prometheus.NewRegistry()

// Default is the process-wide metrics instance, served by Serve.
var Default = func() *Metrics {
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return New(registry)
}()

// Serve serves Default's metrics on addr at /metrics. It blocks; run it in a goroutine.
func Serve(addr string) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{Registry: registry}))
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	glog.Infof("Serving metrics on %s/metrics", addr)
	return srv.ListenAndServe()
}
