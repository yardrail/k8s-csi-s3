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

// Phases of a signalled unit stop, the "phase" label of the stop phase histogram.
const (
	// PhaseMounterExit: from the start of the wait (right after the unmount)
	// until the mounter process exited, i.e. its flush.
	PhaseMounterExit = "mounter_exit"
	// PhaseStopPost: from the mounter's exit until the unit was inactive.
	PhaseStopPost = "stop_post"
	// PhaseDetect: from then until the plugin saw the unit stopped.
	PhaseDetect = "detect"
)

// MounterUnknown labels an operation whose mounter can't be told, e.g. an
// unpublish that found no mounter unit.
const MounterUnknown = "unknown"

// durationBuckets spans 50 ms to 10 min (the default UNPUBLISH_TIMEOUT), finer
// where mounts and flushes usually land (a few seconds to a minute).
var durationBuckets = []float64{
	0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 7.5, 10, 15, 20, 30, 45, 60, 90, 120, 180, 300, 600,
}

// phaseBuckets spans 5 ms to 10 min: detection lags are short, flushes long.
var phaseBuckets = []float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600,
}

// callBuckets spans 1 ms to 30 s (the call timeout).
var callBuckets = []float64{
	0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30,
}

// Metrics is the set of node plugin metrics.
type Metrics struct {
	opDuration     *prometheus.HistogramVec
	unitWait       *prometheus.HistogramVec
	inFlight       *prometheus.GaugeVec
	unitStopPhase  *prometheus.HistogramVec
	systemdCall    *prometheus.HistogramVec
	unitDetected   *prometheus.CounterVec
	systemdRedials prometheus.Counter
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
		unitStopPhase: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "csi_s3_unit_stop_phase_seconds",
			Help: "Split of a mounter unit stop signalled by systemd: mounter_exit (unmount to mounter exit, " +
				"the flush), stop_post (to unit inactive) and detect (to the plugin seeing it).",
			Buckets: phaseBuckets,
		}, []string{"mounter", "phase"}),
		systemdCall: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "csi_s3_systemd_call_duration_seconds",
			Help:    "Duration of the node plugin's D-Bus calls to systemd, failed ones included, and of connecting.",
			Buckets: callBuckets,
		}, []string{"call"}),
		unitDetected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "csi_s3_unit_wait_detected_total",
			Help: "Unit waits that ended with no mounter unit active, by how that was seen: " +
				"initial (first query), signal, removed (UnitRemoved signal) or poll (a later query).",
		}, []string{"by"}),
		systemdRedials: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "csi_s3_systemd_reconnects_total",
			Help: "Connections to systemd made again after systemd closed the previous one.",
		}),
	}
	reg.MustRegister(m.opDuration, m.unitWait, m.inFlight, m.unitStopPhase, m.systemdCall, m.unitDetected, m.systemdRedials)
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

// ObserveUnitStopPhase records one phase of a signalled unit stop.
func (m *Metrics) ObserveUnitStopPhase(mounter, phase string, d time.Duration) {
	m.unitStopPhase.WithLabelValues(mounterLabel(mounter), phase).Observe(d.Seconds())
}

// IncUnitWaitDetected counts a unit wait that ended as seen by by.
func (m *Metrics) IncUnitWaitDetected(by string) {
	m.unitDetected.WithLabelValues(by).Inc()
}

// ObserveSystemdCall records one call to systemd (or the dial, call "dial").
func (m *Metrics) ObserveSystemdCall(call string, d time.Duration) {
	m.systemdCall.WithLabelValues(call).Observe(d.Seconds())
}

// IncSystemdReconnect counts a connection to systemd made after systemd closed the last one.
func (m *Metrics) IncSystemdReconnect() {
	m.systemdRedials.Inc()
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
