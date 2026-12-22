package telemetry

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var requestDurationBuckets = []float64{0.005, 0.015, 0.05, 0.15, 0.5, 1.5, 5.0}

// Metrics holds the Prometheus collectors exposed by the RiftPlane gateway.
type Metrics struct {
	Registry        *prometheus.Registry
	RequestsTotal   *prometheus.CounterVec
	RequestDuration prometheus.Histogram
	AIMDLimit       prometheus.Gauge
	AIMDInflight    prometheus.Gauge
	AIMDRTTGradient prometheus.Gauge
	AIMDShedTotal   *prometheus.CounterVec
}

// NewMetrics registers all gateway RED and AIMD metrics on reg (or a new registry if nil).
func NewMetrics(reg *prometheus.Registry) *Metrics {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	m := &Metrics{
		Registry: reg,
		// Canonical code label values:
		//   HTTP: "202", "400", "429", "500"
		//   gRPC: "OK", "InvalidArgument", "ResourceExhausted", "Canceled", "Internal"
		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "riftplane_gateway_requests_total",
			Help: "Total gateway ingestion requests.",
		}, []string{"tenant", "lane", "code"}),
		RequestDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "riftplane_gateway_request_duration_seconds",
			Help:    "Gateway ingestion request duration in seconds.",
			Buckets: requestDurationBuckets,
		}),
		AIMDLimit: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "riftplane_aimd_limit",
			Help: "Current AIMD concurrency limit.",
		}),
		AIMDInflight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "riftplane_aimd_inflight",
			Help: "Current in-flight requests tracked by AIMD.",
		}),
		AIMDRTTGradient: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "riftplane_aimd_rtt_gradient",
			Help: "Current AIMD RTT gradient (rtt_min / rtt_curr).",
		}),
		AIMDShedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "riftplane_aimd_shed_total",
			Help: "Total requests shed by the AIMD limiter.",
		}, []string{"tenant", "reason"}),
	}
	reg.MustRegister(
		m.RequestsTotal,
		m.RequestDuration,
		m.AIMDLimit,
		m.AIMDInflight,
		m.AIMDRTTGradient,
		m.AIMDShedTotal,
	)
	return m
}

// RecordRequest increments the request counter and observes duration.
func (m *Metrics) RecordRequest(tenant, lane, code string, dur time.Duration) {
	m.RequestsTotal.WithLabelValues(tenant, lane, code).Inc()
	m.RequestDuration.Observe(dur.Seconds())
}

// RecordShed increments the AIMD shed counter.
func (m *Metrics) RecordShed(tenant, reason string) {
	m.AIMDShedTotal.WithLabelValues(tenant, reason).Inc()
}

// SetAIMDStats updates the AIMD gauge values.
func (m *Metrics) SetAIMDStats(limit, inflight int, gradient float64) {
	m.AIMDLimit.Set(float64(limit))
	m.AIMDInflight.Set(float64(inflight))
	m.AIMDRTTGradient.Set(gradient)
}

// Handler returns an HTTP handler serving this registry in Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
