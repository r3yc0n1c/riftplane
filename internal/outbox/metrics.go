package outbox

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var batchDurationBuckets = []float64{0.005, 0.015, 0.05, 0.15, 0.5, 1.5, 5.0}

// RelayMetrics holds the Prometheus collectors exposed by cmd/relay.
type RelayMetrics struct {
	Registry             *prometheus.Registry
	PublishedTotal       *prometheus.CounterVec
	PublishErrorsTotal   *prometheus.CounterVec
	UnpublishedCount     prometheus.Gauge
	OldestUnpublishedAge prometheus.Gauge
	BatchDuration        prometheus.Histogram
}

// NewRelayMetrics registers all relay outbox metrics on reg (or a new registry if nil).
func NewRelayMetrics(reg *prometheus.Registry) *RelayMetrics {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	m := &RelayMetrics{
		Registry: reg,
		PublishedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "riftplane_outbox_published_total",
			Help: "Total outbox events published to Redpanda.",
		}, []string{"topic"}),
		PublishErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "riftplane_outbox_publish_errors_total",
			Help: "Total outbox event publish failures.",
		}, []string{"topic"}),
		UnpublishedCount: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "riftplane_outbox_unpublished_count",
			Help: "Current number of unpublished outbox rows.",
		}),
		OldestUnpublishedAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "riftplane_outbox_oldest_unpublished_age_seconds",
			Help: "Age in seconds of the oldest unpublished outbox row (0 when empty).",
		}),
		BatchDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "riftplane_outbox_batch_duration_seconds",
			Help:    "Outbox relay batch publish duration in seconds.",
			Buckets: batchDurationBuckets,
		}),
	}
	reg.MustRegister(
		m.PublishedTotal,
		m.PublishErrorsTotal,
		m.UnpublishedCount,
		m.OldestUnpublishedAge,
		m.BatchDuration,
	)
	return m
}

// Handler returns an HTTP handler serving this registry in Prometheus exposition format.
func (m *RelayMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
