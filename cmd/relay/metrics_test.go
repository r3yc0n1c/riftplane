package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/r3yc0n1c/riftplane/internal/outbox"
)

func TestMetricsEndpointExposesAllFamilies(t *testing.T) {
	metrics := outbox.NewRelayMetrics(nil)
	// Touch CounterVecs so Prometheus emits their HELP/TYPE/sample lines on scrape.
	metrics.PublishedTotal.WithLabelValues(outbox.TopicIngestedFast).Inc()
	metrics.PublishErrorsTotal.WithLabelValues(outbox.TopicIngestedFast).Inc()
	metrics.BatchDuration.Observe(0.01)

	mux := newMux(nil, nil, metrics)
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rec.Code)
	}
	body := rec.Body.String()
	want := []string{
		"riftplane_outbox_published_total",
		"riftplane_outbox_publish_errors_total",
		"riftplane_outbox_unpublished_count",
		"riftplane_outbox_oldest_unpublished_age_seconds",
		"riftplane_outbox_batch_duration_seconds",
	}
	for _, name := range want {
		if !strings.Contains(body, name) {
			t.Errorf("missing metric family %q in /metrics response", name)
		}
	}
}
