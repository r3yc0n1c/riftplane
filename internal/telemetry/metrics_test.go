package telemetry

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestMetrics_ExposesAllFamilies(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)

	m.RecordRequest("t1", "fast", "202", 42*time.Millisecond)
	m.RecordShed("t1", "limit")
	m.SetAIMDStats(16, 4, 0.92)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	m.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	want := []string{
		`riftplane_gateway_requests_total{code="202",lane="fast",tenant="t1"} 1`,
		`riftplane_gateway_request_duration_seconds_bucket{le="0.005"}`,
		`riftplane_gateway_request_duration_seconds_bucket{le="0.015"}`,
		`riftplane_gateway_request_duration_seconds_bucket{le="0.05"}`,
		`riftplane_gateway_request_duration_seconds_bucket{le="0.15"}`,
		`riftplane_gateway_request_duration_seconds_bucket{le="0.5"}`,
		`riftplane_gateway_request_duration_seconds_bucket{le="1.5"}`,
		`riftplane_gateway_request_duration_seconds_bucket{le="5"}`,
		`riftplane_gateway_request_duration_seconds_count 1`,
		`riftplane_aimd_limit 16`,
		`riftplane_aimd_inflight 4`,
		`riftplane_aimd_rtt_gradient 0.92`,
		`riftplane_aimd_shed_total{reason="limit",tenant="t1"} 1`,
	}
	for _, line := range want {
		if !strings.Contains(body, line) {
			t.Errorf("missing metric line %q in:\n%s", line, body)
		}
	}
}
