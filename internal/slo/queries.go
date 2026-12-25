package slo

import "fmt"

// QueryBuilder constructs PromQL queries using verified RiftPlane metric names.
type QueryBuilder struct{}

// NewQueryBuilder returns a QueryBuilder.
func NewQueryBuilder() QueryBuilder {
	return QueryBuilder{}
}

// ErrorRatioQuery returns the availability error ratio over window W.
// Explicitly excludes 429/ResourceExhausted/RESOURCE_EXHAUSTED load sheds,
// NEEDS_REVIEW business validation mismatches, and POISON_PILL quarantines.
// Uses `> 0` on the denominator so zero traffic yields an empty vector instead of NaN/Inf.
func (QueryBuilder) ErrorRatioQuery(window string) string {
	return fmt.Sprintf(
		"# excludes 429/RESOURCE_EXHAUSTED, NEEDS_REVIEW, POISON_PILL\n"+
			"((sum(rate(riftplane_gateway_requests_total{code=~\"5..|Internal\"}[%s])) or vector(0)) + "+
			"(sum(rate(riftplane_outbox_publish_errors_total[%s])) or vector(0)) + "+
			"(sum(rate(riftplane_worker_dlq_total{failure_class=\"TRANSIENT_EXHAUSTED\",failure_class!=\"POISON_PILL\"}[%s])) or vector(0))) / "+
			"(sum(rate(riftplane_gateway_requests_total{code!~\"429|ResourceExhausted|RESOURCE_EXHAUSTED\"}[%s])) > 0)",
		window, window, window, window,
	)
}

// SampleCountQuery returns total eligible non-429 gateway requests over window W.
func (QueryBuilder) SampleCountQuery(window string) string {
	return fmt.Sprintf(
		"sum(increase(riftplane_gateway_requests_total{code!~\"429|ResourceExhausted|RESOURCE_EXHAUSTED\"}[%s]))",
		window,
	)
}

// FastLaneP99Query returns the p99 gateway request duration in milliseconds over window W.
func (QueryBuilder) FastLaneP99Query(window string) string {
	return fmt.Sprintf(
		"histogram_quantile(0.99, sum(rate(riftplane_gateway_request_duration_seconds_bucket[%s])) by (le)) * 1000",
		window,
	)
}

// TenantTrafficShareQuery returns each tenant's fraction of eligible ingress requests over window W.
func (QueryBuilder) TenantTrafficShareQuery(window string) string {
	return fmt.Sprintf(
		"sum by (tenant) (rate(riftplane_gateway_requests_total{code!~\"429|ResourceExhausted|RESOURCE_EXHAUSTED\"}[%s])) / "+
			"ignoring(tenant) group_left() (sum(rate(riftplane_gateway_requests_total{code!~\"429|ResourceExhausted|RESOURCE_EXHAUSTED\"}[%s])) > 0)",
		window, window,
	)
}
