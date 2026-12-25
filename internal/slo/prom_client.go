package slo

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Sample represents a single instant vector sample returned by Prometheus.
type Sample struct {
	Labels map[string]string
	Value  float64
}

// SampleSet holds the vector samples from a Prometheus instant query.
type SampleSet struct {
	Samples []Sample
}

// Scalar returns the first finite sample value, or (0, false) if empty/NaN/Inf.
func (s SampleSet) Scalar() (float64, bool) {
	if len(s.Samples) == 0 {
		return 0, false
	}
	v := s.Samples[0].Value
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}

// PromClient queries Prometheus at a specific timestamp.
type PromClient interface {
	Query(ctx context.Context, promQL string, ts time.Time) (SampleSet, error)
}

// HTTPPromClient queries the Prometheus HTTP API GET /api/v1/query.
type HTTPPromClient struct {
	baseURL string
	client  *http.Client
}

// NewHTTPPromClient returns an HTTP Prometheus client with the given timeout.
func NewHTTPPromClient(baseURL string, timeout time.Duration) *HTTPPromClient {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &HTTPPromClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Timeout: timeout},
	}
}

type promAPIResponse struct {
	Status    string `json:"status"`
	Error     string `json:"error,omitempty"`
	ErrorType string `json:"errorType,omitempty"`
	Data      struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Value  [2]json.RawMessage `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

// Query executes an instant PromQL query against GET /api/v1/query.
func (c *HTTPPromClient) Query(ctx context.Context, promQL string, ts time.Time) (SampleSet, error) {
	u, err := url.Parse(c.baseURL + "/api/v1/query")
	if err != nil {
		return SampleSet{}, fmt.Errorf("parse prometheus url: %w", err)
	}
	q := u.Query()
	q.Set("query", promQL)
	if !ts.IsZero() {
		q.Set("time", strconv.FormatFloat(float64(ts.UnixNano())/1e9, 'f', 3, 64))
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return SampleSet{}, fmt.Errorf("build prometheus request: %w", err)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return SampleSet{}, fmt.Errorf("query prometheus: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return SampleSet{}, fmt.Errorf("prometheus returned HTTP %d", resp.StatusCode)
	}

	var parsed promAPIResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return SampleSet{}, fmt.Errorf("decode prometheus response: %w", err)
	}
	if parsed.Status != "success" {
		return SampleSet{}, fmt.Errorf("prometheus query error (%s): %s", parsed.ErrorType, parsed.Error)
	}

	samples := make([]Sample, 0, len(parsed.Data.Result))
	for _, r := range parsed.Data.Result {
		var valStr string
		if err := json.Unmarshal(r.Value[1], &valStr); err != nil {
			return SampleSet{}, fmt.Errorf("decode sample value: %w", err)
		}
		val, err := strconv.ParseFloat(valStr, 64)
		if err != nil {
			return SampleSet{}, fmt.Errorf("parse sample float %q: %w", valStr, err)
		}
		samples = append(samples, Sample{Labels: r.Metric, Value: val})
	}
	return SampleSet{Samples: samples}, nil
}
