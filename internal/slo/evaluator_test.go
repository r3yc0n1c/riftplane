package slo

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/r3yc0n1c/riftplane/api/v1alpha1"
)

type fakePromClient struct {
	queries []string
	respond func(promQL string) (SampleSet, error)
}

func (f *fakePromClient) Query(_ context.Context, promQL string, _ time.Time) (SampleSet, error) {
	f.queries = append(f.queries, promQL)
	return f.respond(promQL)
}

func defaultTestSpec() v1alpha1.PipelineSLOSpec {
	return v1alpha1.PipelineSLOSpec{
		AvailabilityTarget: "0.995",
		FastLaneP99Ms:      1500,
		BurnRateWindows: v1alpha1.BurnRateWindows{
			Critical: v1alpha1.BurnRateWindow{
				ShortWindow: "5m",
				LongWindow:  "1h",
				BurnRate:    "14.4",
			},
			Warning: v1alpha1.BurnRateWindow{
				ShortWindow: "30m",
				LongWindow:  "6h",
				BurnRate:    "6.0",
			},
		},
		TenantThrottle: v1alpha1.TenantThrottleSpec{
			MinTrafficShare: "0.50",
			MaxInflight:     4,
			MinSamples:      20,
		},
	}
}

func scalar(v float64) SampleSet {
	return SampleSet{Samples: []Sample{{Value: v}}}
}

func TestEvaluate_CriticalBreachBothWindows(t *testing.T) {
	qb := NewQueryBuilder()
	fake := &fakePromClient{
		respond: func(q string) (SampleSet, error) {
			switch q {
			case qb.SampleCountQuery("5m"):
				return scalar(100), nil
			case qb.ErrorRatioQuery("5m"):
				return scalar(0.072), nil // 14.4 * 0.005
			case qb.ErrorRatioQuery("1h"):
				return scalar(0.080), nil // 16.0x
			case qb.ErrorRatioQuery("30m"):
				return scalar(0.020), nil
			case qb.ErrorRatioQuery("6h"):
				return scalar(0.010), nil
			case qb.FastLaneP99Query("5m"):
				return scalar(500), nil
			default:
				return SampleSet{}, nil
			}
		},
	}

	ev := NewEvaluator(fake)
	res, err := ev.Evaluate(context.Background(), defaultTestSpec(), time.Unix(1700000000, 0))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.HasSufficientData {
		t.Fatalf("expected HasSufficientData=true")
	}
	if !res.CriticalBreach {
		t.Fatalf("expected CriticalBreach=true, got %+v", res)
	}
	if res.WarningBreach {
		t.Fatalf("expected WarningBreach=false, got %+v", res)
	}
	if res.CriticalBurnShort < 14.39 || res.CriticalBurnShort > 14.41 {
		t.Fatalf("expected CriticalBurnShort ~= 14.4, got %f", res.CriticalBurnShort)
	}
}

func TestEvaluate_SingleWindowSpikeImmunity(t *testing.T) {
	qb := NewQueryBuilder()
	fake := &fakePromClient{
		respond: func(q string) (SampleSet, error) {
			switch q {
			case qb.SampleCountQuery("5m"):
				return scalar(100), nil
			case qb.ErrorRatioQuery("5m"):
				return scalar(0.100), nil // 20x
			case qb.ErrorRatioQuery("1h"):
				return scalar(0.010), nil // 2x
			case qb.ErrorRatioQuery("30m"):
				return scalar(0.050), nil // 10x
			case qb.ErrorRatioQuery("6h"):
				return scalar(0.010), nil // 2x
			case qb.FastLaneP99Query("5m"):
				return scalar(400), nil
			default:
				return SampleSet{}, nil
			}
		},
	}

	res, err := NewEvaluator(fake).Evaluate(context.Background(), defaultTestSpec(), time.Now())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.CriticalBreach {
		t.Fatalf("single-window spike must not trigger CriticalBreach: %+v", res)
	}
	if res.WarningBreach {
		t.Fatalf("single-window spike must not trigger WarningBreach: %+v", res)
	}
}

func TestEvaluate_WarningBreachAndNoisyTenants(t *testing.T) {
	qb := NewQueryBuilder()
	fake := &fakePromClient{
		respond: func(q string) (SampleSet, error) {
			switch q {
			case qb.SampleCountQuery("5m"):
				return scalar(200), nil
			case qb.ErrorRatioQuery("5m"):
				return scalar(0.010), nil
			case qb.ErrorRatioQuery("1h"):
				return scalar(0.010), nil
			case qb.ErrorRatioQuery("30m"):
				return scalar(0.030), nil // 6.0x
			case qb.ErrorRatioQuery("6h"):
				return scalar(0.035), nil // 7.0x
			case qb.FastLaneP99Query("5m"):
				return scalar(600), nil
			case qb.TenantTrafficShareQuery("30m"):
				return SampleSet{Samples: []Sample{
					{Labels: map[string]string{"tenant": "noisy-corp"}, Value: 0.65},
					{Labels: map[string]string{"tenant": "normal-inc"}, Value: 0.35},
				}}, nil
			default:
				return SampleSet{}, nil
			}
		},
	}

	res, err := NewEvaluator(fake).Evaluate(context.Background(), defaultTestSpec(), time.Now())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.WarningBreach {
		t.Fatalf("expected WarningBreach=true, got %+v", res)
	}
	if len(res.NoisyTenants) != 1 || res.NoisyTenants[0] != "noisy-corp" {
		t.Fatalf("expected [noisy-corp], got %v", res.NoisyTenants)
	}
}

func TestEvaluate_CleanRecovery(t *testing.T) {
	qb := NewQueryBuilder()
	shortRatio := 0.080
	fake := &fakePromClient{
		respond: func(q string) (SampleSet, error) {
			switch q {
			case qb.SampleCountQuery("5m"):
				return scalar(100), nil
			case qb.ErrorRatioQuery("5m"):
				return scalar(shortRatio), nil
			case qb.ErrorRatioQuery("1h"):
				return scalar(0.080), nil
			case qb.FastLaneP99Query("5m"):
				return scalar(300), nil
			default:
				return SampleSet{}, nil
			}
		},
	}

	ev := NewEvaluator(fake)
	res1, err := ev.Evaluate(context.Background(), defaultTestSpec(), time.Now())
	if err != nil || !res1.CriticalBreach {
		t.Fatalf("expected initial breach, got res=%+v err=%v", res1, err)
	}

	shortRatio = 0.001
	res2, err := ev.Evaluate(context.Background(), defaultTestSpec(), time.Now())
	if err != nil || res2.CriticalBreach {
		t.Fatalf("expected breach cleared on recovery, got res=%+v err=%v", res2, err)
	}
}

func TestEvaluate_NoisyDataAndLowTrafficImmunity(t *testing.T) {
	qb := NewQueryBuilder()
	cases := []struct {
		name    string
		samples SampleSet
	}{
		{"empty_vector", SampleSet{}},
		{"low_samples", scalar(5)},
		{"nan_samples", scalar(0)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakePromClient{
				respond: func(q string) (SampleSet, error) {
					switch q {
					case qb.SampleCountQuery("5m"):
						return tc.samples, nil
					case qb.ErrorRatioQuery("5m"), qb.ErrorRatioQuery("1h"),
						qb.ErrorRatioQuery("30m"), qb.ErrorRatioQuery("6h"):
						return scalar(1.0), nil
					case qb.FastLaneP99Query("5m"):
						return scalar(9999), nil
					default:
						return SampleSet{}, nil
					}
				},
			}
			res, err := NewEvaluator(fake).Evaluate(context.Background(), defaultTestSpec(), time.Now())
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.HasSufficientData {
				t.Fatalf("expected HasSufficientData=false")
			}
			if res.CriticalBreach || res.WarningBreach || res.LatencyBreach || len(res.NoisyTenants) > 0 {
				t.Fatalf("expected healthy result under insufficient data, got %+v", res)
			}
		})
	}
}

func TestQueryBuilder_ErrorBoundaryExclusions(t *testing.T) {
	qb := NewQueryBuilder()
	q := qb.ErrorRatioQuery("5m")
	for _, required := range []string{
		"429",
		"RESOURCE_EXHAUSTED",
		"NEEDS_REVIEW",
		"POISON_PILL",
		"TRANSIENT_EXHAUSTED",
		"riftplane_gateway_requests_total",
		"riftplane_outbox_publish_errors_total",
		"riftplane_worker_dlq_total",
	} {
		if !strings.Contains(q, required) {
			t.Errorf("ErrorRatioQuery missing %q: %s", required, q)
		}
	}
}

func TestEvaluate_LatencyBreach(t *testing.T) {
	qb := NewQueryBuilder()
	fake := &fakePromClient{
		respond: func(q string) (SampleSet, error) {
			switch q {
			case qb.SampleCountQuery("5m"):
				return scalar(100), nil
			case qb.FastLaneP99Query("5m"):
				return scalar(1800), nil // > 1500ms
			default:
				return scalar(0), nil
			}
		},
	}

	res, err := NewEvaluator(fake).Evaluate(context.Background(), defaultTestSpec(), time.Now())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.LatencyBreach {
		t.Fatalf("expected LatencyBreach=true, got %+v", res)
	}
}

func TestHTTPPromClient_QueryAndErrors(t *testing.T) {
	t.Run("parses_vector_json", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/v1/query" {
				t.Fatalf("unexpected path: %s", r.URL.Path)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"tenant":"acme"},"value":[1700000000,"0.75"]}]}}`))
		}))
		defer srv.Close()

		c := NewHTTPPromClient(srv.URL, 2*time.Second)
		ss, err := c.Query(context.Background(), "up", time.Unix(1700000000, 0))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(ss.Samples) != 1 || ss.Samples[0].Labels["tenant"] != "acme" || ss.Samples[0].Value != 0.75 {
			t.Fatalf("unexpected samples: %+v", ss.Samples)
		}
	})

	t.Run("http_500_error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer srv.Close()

		c := NewHTTPPromClient(srv.URL, 2*time.Second)
		if _, err := c.Query(context.Background(), "up", time.Now()); err == nil {
			t.Fatalf("expected error on HTTP 500")
		}
	})

	t.Run("malformed_json", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{not-json`))
		}))
		defer srv.Close()

		c := NewHTTPPromClient(srv.URL, 2*time.Second)
		if _, err := c.Query(context.Background(), "up", time.Now()); err == nil {
			t.Fatalf("expected error on malformed JSON")
		}
	})
}
