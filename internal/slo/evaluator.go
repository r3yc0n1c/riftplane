package slo

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"

	"github.com/r3yc0n1c/riftplane/api/v1alpha1"
)

// EvaluationResult holds the structured output of one multi-window SLO evaluation.
type EvaluationResult struct {
	CriticalBreach    bool
	WarningBreach     bool
	LatencyBreach     bool
	HasSufficientData bool
	CriticalBurnShort float64
	CriticalBurnLong  float64
	WarningBurnShort  float64
	WarningBurnLong   float64
	FastLaneP99Ms     float64
	TotalSamples      float64
	NoisyTenants      []string
}

// Evaluator evaluates PipelineSLOSpec against a PromClient.
type Evaluator struct {
	client  PromClient
	queries QueryBuilder
}

// NewEvaluator returns an Evaluator backed by client.
func NewEvaluator(client PromClient) *Evaluator {
	return &Evaluator{client: client, queries: NewQueryBuilder()}
}

// Evaluate computes multi-window burn rates, p99 latency, and noisy tenants at now.
func (e *Evaluator) Evaluate(ctx context.Context, spec v1alpha1.PipelineSLOSpec, now time.Time) (EvaluationResult, error) {
	target, err := parseFloatDefault(spec.AvailabilityTarget, 0.995)
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("parse availabilityTarget: %w", err)
	}
	errorBudget := 1.0 - target
	if errorBudget <= 0 || errorBudget >= 1 {
		return EvaluationResult{}, fmt.Errorf("invalid availabilityTarget %q: error budget must be in (0, 1)", spec.AvailabilityTarget)
	}

	critThresh, err := parseFloatDefault(spec.BurnRateWindows.Critical.BurnRate, 14.4)
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("parse critical burnRate: %w", err)
	}
	warnThresh, err := parseFloatDefault(spec.BurnRateWindows.Warning.BurnRate, 6.0)
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("parse warning burnRate: %w", err)
	}
	minShare, err := parseFloatDefault(spec.TenantThrottle.MinTrafficShare, 0.50)
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("parse minTrafficShare: %w", err)
	}

	critShort := strDefault(spec.BurnRateWindows.Critical.ShortWindow, "5m")
	critLong := strDefault(spec.BurnRateWindows.Critical.LongWindow, "1h")
	warnShort := strDefault(spec.BurnRateWindows.Warning.ShortWindow, "30m")
	warnLong := strDefault(spec.BurnRateWindows.Warning.LongWindow, "6h")
	minSamples := spec.TenantThrottle.MinSamples
	if minSamples <= 0 {
		minSamples = 20
	}
	p99Target := spec.FastLaneP99Ms
	if p99Target <= 0 {
		p99Target = 1500
	}

	sampleSet, err := e.client.Query(ctx, e.queries.SampleCountQuery(critShort), now)
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("query sample count: %w", err)
	}
	totalSamples, ok := sampleSet.Scalar()
	if !ok || totalSamples < float64(minSamples) {
		return EvaluationResult{TotalSamples: totalSamples, HasSufficientData: false}, nil
	}

	res := EvaluationResult{TotalSamples: totalSamples, HasSufficientData: true}

	critShortRatio, err := e.queryScalarOrZero(ctx, e.queries.ErrorRatioQuery(critShort), now)
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("query critical short error ratio: %w", err)
	}
	critLongRatio, err := e.queryScalarOrZero(ctx, e.queries.ErrorRatioQuery(critLong), now)
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("query critical long error ratio: %w", err)
	}
	warnShortRatio, err := e.queryScalarOrZero(ctx, e.queries.ErrorRatioQuery(warnShort), now)
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("query warning short error ratio: %w", err)
	}
	warnLongRatio, err := e.queryScalarOrZero(ctx, e.queries.ErrorRatioQuery(warnLong), now)
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("query warning long error ratio: %w", err)
	}

	res.CriticalBurnShort = critShortRatio / errorBudget
	res.CriticalBurnLong = critLongRatio / errorBudget
	res.WarningBurnShort = warnShortRatio / errorBudget
	res.WarningBurnLong = warnLongRatio / errorBudget

	const eps = 1e-9
	res.CriticalBreach = res.CriticalBurnShort+eps >= critThresh && res.CriticalBurnLong+eps >= critThresh
	res.WarningBreach = res.WarningBurnShort+eps >= warnThresh && res.WarningBurnLong+eps >= warnThresh

	p99Set, err := e.client.Query(ctx, e.queries.FastLaneP99Query(critShort), now)
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("query fast-lane p99: %w", err)
	}
	if p99, ok := p99Set.Scalar(); ok {
		res.FastLaneP99Ms = p99
		res.LatencyBreach = p99 > float64(p99Target)
	}

	if res.WarningBreach {
		shares, err := e.client.Query(ctx, e.queries.TenantTrafficShareQuery(warnShort), now)
		if err != nil {
			return EvaluationResult{}, fmt.Errorf("query tenant traffic share: %w", err)
		}
		for _, s := range shares.Samples {
			tenant := s.Labels["tenant"]
			if tenant != "" && !math.IsNaN(s.Value) && !math.IsInf(s.Value, 0) && s.Value > minShare {
				res.NoisyTenants = append(res.NoisyTenants, tenant)
			}
		}
		sort.Strings(res.NoisyTenants)
	}

	return res, nil
}

func (e *Evaluator) queryScalarOrZero(ctx context.Context, promQL string, ts time.Time) (float64, error) {
	ss, err := e.client.Query(ctx, promQL, ts)
	if err != nil {
		return 0, err
	}
	v, ok := ss.Scalar()
	if !ok {
		return 0, nil
	}
	return v, nil
}

func parseFloatDefault(s string, def float64) (float64, error) {
	if s == "" {
		return def, nil
	}
	return strconv.ParseFloat(s, 64)
}

func strDefault(s, def string) string {
	if s == "" {
		return def
	}
	return s
}
