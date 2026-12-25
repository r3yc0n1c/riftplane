package slo

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/r3yc0n1c/riftplane/api/v1alpha1"
)

const tenantsJSONKey = "tenants.json"

// OperatorMetrics holds Prometheus metrics exported by PipelineSLOReconciler.
type OperatorMetrics struct {
	BurnRate         *prometheus.GaugeVec
	RollbacksTotal   *prometheus.CounterVec
	ThrottledTenants *prometheus.GaugeVec
}

// NewOperatorMetrics registers and returns OperatorMetrics on reg.
func NewOperatorMetrics(reg prometheus.Registerer) *OperatorMetrics {
	m := &OperatorMetrics{
		BurnRate: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "riftplane_slo_burn_rate",
			Help: "Latest observed SLO error budget burn rate by window.",
		}, []string{"slo", "window"}),
		RollbacksTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "riftplane_slo_rollbacks_total",
			Help: "Total automated Argo CD rollbacks executed by the SLO operator.",
		}, []string{"slo"}),
		ThrottledTenants: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "riftplane_slo_throttled_tenants",
			Help: "Current number of tenants throttled for a PipelineSLO.",
		}, []string{"slo"}),
	}
	if reg != nil {
		reg.MustRegister(m.BurnRate, m.RollbacksTotal, m.ThrottledTenants)
	}
	return m
}

// PipelineSLOReconciler reconciles PipelineSLO resources.
type PipelineSLOReconciler struct {
	client.Client
	Scheme      *runtime.Scheme
	Recorder    record.EventRecorder
	Evaluator   *Evaluator
	NewPromFunc func(baseURL string) PromClient
	Argo        ArgoClient
	Metrics     *OperatorMetrics
	NowFunc     func() time.Time
}

// SetupWithManager registers the reconciler with mgr.
func (r *PipelineSLOReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.PipelineSLO{}).
		Complete(r)
}

// Reconcile evaluates one PipelineSLO and applies rollback or tenant throttle actions.
func (r *PipelineSLOReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var pslo v1alpha1.PipelineSLO
	if err := r.Get(ctx, req.NamespacedName, &pslo); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	pslo.ApplyDefaults()

	interval := time.Duration(pslo.Spec.EvaluationIntervalSeconds) * time.Second
	if interval <= 0 {
		interval = 30 * time.Second
	}

	now := time.Now()
	if r.NowFunc != nil {
		now = r.NowFunc()
	}

	eval := r.Evaluator
	if eval == nil {
		var pc PromClient
		if r.NewPromFunc != nil {
			pc = r.NewPromFunc(pslo.Spec.PrometheusURL)
		} else {
			pc = NewHTTPPromClient(pslo.Spec.PrometheusURL, 10*time.Second)
		}
		eval = NewEvaluator(pc)
	}

	res, err := eval.Evaluate(ctx, pslo.Spec, now)
	if err != nil {
		logger.Error(err, "slo evaluation failed", "slo", req.NamespacedName)
		if r.Recorder != nil {
			r.Recorder.Eventf(&pslo, corev1.EventTypeWarning, "SLOEvaluationFailed", "Prometheus query failed: %v", err)
		}
		return ctrl.Result{RequeueAfter: interval}, nil
	}

	r.recordMetrics(pslo.Name, res)

	pslo.Status.LastEvaluatedAt = &metav1.Time{Time: now}
	pslo.Status.CriticalBurnShort = strconv.FormatFloat(res.CriticalBurnShort, 'f', 3, 64)
	pslo.Status.CriticalBurnLong = strconv.FormatFloat(res.CriticalBurnLong, 'f', 3, 64)
	pslo.Status.WarningBurnShort = strconv.FormatFloat(res.WarningBurnShort, 'f', 3, 64)
	pslo.Status.WarningBurnLong = strconv.FormatFloat(res.WarningBurnLong, 'f', 3, 64)
	pslo.Status.FastLaneP99Ms = int(res.FastLaneP99Ms)

	switch {
	case res.CriticalBreach:
		if r.Argo == nil {
			r.Argo = NewUnstructuredArgoClient(r.Client)
		}
		fromRev, toRev, acted, rbErr := r.Argo.RollbackToPrevious(ctx, pslo.Spec.ArgoAppRef, pslo.Status.RolledBackFromRevision)
		if rbErr != nil {
			logger.Error(rbErr, "argocd rollback failed", "app", pslo.Spec.ArgoAppRef)
			if r.Recorder != nil {
				r.Recorder.Eventf(&pslo, corev1.EventTypeWarning, "SLORollbackFailed", "Rollback failed: %v", rbErr)
			}
			return ctrl.Result{RequeueAfter: interval}, nil
		}
		if acted {
			pslo.Status.RolledBackFromRevision = fromRev
			pslo.Status.RolledBackToRevision = toRev
			pslo.Status.Phase = v1alpha1.PhaseRolledBack
			if r.Metrics != nil {
				r.Metrics.RollbacksTotal.WithLabelValues(pslo.Name).Inc()
			}
			if r.Recorder != nil {
				r.Recorder.Eventf(&pslo, corev1.EventTypeWarning, "SLOCriticalRollback", "Rolled back %s from %s to %s", pslo.Spec.ArgoAppRef.Name, fromRev, toRev)
			}
		} else {
			pslo.Status.Phase = v1alpha1.PhaseCritical
			if r.Recorder != nil {
				r.Recorder.Eventf(&pslo, corev1.EventTypeWarning, "SLORollbackSkipped", "Critical breach on %s but rollback skipped (from=%s)", pslo.Spec.ArgoAppRef.Name, fromRev)
			}
		}

	case res.WarningBreach && len(res.NoisyTenants) > 0:
		caps := make(map[string]int, len(res.NoisyTenants))
		maxInflight := pslo.Spec.TenantThrottle.MaxInflight
		if maxInflight <= 0 {
			maxInflight = 4
		}
		for _, t := range res.NoisyTenants {
			caps[t] = maxInflight
		}
		if err := r.upsertThrottleConfigMap(ctx, pslo.Spec.ThrottleConfigMapRef, caps); err != nil {
			logger.Error(err, "failed to update throttle configmap")
			return ctrl.Result{RequeueAfter: interval}, nil
		}
		pslo.Status.Phase = v1alpha1.PhaseWarning
		pslo.Status.ThrottledTenants = res.NoisyTenants
		if r.Metrics != nil {
			r.Metrics.ThrottledTenants.WithLabelValues(pslo.Name).Set(float64(len(res.NoisyTenants)))
		}
		if r.Recorder != nil {
			r.Recorder.Eventf(&pslo, corev1.EventTypeWarning, "SLOTenantThrottled", "Throttled noisy tenants %v at maxInflight=%d", res.NoisyTenants, maxInflight)
		}

	case !res.WarningBreach && !res.CriticalBreach:
		if len(pslo.Status.ThrottledTenants) > 0 {
			if err := r.upsertThrottleConfigMap(ctx, pslo.Spec.ThrottleConfigMapRef, map[string]int{}); err != nil {
				logger.Error(err, "failed to clear throttle configmap")
				return ctrl.Result{RequeueAfter: interval}, nil
			}
			pslo.Status.ThrottledTenants = nil
		}
		pslo.Status.Phase = v1alpha1.PhaseHealthy
		if r.Metrics != nil {
			r.Metrics.ThrottledTenants.WithLabelValues(pslo.Name).Set(0)
		}
	}

	if err := r.Status().Update(ctx, &pslo); err != nil {
		return ctrl.Result{}, fmt.Errorf("update PipelineSLO status: %w", err)
	}

	return ctrl.Result{RequeueAfter: interval}, nil
}

func (r *PipelineSLOReconciler) recordMetrics(sloName string, res EvaluationResult) {
	if r.Metrics == nil {
		return
	}
	r.Metrics.BurnRate.WithLabelValues(sloName, "critical_short").Set(res.CriticalBurnShort)
	r.Metrics.BurnRate.WithLabelValues(sloName, "critical_long").Set(res.CriticalBurnLong)
	r.Metrics.BurnRate.WithLabelValues(sloName, "warning_short").Set(res.WarningBurnShort)
	r.Metrics.BurnRate.WithLabelValues(sloName, "warning_long").Set(res.WarningBurnLong)
}

func (r *PipelineSLOReconciler) upsertThrottleConfigMap(ctx context.Context, ref v1alpha1.ConfigMapRef, caps map[string]int) error {
	payload, err := json.Marshal(caps)
	if err != nil {
		return fmt.Errorf("marshal tenants.json: %w", err)
	}
	name := ref.Name
	if name == "" {
		name = "riftplane-tenant-throttles"
	}
	ns := ref.Namespace
	if ns == "" {
		ns = "riftplane"
	}

	var cm corev1.ConfigMap
	key := client.ObjectKey{Namespace: ns, Name: name}
	err = r.Get(ctx, key, &cm)
	if apierrors.IsNotFound(err) {
		cm = corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Data:       map[string]string{tenantsJSONKey: string(payload)},
		}
		return r.Create(ctx, &cm)
	}
	if err != nil {
		return err
	}
	if cm.Data == nil {
		cm.Data = make(map[string]string)
	}
	cm.Data[tenantsJSONKey] = string(payload)
	return r.Update(ctx, &cm)
}
