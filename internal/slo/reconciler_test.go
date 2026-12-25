package slo_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/r3yc0n1c/riftplane/api/v1alpha1"
	"github.com/r3yc0n1c/riftplane/internal/slo"
)

type stubPromClient struct {
	err error
	fn  func(promQL string) slo.SampleSet
}

func (s *stubPromClient) Query(_ context.Context, promQL string, _ time.Time) (slo.SampleSet, error) {
	if s.err != nil {
		return slo.SampleSet{}, s.err
	}
	return s.fn(promQL), nil
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	sch := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(sch); err != nil {
		t.Fatalf("add clientgoscheme: %v", err)
	}
	if err := v1alpha1.AddToScheme(sch); err != nil {
		t.Fatalf("add v1alpha1: %v", err)
	}
	return sch
}

func newArgoApp(history []any) *unstructured.Unstructured {
	app := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "argoproj.io/v1alpha1",
			"kind":       "Application",
			"metadata": map[string]any{
				"name":      "riftplane-root",
				"namespace": "argocd",
			},
			"spec": map[string]any{
				"source": map[string]any{
					"targetRevision": "HEAD",
				},
				"syncPolicy": map[string]any{
					"automated": map[string]any{
						"enabled":    true,
						"prune":      true,
						"selfHeal":   true,
						"allowEmpty": false,
					},
				},
			},
			"status": map[string]any{
				"history": history,
			},
		},
	}
	return app
}

func newTestPipelineSLO() *v1alpha1.PipelineSLO {
	return &v1alpha1.PipelineSLO{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "default-slo",
			Namespace: "riftplane",
		},
		Spec: v1alpha1.PipelineSLOSpec{
			AvailabilityTarget:        "0.995",
			FastLaneP99Ms:             1500,
			PrometheusURL:             "http://prometheus:9090",
			EvaluationIntervalSeconds: 15,
			ArgoAppRef: v1alpha1.ArgoAppRef{
				Name:      "riftplane-root",
				Namespace: "argocd",
			},
			ThrottleConfigMapRef: v1alpha1.ConfigMapRef{
				Name:      "riftplane-tenant-throttles",
				Namespace: "riftplane",
			},
			TenantThrottle: v1alpha1.TenantThrottleSpec{
				MinTrafficShare: "0.50",
				MaxInflight:     4,
				MinSamples:      20,
			},
		},
	}
}

func criticalPromClient() *stubPromClient {
	return &stubPromClient{
		fn: func(q string) slo.SampleSet {
			switch {
			case strings.Contains(q, "increase("):
				return slo.SampleSet{Samples: []slo.Sample{{Value: 100}}}
			case strings.Contains(q, "histogram_quantile"):
				return slo.SampleSet{Samples: []slo.Sample{{Value: 800}}}
			default:
				// 0.10 error ratio / 0.005 budget = 20x burn (> 14.4x critical)
				return slo.SampleSet{Samples: []slo.Sample{{Value: 0.10}}}
			}
		},
	}
}

func warningNoisyPromClient(noisyTenant string) *stubPromClient {
	return &stubPromClient{
		fn: func(q string) slo.SampleSet {
			switch {
			case strings.Contains(q, "increase("):
				return slo.SampleSet{Samples: []slo.Sample{{Value: 100}}}
			case strings.Contains(q, "histogram_quantile"):
				return slo.SampleSet{Samples: []slo.Sample{{Value: 800}}}
			case strings.Contains(q, "sum by (tenant)"):
				return slo.SampleSet{Samples: []slo.Sample{
					{Labels: map[string]string{"tenant": noisyTenant}, Value: 0.75},
					{Labels: map[string]string{"tenant": "quiet-tenant"}, Value: 0.25},
				}}
			case strings.Contains(q, "[5m]"), strings.Contains(q, "[1h]"):
				return slo.SampleSet{Samples: []slo.Sample{{Value: 0.01}}}
			default:
				// Warning windows: 0.04 / 0.005 = 8x (> 6.0x warning, < 14.4x critical)
				return slo.SampleSet{Samples: []slo.Sample{{Value: 0.04}}}
			}
		},
	}
}

func healthyPromClient() *stubPromClient {
	return &stubPromClient{
		fn: func(q string) slo.SampleSet {
			switch {
			case strings.Contains(q, "increase("):
				return slo.SampleSet{Samples: []slo.Sample{{Value: 100}}}
			case strings.Contains(q, "histogram_quantile"):
				return slo.SampleSet{Samples: []slo.Sample{{Value: 200}}}
			default:
				return slo.SampleSet{Samples: []slo.Sample{{Value: 0.001}}}
			}
		},
	}
}

func TestReconciler_CriticalRollbackAndRepeatGuard(t *testing.T) {
	sch := newTestScheme(t)
	pslo := newTestPipelineSLO()
	app := newArgoApp([]any{
		map[string]any{"id": int64(1), "revision": "rev-good"},
		map[string]any{"id": int64(2), "revision": "rev-bad"},
	})
	cl := fake.NewClientBuilder().WithScheme(sch).WithStatusSubresource(pslo).WithObjects(pslo, app).Build()
	rec := record.NewFakeRecorder(10)
	reg := prometheus.NewRegistry()

	r := &slo.PipelineSLOReconciler{
		Client:    cl,
		Scheme:    sch,
		Recorder:  rec,
		Evaluator: slo.NewEvaluator(criticalPromClient()),
		Argo:      slo.NewUnstructuredArgoClient(cl),
		Metrics:   slo.NewOperatorMetrics(reg),
		NowFunc:   func() time.Time { return time.Unix(2000, 0) },
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: pslo.Name, Namespace: pslo.Namespace}}
	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile error: %v", err)
	}
	if res.RequeueAfter != 15*time.Second {
		t.Fatalf("RequeueAfter = %v, want 15s", res.RequeueAfter)
	}

	// Verify Argo CD Application patched.
	gotApp := &unstructured.Unstructured{}
	gotApp.SetGroupVersionKind(slo.ArgoApplicationGVK)
	if err := cl.Get(context.Background(), client.ObjectKey{Namespace: "argocd", Name: "riftplane-root"}, gotApp); err != nil {
		t.Fatalf("get app: %v", err)
	}
	enabled, _, _ := unstructured.NestedBool(gotApp.Object, "spec", "syncPolicy", "automated", "enabled")
	if enabled {
		t.Fatal("spec.syncPolicy.automated.enabled = true, want false")
	}
	prune, _, _ := unstructured.NestedBool(gotApp.Object, "spec", "syncPolicy", "automated", "prune")
	if !prune {
		t.Fatal("spec.syncPolicy.automated.prune was not preserved")
	}
	targetRev, _, _ := unstructured.NestedString(gotApp.Object, "spec", "source", "targetRevision")
	if targetRev != "rev-good" {
		t.Fatalf("targetRevision = %q, want rev-good", targetRev)
	}
	opRev, _, _ := unstructured.NestedString(gotApp.Object, "operation", "sync", "revision")
	if opRev != "rev-good" {
		t.Fatalf("operation.sync.revision = %q, want rev-good", opRev)
	}

	// Verify PipelineSLO status.
	var gotSLO v1alpha1.PipelineSLO
	if err := cl.Get(context.Background(), req.NamespacedName, &gotSLO); err != nil {
		t.Fatalf("get pslo: %v", err)
	}
	if gotSLO.Status.Phase != v1alpha1.PhaseRolledBack {
		t.Fatalf("phase = %q, want RolledBack", gotSLO.Status.Phase)
	}
	if gotSLO.Status.RolledBackFromRevision != "rev-bad" || gotSLO.Status.RolledBackToRevision != "rev-good" {
		t.Fatalf("unexpected rollback revisions: from=%q to=%q", gotSLO.Status.RolledBackFromRevision, gotSLO.Status.RolledBackToRevision)
	}

	ev := <-rec.Events
	if !strings.Contains(ev, "SLOCriticalRollback") {
		t.Fatalf("expected SLOCriticalRollback event, got %q", ev)
	}

	// Re-reconcile exact same bad revision -> must NOT trigger a second rollback.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("2nd Reconcile error: %v", err)
	}
	if err := cl.Get(context.Background(), req.NamespacedName, &gotSLO); err != nil {
		t.Fatalf("get pslo after 2nd reconcile: %v", err)
	}
	if gotSLO.Status.Phase != v1alpha1.PhaseCritical {
		t.Fatalf("phase after skipped repeat rollback = %q, want Critical", gotSLO.Status.Phase)
	}
	ev2 := <-rec.Events
	if !strings.Contains(ev2, "SLORollbackSkipped") {
		t.Fatalf("expected SLORollbackSkipped event, got %q", ev2)
	}
}

func TestReconciler_HistoryLessThanTwoSkipsRollback(t *testing.T) {
	sch := newTestScheme(t)
	pslo := newTestPipelineSLO()
	app := newArgoApp([]any{
		map[string]any{"id": int64(1), "revision": "rev-only"},
	})
	cl := fake.NewClientBuilder().WithScheme(sch).WithStatusSubresource(pslo).WithObjects(pslo, app).Build()
	rec := record.NewFakeRecorder(10)

	r := &slo.PipelineSLOReconciler{
		Client:    cl,
		Scheme:    sch,
		Recorder:  rec,
		Evaluator: slo.NewEvaluator(criticalPromClient()),
		Argo:      slo.NewUnstructuredArgoClient(cl),
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: pslo.Name, Namespace: pslo.Namespace}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile error: %v", err)
	}

	gotApp := &unstructured.Unstructured{}
	gotApp.SetGroupVersionKind(slo.ArgoApplicationGVK)
	if err := cl.Get(context.Background(), client.ObjectKey{Namespace: "argocd", Name: "riftplane-root"}, gotApp); err != nil {
		t.Fatalf("get app: %v", err)
	}
	enabled, _, _ := unstructured.NestedBool(gotApp.Object, "spec", "syncPolicy", "automated", "enabled")
	if !enabled {
		t.Fatal("automated.enabled should remain true when history < 2")
	}

	ev := <-rec.Events
	if !strings.Contains(ev, "SLORollbackSkipped") {
		t.Fatalf("expected SLORollbackSkipped event, got %q", ev)
	}
}

func TestReconciler_WarningThrottleAndRecovery(t *testing.T) {
	sch := newTestScheme(t)
	pslo := newTestPipelineSLO()
	cl := fake.NewClientBuilder().WithScheme(sch).WithStatusSubresource(pslo).WithObjects(pslo).Build()
	rec := record.NewFakeRecorder(10)

	r := &slo.PipelineSLOReconciler{
		Client:    cl,
		Scheme:    sch,
		Recorder:  rec,
		Evaluator: slo.NewEvaluator(warningNoisyPromClient("noisy-co")),
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: pslo.Name, Namespace: pslo.Namespace}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("warning Reconcile error: %v", err)
	}

	var cm corev1.ConfigMap
	cmKey := client.ObjectKey{Namespace: "riftplane", Name: "riftplane-tenant-throttles"}
	if err := cl.Get(context.Background(), cmKey, &cm); err != nil {
		t.Fatalf("get throttle configmap: %v", err)
	}
	var caps map[string]int
	if err := json.Unmarshal([]byte(cm.Data["tenants.json"]), &caps); err != nil {
		t.Fatalf("unmarshal tenants.json: %v", err)
	}
	if len(caps) != 1 || caps["noisy-co"] != 4 {
		t.Fatalf("unexpected tenants.json: %v", caps)
	}

	// Recovery clears tenants.json and sets phase=Healthy.
	r.Evaluator = slo.NewEvaluator(healthyPromClient())
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("recovery Reconcile error: %v", err)
	}
	if err := cl.Get(context.Background(), cmKey, &cm); err != nil {
		t.Fatalf("get throttle configmap after recovery: %v", err)
	}
	if cm.Data["tenants.json"] != "{}" {
		t.Fatalf("tenants.json after recovery = %q, want {}", cm.Data["tenants.json"])
	}

	var gotSLO v1alpha1.PipelineSLO
	if err := cl.Get(context.Background(), req.NamespacedName, &gotSLO); err != nil {
		t.Fatalf("get pslo after recovery: %v", err)
	}
	if gotSLO.Status.Phase != v1alpha1.PhaseHealthy {
		t.Fatalf("phase after recovery = %q, want Healthy", gotSLO.Status.Phase)
	}
}

func TestReconciler_PrometheusFailureLeavesStateUntouched(t *testing.T) {
	sch := newTestScheme(t)
	pslo := newTestPipelineSLO()
	app := newArgoApp([]any{
		map[string]any{"id": int64(1), "revision": "rev-good"},
		map[string]any{"id": int64(2), "revision": "rev-bad"},
	})
	cl := fake.NewClientBuilder().WithScheme(sch).WithStatusSubresource(pslo).WithObjects(pslo, app).Build()
	rec := record.NewFakeRecorder(10)

	r := &slo.PipelineSLOReconciler{
		Client:    cl,
		Scheme:    sch,
		Recorder:  rec,
		Evaluator: slo.NewEvaluator(&stubPromClient{err: errors.New("connection refused")}),
		Argo:      slo.NewUnstructuredArgoClient(cl),
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: pslo.Name, Namespace: pslo.Namespace}}
	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("expected nil error on transient prom failure, got %v", err)
	}
	if res.RequeueAfter != 15*time.Second {
		t.Fatalf("RequeueAfter = %v, want 15s", res.RequeueAfter)
	}

	var cm corev1.ConfigMap
	if err := cl.Get(context.Background(), client.ObjectKey{Namespace: "riftplane", Name: "riftplane-tenant-throttles"}, &cm); err == nil {
		t.Fatal("expected throttle ConfigMap to remain absent on prom failure")
	}
	gotApp := &unstructured.Unstructured{}
	gotApp.SetGroupVersionKind(slo.ArgoApplicationGVK)
	if err := cl.Get(context.Background(), client.ObjectKey{Namespace: "argocd", Name: "riftplane-root"}, gotApp); err != nil {
		t.Fatalf("get app: %v", err)
	}
	enabled, _, _ := unstructured.NestedBool(gotApp.Object, "spec", "syncPolicy", "automated", "enabled")
	if !enabled {
		t.Fatal("automated.enabled should remain true on prom failure")
	}
}
