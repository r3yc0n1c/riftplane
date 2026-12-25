package v1alpha1

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/yaml"
)

func TestSchemeRegistration(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, AddToScheme(scheme))

	gvk := GroupVersion.WithKind("PipelineSLO")
	obj, err := scheme.New(gvk)
	require.NoError(t, err)
	assert.IsType(t, &PipelineSLO{}, obj)

	listGVK := GroupVersion.WithKind("PipelineSLOList")
	listObj, err := scheme.New(listGVK)
	require.NoError(t, err)
	assert.IsType(t, &PipelineSLOList{}, listObj)
}

func TestApplyDefaults(t *testing.T) {
	slo := &PipelineSLO{
		Spec: PipelineSLOSpec{
			PrometheusURL: "http://prometheus:9090",
			ArgoAppRef:    ArgoAppRef{Name: "riftplane-root"},
		},
	}

	slo.ApplyDefaults()

	assert.Equal(t, "0.995", slo.Spec.AvailabilityTarget)
	assert.Equal(t, 1500, slo.Spec.FastLaneP99Ms)
	assert.Equal(t, 30, slo.Spec.EvaluationIntervalSeconds)
	assert.Equal(t, "argocd", slo.Spec.ArgoAppRef.Namespace)
	assert.Equal(t, "riftplane-tenant-throttles", slo.Spec.ThrottleConfigMapRef.Name)
	assert.Equal(t, "riftplane", slo.Spec.ThrottleConfigMapRef.Namespace)
	assert.Equal(t, BurnRateWindow{ShortWindow: "5m", LongWindow: "1h", BurnRate: "14.4"}, slo.Spec.BurnRateWindows.Critical)
	assert.Equal(t, BurnRateWindow{ShortWindow: "30m", LongWindow: "6h", BurnRate: "6.0"}, slo.Spec.BurnRateWindows.Warning)
	assert.Equal(t, TenantThrottleSpec{MinTrafficShare: "0.50", MaxInflight: 4, MinSamples: 20}, slo.Spec.TenantThrottle)
}

func TestDeepCopyRoundTrip(t *testing.T) {
	now := metav1.Now()
	orig := &PipelineSLO{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "default",
			Namespace: "riftplane",
		},
		Spec: PipelineSLOSpec{
			AvailabilityTarget:        "0.995",
			FastLaneP99Ms:             1500,
			PrometheusURL:             "http://prometheus:9090",
			EvaluationIntervalSeconds: 30,
			ArgoAppRef:                ArgoAppRef{Name: "riftplane-root", Namespace: "argocd"},
			ThrottleConfigMapRef:      ConfigMapRef{Name: "riftplane-tenant-throttles", Namespace: "riftplane"},
			BurnRateWindows: BurnRateWindows{
				Critical: BurnRateWindow{ShortWindow: "5m", LongWindow: "1h", BurnRate: "14.4"},
				Warning:  BurnRateWindow{ShortWindow: "30m", LongWindow: "6h", BurnRate: "6.0"},
			},
			TenantThrottle: TenantThrottleSpec{MinTrafficShare: "0.50", MaxInflight: 4, MinSamples: 20},
		},
		Status: PipelineSLOStatus{
			Phase:                  PhaseHealthy,
			LastEvaluatedAt:        &now,
			CriticalBurnShort:      "0.01",
			CriticalBurnLong:       "0.005",
			WarningBurnShort:       "0.004",
			WarningBurnLong:        "0.002",
			FastLaneP99Ms:          420,
			RolledBackFromRevision: "rev-2",
			RolledBackToRevision:   "rev-1",
			ThrottledTenants:       []string{"tenant-a"},
			Conditions: []metav1.Condition{
				{
					Type:   "Available",
					Status: metav1.ConditionTrue,
					Reason: "Healthy",
				},
			},
		},
	}

	copied := orig.DeepCopy()
	require.NotNil(t, copied)
	assert.Equal(t, orig, copied)

	// Mutating copied slices/pointers must not affect original.
	copied.Status.ThrottledTenants[0] = "tenant-b"
	copied.Status.Conditions[0].Reason = "Changed"
	assert.Equal(t, "tenant-a", orig.Status.ThrottledTenants[0])
	assert.Equal(t, "Healthy", orig.Status.Conditions[0].Reason)
}

func TestCRDYAMLRoundTrip(t *testing.T) {
	crdPath := filepath.Join("..", "..", "deploy", "helm", "riftplane", "crds", "pipelineslos.riftplane.io.yaml")
	raw, err := os.ReadFile(crdPath)
	require.NoError(t, err, "generated CRD YAML must exist")

	var crd apiextensionsv1.CustomResourceDefinition
	require.NoError(t, yaml.Unmarshal(raw, &crd))

	assert.Equal(t, "pipelineslos.riftplane.io", crd.Name)
	assert.Equal(t, "riftplane.io", crd.Spec.Group)
	assert.Equal(t, apiextensionsv1.NamespaceScoped, crd.Spec.Scope)
	assert.Equal(t, "PipelineSLO", crd.Spec.Names.Kind)
	assert.Contains(t, crd.Spec.Names.ShortNames, "pslo")
	require.Len(t, crd.Spec.Versions, 1)
	assert.Equal(t, "v1alpha1", crd.Spec.Versions[0].Name)
	assert.NotNil(t, crd.Spec.Versions[0].Subresources)
	assert.NotNil(t, crd.Spec.Versions[0].Subresources.Status)

	props := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties
	specProps := props["spec"].Properties
	for _, field := range []string{
		"availabilityTarget",
		"fastLaneP99Ms",
		"prometheusURL",
		"evaluationIntervalSeconds",
		"argoAppRef",
		"throttleConfigMapRef",
		"burnRateWindows",
		"tenantThrottle",
	} {
		assert.Contains(t, specProps, field, "missing spec field %s", field)
	}

	statusProps := props["status"].Properties
	for _, field := range []string{
		"phase",
		"lastEvaluatedAt",
		"criticalBurnShort",
		"criticalBurnLong",
		"warningBurnShort",
		"warningBurnLong",
		"fastLaneP99Ms",
		"rolledBackFromRevision",
		"rolledBackToRevision",
		"throttledTenants",
		"conditions",
	} {
		assert.Contains(t, statusProps, field, "missing status field %s", field)
	}

	sample := &PipelineSLO{
		TypeMeta: metav1.TypeMeta{
			APIVersion: GroupVersion.String(),
			Kind:       "PipelineSLO",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "riftplane-default",
			Namespace: "riftplane",
		},
		Spec: PipelineSLOSpec{
			PrometheusURL: "http://prometheus:9090",
			ArgoAppRef:    ArgoAppRef{Name: "riftplane-root"},
		},
	}
	sample.ApplyDefaults()

	encoded, err := yaml.Marshal(sample)
	require.NoError(t, err)

	var decoded PipelineSLO
	require.NoError(t, yaml.Unmarshal(encoded, &decoded))
	assert.Equal(t, sample, &decoded)
}
