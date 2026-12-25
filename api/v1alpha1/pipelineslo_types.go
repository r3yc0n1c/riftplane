package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PipelineSLOPhase represents the current evaluation phase of a PipelineSLO.
// +kubebuilder:validation:Enum=Healthy;Warning;Critical;RolledBack
type PipelineSLOPhase string

const (
	PhaseHealthy    PipelineSLOPhase = "Healthy"
	PhaseWarning    PipelineSLOPhase = "Warning"
	PhaseCritical   PipelineSLOPhase = "Critical"
	PhaseRolledBack PipelineSLOPhase = "RolledBack"
)

// ArgoAppRef identifies the Argo CD Application to roll back on critical breach.
type ArgoAppRef struct {
	// Name of the Argo CD Application.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// Namespace of the Argo CD Application.
	// +kubebuilder:default="argocd"
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// ConfigMapRef identifies the tenant throttle ConfigMap watched by the gateway.
type ConfigMapRef struct {
	// Name of the ConfigMap.
	// +kubebuilder:default="riftplane-tenant-throttles"
	// +optional
	Name string `json:"name,omitempty"`

	// Namespace of the ConfigMap.
	// +kubebuilder:default="riftplane"
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// BurnRateWindow defines a multi-window burn-rate alert pair.
type BurnRateWindow struct {
	// ShortWindow is the PromQL range for the short window (e.g. "5m").
	ShortWindow string `json:"shortWindow,omitempty"`

	// LongWindow is the PromQL range for the long window (e.g. "1h").
	LongWindow string `json:"longWindow,omitempty"`

	// BurnRate is the multiplier applied to the error budget (e.g. "14.4").
	BurnRate string `json:"burnRate,omitempty"`
}

// BurnRateWindows configures critical and warning burn-rate evaluation windows.
type BurnRateWindows struct {
	// Critical triggers rollback/mitigation when both short and long windows breach.
	// +kubebuilder:default={shortWindow: "5m", longWindow: "1h", burnRate: "14.4"}
	// +optional
	Critical BurnRateWindow `json:"critical,omitempty"`

	// Warning emits alerts and records warning phase when both windows breach.
	// +kubebuilder:default={shortWindow: "30m", longWindow: "6h", burnRate: "6.0"}
	// +optional
	Warning BurnRateWindow `json:"warning,omitempty"`
}

// TenantThrottleSpec configures live per-tenant throttling thresholds.
type TenantThrottleSpec struct {
	// MinTrafficShare is the minimum fraction of traffic before a tenant is throttled.
	// +kubebuilder:default="0.50"
	// +optional
	MinTrafficShare string `json:"minTrafficShare,omitempty"`

	// MaxInflight caps concurrent requests for a throttled tenant.
	// +kubebuilder:default=4
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxInflight int `json:"maxInflight,omitempty"`

	// MinSamples suppresses false breaches under tiny sample counts.
	// +kubebuilder:default=20
	// +kubebuilder:validation:Minimum=1
	// +optional
	MinSamples int `json:"minSamples,omitempty"`
}

// PipelineSLOSpec defines the desired SLO policy for RiftPlane.
type PipelineSLOSpec struct {
	// AvailabilityTarget is the target availability ratio as a decimal string.
	// +kubebuilder:default="0.995"
	// +optional
	AvailabilityTarget string `json:"availabilityTarget,omitempty"`

	// FastLaneP99Ms is the p99 latency target in milliseconds for the fast lane.
	// +kubebuilder:default=1500
	// +kubebuilder:validation:Minimum=1
	// +optional
	FastLaneP99Ms int `json:"fastLaneP99Ms,omitempty"`

	// PrometheusURL is the base URL of the Prometheus server to query.
	// +kubebuilder:validation:MinLength=1
	PrometheusURL string `json:"prometheusURL"`

	// EvaluationIntervalSeconds sets how often the operator evaluates the SLO.
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=1
	// +optional
	EvaluationIntervalSeconds int `json:"evaluationIntervalSeconds,omitempty"`

	// ArgoAppRef identifies the Argo CD Application to protect.
	ArgoAppRef ArgoAppRef `json:"argoAppRef"`

	// ThrottleConfigMapRef identifies the gateway tenant throttle ConfigMap.
	// +optional
	ThrottleConfigMapRef ConfigMapRef `json:"throttleConfigMapRef,omitempty"`

	// BurnRateWindows configures critical and warning burn-rate alert windows.
	// +optional
	BurnRateWindows BurnRateWindows `json:"burnRateWindows,omitempty"`

	// TenantThrottle configures automatic per-tenant throttling thresholds.
	// +optional
	TenantThrottle TenantThrottleSpec `json:"tenantThrottle,omitempty"`
}

// PipelineSLOStatus defines the observed state of PipelineSLO.
type PipelineSLOStatus struct {
	// Phase is the current SLO health phase.
	// +optional
	Phase PipelineSLOPhase `json:"phase,omitempty"`

	// LastEvaluatedAt is the timestamp of the most recent SLO evaluation.
	// +optional
	LastEvaluatedAt *metav1.Time `json:"lastEvaluatedAt,omitempty"`

	// CriticalBurnShort is the latest short-window error rate for critical burn.
	// +optional
	CriticalBurnShort string `json:"criticalBurnShort,omitempty"`

	// CriticalBurnLong is the latest long-window error rate for critical burn.
	// +optional
	CriticalBurnLong string `json:"criticalBurnLong,omitempty"`

	// WarningBurnShort is the latest short-window error rate for warning burn.
	// +optional
	WarningBurnShort string `json:"warningBurnShort,omitempty"`

	// WarningBurnLong is the latest long-window error rate for warning burn.
	// +optional
	WarningBurnLong string `json:"warningBurnLong,omitempty"`

	// FastLaneP99Ms is the latest observed fast-lane p99 latency in milliseconds.
	// +optional
	FastLaneP99Ms int `json:"fastLaneP99Ms,omitempty"`

	// RolledBackFromRevision is the Argo CD revision that was rolled back.
	// +optional
	RolledBackFromRevision string `json:"rolledBackFromRevision,omitempty"`

	// RolledBackToRevision is the Argo CD revision rolled back to.
	// +optional
	RolledBackToRevision string `json:"rolledBackToRevision,omitempty"`

	// ThrottledTenants lists tenant IDs currently throttled by the operator.
	// +optional
	ThrottledTenants []string `json:"throttledTenants,omitempty"`

	// Conditions represent the latest available observations of the SLO state.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=pslo
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=`.spec.availabilityTarget`
// +kubebuilder:printcolumn:name="P99(ms)",type=integer,JSONPath=`.status.fastLaneP99Ms`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// PipelineSLO is the Schema for the pipelineslos API.
type PipelineSLO struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PipelineSLOSpec   `json:"spec,omitempty"`
	Status PipelineSLOStatus `json:"status,omitempty"`
}

// ApplyDefaults populates zero-value fields with ADR-008 defaults.
func (s *PipelineSLO) ApplyDefaults() {
	if s.Spec.AvailabilityTarget == "" {
		s.Spec.AvailabilityTarget = "0.995"
	}
	if s.Spec.FastLaneP99Ms == 0 {
		s.Spec.FastLaneP99Ms = 1500
	}
	if s.Spec.EvaluationIntervalSeconds == 0 {
		s.Spec.EvaluationIntervalSeconds = 30
	}
	if s.Spec.ArgoAppRef.Namespace == "" {
		s.Spec.ArgoAppRef.Namespace = "argocd"
	}
	if s.Spec.ThrottleConfigMapRef.Name == "" {
		s.Spec.ThrottleConfigMapRef.Name = "riftplane-tenant-throttles"
	}
	if s.Spec.ThrottleConfigMapRef.Namespace == "" {
		s.Spec.ThrottleConfigMapRef.Namespace = "riftplane"
	}
	if s.Spec.BurnRateWindows.Critical.ShortWindow == "" {
		s.Spec.BurnRateWindows.Critical.ShortWindow = "5m"
	}
	if s.Spec.BurnRateWindows.Critical.LongWindow == "" {
		s.Spec.BurnRateWindows.Critical.LongWindow = "1h"
	}
	if s.Spec.BurnRateWindows.Critical.BurnRate == "" {
		s.Spec.BurnRateWindows.Critical.BurnRate = "14.4"
	}
	if s.Spec.BurnRateWindows.Warning.ShortWindow == "" {
		s.Spec.BurnRateWindows.Warning.ShortWindow = "30m"
	}
	if s.Spec.BurnRateWindows.Warning.LongWindow == "" {
		s.Spec.BurnRateWindows.Warning.LongWindow = "6h"
	}
	if s.Spec.BurnRateWindows.Warning.BurnRate == "" {
		s.Spec.BurnRateWindows.Warning.BurnRate = "6.0"
	}
	if s.Spec.TenantThrottle.MinTrafficShare == "" {
		s.Spec.TenantThrottle.MinTrafficShare = "0.50"
	}
	if s.Spec.TenantThrottle.MaxInflight == 0 {
		s.Spec.TenantThrottle.MaxInflight = 4
	}
	if s.Spec.TenantThrottle.MinSamples == 0 {
		s.Spec.TenantThrottle.MinSamples = 20
	}
}

// +kubebuilder:object:root=true

// PipelineSLOList contains a list of PipelineSLO.
type PipelineSLOList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PipelineSLO `json:"items"`
}
