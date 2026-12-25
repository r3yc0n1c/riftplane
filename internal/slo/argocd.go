package slo

import (
	"context"
	"fmt"
	"sort"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/r3yc0n1c/riftplane/api/v1alpha1"
)

// ArgoApplicationGVK is the GroupVersionKind for Argo CD Application resources.
var ArgoApplicationGVK = schema.GroupVersionKind{
	Group:   "argoproj.io",
	Version: "v1alpha1",
	Kind:    "Application",
}

// ArgoClient rolls back an Argo CD Application to its previous deployed revision.
type ArgoClient interface {
	RollbackToPrevious(ctx context.Context, appRef v1alpha1.ArgoAppRef, alreadyRolledBackFrom string) (fromRev, toRev string, acted bool, err error)
}

// UnstructuredArgoClient implements ArgoClient using controller-runtime with unstructured objects.
type UnstructuredArgoClient struct {
	Client client.Client
}

// NewUnstructuredArgoClient returns an ArgoClient backed by c.
func NewUnstructuredArgoClient(c client.Client) *UnstructuredArgoClient {
	return &UnstructuredArgoClient{Client: c}
}

type historyEntry struct {
	id       int64
	revision string
}

// RollbackToPrevious halts automated sync and triggers a sync to the immediate prior revision in status.history.
func (a *UnstructuredArgoClient) RollbackToPrevious(ctx context.Context, appRef v1alpha1.ArgoAppRef, alreadyRolledBackFrom string) (string, string, bool, error) {
	ns := appRef.Namespace
	if ns == "" {
		ns = "argocd"
	}

	app := &unstructured.Unstructured{}
	app.SetGroupVersionKind(ArgoApplicationGVK)
	if err := a.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: appRef.Name}, app); err != nil {
		return "", "", false, fmt.Errorf("get argocd application %s/%s: %w", ns, appRef.Name, err)
	}

	rawHistory, found, err := unstructured.NestedSlice(app.Object, "status", "history")
	if err != nil {
		return "", "", false, fmt.Errorf("read status.history: %w", err)
	}
	if !found || len(rawHistory) < 2 {
		return "", "", false, nil
	}

	entries := make([]historyEntry, 0, len(rawHistory))
	for _, item := range rawHistory {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		id, _, _ := unstructured.NestedInt64(m, "id")
		rev, _, _ := unstructured.NestedString(m, "revision")
		if rev != "" {
			entries = append(entries, historyEntry{id: id, revision: rev})
		}
	}
	if len(entries) < 2 {
		return "", "", false, nil
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].id < entries[j].id
	})
	fromRev := entries[len(entries)-1].revision
	toRev := entries[len(entries)-2].revision

	if alreadyRolledBackFrom != "" && alreadyRolledBackFrom == fromRev {
		return fromRev, toRev, false, nil
	}

	// Patch 1: disable automated sync while preserving prune, selfHeal, allowEmpty.
	base1 := app.DeepCopy()
	if err := unstructured.SetNestedField(app.Object, false, "spec", "syncPolicy", "automated", "enabled"); err != nil {
		return fromRev, toRev, false, fmt.Errorf("disable automated sync: %w", err)
	}
	if err := a.Client.Patch(ctx, app, client.MergeFrom(base1)); err != nil {
		return fromRev, toRev, false, fmt.Errorf("patch syncPolicy.automated.enabled=false: %w", err)
	}

	// Patch 2: pin spec.source.targetRevision and trigger immediate rollback sync via operation.sync.revision.
	base2 := app.DeepCopy()
	if err := unstructured.SetNestedField(app.Object, toRev, "spec", "source", "targetRevision"); err != nil {
		return fromRev, toRev, false, fmt.Errorf("set targetRevision: %w", err)
	}
	if err := unstructured.SetNestedField(app.Object, toRev, "operation", "sync", "revision"); err != nil {
		return fromRev, toRev, false, fmt.Errorf("set operation.sync.revision: %w", err)
	}
	if err := a.Client.Patch(ctx, app, client.MergeFrom(base2)); err != nil {
		return fromRev, toRev, false, fmt.Errorf("patch rollback revision: %w", err)
	}

	return fromRev, toRev, true, nil
}
