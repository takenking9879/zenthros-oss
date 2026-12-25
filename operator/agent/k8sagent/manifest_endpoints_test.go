// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
)

// endpointFrom travels with the object (the contract annotation), so Status
// reads the URL from the handle alone.
func TestManifestStatusPublishesEndpointsFromTheHandle(t *testing.T) {
	e := manifestExecutor(t, nil)
	ctx := context.Background()
	spec := manifestSpec(`{"apiVersion":"e2e.zenthros.ai/v1","kind":"Widget","metadata":{}}`)
	spec.Manifest.Lifecycle = "Service"
	spec.Manifest.RunningWhen = []v1.ConditionMatch{{Type: "Ready", Status: "True"}}
	spec.Manifest.EndpointFrom = []v1.EndpointSource{{Name: "http", Path: "status.url"}}
	h, err := e.Submit(ctx, spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(widgetGVK)
	if err := e.client.Get(ctx, client.ObjectKey{Namespace: "tenant-a", Name: "train"}, obj); err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedSlice(obj.Object, []any{map[string]any{"type": "Ready", "status": "True"}}, "status", "conditions")
	_ = unstructured.SetNestedField(obj.Object, "http://widget.tenant-a.svc:8080", "status", "url")
	if err := e.client.Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	state, err := e.Status(ctx, h)
	if err != nil || state.Phase != v1.PhaseRunning || len(state.Endpoints) != 1 {
		t.Fatalf("status = %+v, %v", state, err)
	}
	if got := state.Endpoints[0]; got.URL != "http://widget.tenant-a.svc:8080" || got.Scope != v1.EndpointScopeCluster {
		t.Fatalf("endpoint %+v", got)
	}
}
