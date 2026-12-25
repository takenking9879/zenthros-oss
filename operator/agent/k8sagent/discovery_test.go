// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/capability"
)

func fakeDiscovery(served map[string][]string, denied map[string]bool) *discovery {
	return &discovery{
		served: func(_ context.Context, gv string) ([]metav1.APIResource, error) {
			names, ok := served[gv]
			if !ok {
				return nil, apierrors.NewNotFound(schema.GroupResource{}, gv)
			}
			out := make([]metav1.APIResource, 0, len(names))
			for _, n := range names {
				out = append(out, metav1.APIResource{Name: n})
			}
			return out, nil
		},
		allowed: func(_ context.Context, _, resource string) (bool, error) { return !denied[resource], nil },
		version: func() string { return "v1.34.1" },
		nodes:   func(context.Context) ([]capability.Node, error) { return nil, nil },
	}
}

// Job is declared when the cluster serves batch Jobs and the agent may
// create them: an RBAC gap hides the kind instead of failing every submit.
// Manifest is always declared: what it may create is per resource, and a
// refusal is the API server's own text. An operator installed adds no kind:
// its objects are Manifests.
func TestDiscoverKindsFromAPIResources(t *testing.T) {
	for name, tc := range map[string]struct {
		served map[string][]string
		denied map[string]bool
		want   []string
	}{
		"batch jobs": {
			served: map[string][]string{"batch/v1": {"jobs"}},
			want:   []string{v1.WorkloadKindJob, v1.WorkloadKindManifest},
		},
		"an operator besides": {
			served: map[string][]string{"batch/v1": {"jobs"}, "ray.io/v1": {"rayjobs", "rayclusters"}},
			want:   []string{v1.WorkloadKindJob, v1.WorkloadKindManifest},
		},
		"agent may not create jobs": {
			served: map[string][]string{"batch/v1": {"jobs"}},
			denied: map[string]bool{"jobs": true},
			want:   []string{v1.WorkloadKindManifest},
		},
	} {
		t.Run(name, func(t *testing.T) {
			set, host := fakeDiscovery(tc.served, tc.denied).declare(context.Background())
			if got := set.Kinds(); !slices.Equal(got, tc.want) {
				t.Fatalf("kinds = %v, want %v", got, tc.want)
			}
			for _, w := range set {
				if w.Lifecycle != capability.RunToCompletion || w.DefaultRuntime != capability.RuntimeKubernetes {
					t.Fatalf("declaration %+v", w)
				}
			}
			if host.OSVersion != "v1.34.1" {
				t.Fatalf("host = %+v", host)
			}
		})
	}
}

// When the API server cannot be reached the agent keeps what it declared
// last rather than declaring nothing.
func TestDiscoveryKeepsLastDeclarationWhenUnreachable(t *testing.T) {
	d := fakeDiscovery(map[string][]string{"batch/v1": {"jobs"}}, nil)
	first, _ := d.declare(context.Background())
	d.checked, d.tried = d.checked.Add(-2*discoveryInterval), d.tried.Add(-2*discoveryInterval)
	d.served = func(context.Context, string) ([]metav1.APIResource, error) {
		return nil, errors.New("dial tcp 10.43.0.1:443: connect: connection refused")
	}
	d.declare(context.Background())
	d.settle()
	again, _ := d.declare(context.Background())
	if !slices.Equal(first.Kinds(), again.Kinds()) || len(again) == 0 {
		t.Fatalf("after an unreachable refresh kinds = %v, want %v", again.Kinds(), first.Kinds())
	}
}

// Every kind the API accepts is one this agent runs, and only a Manifest
// has no resource for discovery to check.
func TestEveryKindIsRun(t *testing.T) {
	for _, kind := range []string{v1.WorkloadKindJob, v1.WorkloadKindManifest} {
		i := slices.IndexFunc(runs, func(k struct {
			kind     string
			resource schema.GroupVersionResource
		}) bool {
			return k.kind == kind
		})
		if i < 0 {
			t.Fatalf("the agent does not run %s", kind)
		}
		if runs[i].resource.Empty() != (kind == v1.WorkloadKindManifest) {
			t.Fatalf("%s's resource is %v", kind, runs[i].resource)
		}
	}
}

// handleFor is the handle of gvk's object namespace/name.
func handleFor(gvk schema.GroupVersionKind, namespace, name string) string {
	return handleOf(ref{gvk: gvk, namespace: namespace, name: name})
}

// A handle names the object it was issued for, of any kind; a malformed one,
// or one of no object (an old job:ns/name), is ErrInvalid, never a lookup of
// another object.
func TestAHandleNamesItsObject(t *testing.T) {
	for _, gvk := range []schema.GroupVersionKind{batchJob, {Group: "kubeflow.org", Version: "v1", Kind: "PyTorchJob"}, {Version: "v1", Kind: "ConfigMap"}} {
		want := ref{gvk: gvk, namespace: "tenant-a", name: "train"}
		if got, err := parseHandle(handleOf(want)); err != nil || got != want {
			t.Fatalf("%s handle -> %+v err=%v", gvk, got, err)
		}
	}
	for _, h := range []string{"job:tenant-a/train", "tenant-a/train", handlePrefix + "batch/v1/Job/tenant-a", handlePrefix + "batch//Job/tenant-a/train"} {
		if _, err := parseHandle(h); !errors.Is(err, backend.ErrInvalid) {
			t.Fatalf("handle %q: err = %v, want ErrInvalid", h, err)
		}
	}
}

// The declaration's host carries the nodes a job can land on (targets()
// shows a cluster by node). A read of the nodes that fails (a chart from
// before the agent read nodes, an API server that times out) keeps the
// nodes declared last and never hides the kinds.
func TestTheDeclarationCarriesTheNodesAndKeepsTheLastOnes(t *testing.T) {
	d := fakeDiscovery(map[string][]string{"batch/v1": {"jobs"}}, nil)
	nodes := []capability.Node{{Name: "big", MilliCPU: 8000, FreeMilliCPU: 4000}}
	d.nodes = func(context.Context) ([]capability.Node, error) { return nodes, nil }
	if _, host := d.declare(context.Background()); !reflect.DeepEqual(host.Nodes, nodes) {
		t.Fatalf("nodes = %+v, want %+v", host.Nodes, nodes)
	}
	d.checked, d.tried = d.checked.Add(-2*discoveryInterval), d.tried.Add(-2*discoveryInterval)
	d.nodes = func(context.Context) ([]capability.Node, error) {
		return nil, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "", errors.New("no list"))
	}
	d.declare(context.Background())
	d.settle()
	set, host := d.declare(context.Background())
	if !reflect.DeepEqual(host.Nodes, nodes) || !slices.Contains(set.Kinds(), v1.WorkloadKindJob) {
		t.Fatalf("after a failed read: nodes = %+v, kinds = %v", host.Nodes, set.Kinds())
	}
	if !d.checked.After(time.Now().Add(-time.Minute)) {
		t.Fatalf("a failed node read must not stop the refresh of the kinds")
	}
}

// A refresh that stalls on the API server does not hold up the heartbeat or
// a Submit: they get the last declaration at once, and the refresh lands
// when it ends (discovery held the lock they wait
// on, with calls that ignore their context).
func TestAStalledRefreshDoesNotHoldUpTheDeclaration(t *testing.T) {
	d := fakeDiscovery(map[string][]string{"batch/v1": {"jobs"}}, nil)
	first, _ := d.declare(context.Background())
	stall := make(chan struct{})
	served := d.served
	d.served = func(ctx context.Context, gv string) ([]metav1.APIResource, error) {
		<-stall
		return served(ctx, gv)
	}
	d.checked, d.tried = d.checked.Add(-2*discoveryInterval), d.tried.Add(-2*discoveryInterval)
	answered := make(chan capability.Set)
	go func() {
		set, _ := d.declare(context.Background())
		answered <- set
	}()
	select {
	case set := <-answered:
		if !slices.Equal(set.Kinds(), first.Kinds()) {
			t.Fatalf("kinds %v, want the last %v", set.Kinds(), first.Kinds())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the declaration waited on a stalled refresh")
	}
	close(stall)
	d.settle()
	if !d.checked.After(time.Now().Add(-time.Minute)) {
		t.Fatal("the refresh did not land once the API server answered")
	}
}

// A group that fails or hangs (an API server overloaded, a webhook slow)
// does not take its kinds with it: a group that answered something other
// than 404 keeps the kinds it declared last, and one that does not answer
// within its deadline counts as failed (K8/06#4/c4-A6). With no earlier
// declaration nothing is declared yet.
func TestAFailingGroupKeepsItsKinds(t *testing.T) {
	healthy := fakeDiscovery(map[string][]string{"batch/v1": {"jobs"}}, nil).served
	release := make(chan struct{})
	defer close(release)
	for name, broken := range map[string]func(context.Context, string) ([]metav1.APIResource, error){
		"503": func(ctx context.Context, gv string) ([]metav1.APIResource, error) {
			if gv == "batch/v1" {
				return nil, apierrors.NewServiceUnavailable("batch/v1 down")
			}
			return healthy(ctx, gv)
		},
		"hang": func(ctx context.Context, gv string) ([]metav1.APIResource, error) {
			if gv == "batch/v1" {
				<-release // ServerResourcesForGroupVersion ignores ctx
			}
			return healthy(ctx, gv)
		},
	} {
		t.Run(name, func(t *testing.T) {
			// Its own: the hung group's goroutine outlives its case.
			d := fakeDiscovery(map[string][]string{"batch/v1": {"jobs"}}, nil)
			d.settle()
			if set, _ := d.declare(context.Background()); !slices.Contains(set.Kinds(), v1.WorkloadKindJob) {
				t.Fatalf("first declaration %v lacks Job", set)
			}
			d.served = broken
			start := time.Now()
			if kinds, _ := d.discover(context.Background()); !slices.Contains(kinds, v1.WorkloadKindJob) {
				t.Fatalf("with batch/v1 failing discovery = %v, want Job kept", kinds)
			}
			if took := time.Since(start); took > discoveryGroupTimeout+time.Second {
				t.Fatalf("one hung group held discovery %s", took)
			}

			// With none declared yet, a group that failed leaves the
			// declaration unknown: the kinds that answered alone would
			// read as an answer that the group's kinds are not there,
			// and the controller filtered this backend out for them.
			fresh := fakeDiscovery(nil, nil)
			fresh.served = broken
			if kinds, ok := fresh.discover(context.Background()); ok || len(kinds) != 0 {
				t.Fatalf("with no earlier declaration a failing group declared %v ok=%v, want none", kinds, ok)
			}
		})
	}
}
