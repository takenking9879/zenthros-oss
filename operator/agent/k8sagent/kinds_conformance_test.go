// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
	"github.com/takenking9879/zenthros-oss/operator/pkg/checkpoint"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// kindCase is what the conformance test needs of one kind: a spec, how its
// object reports running, and the workload container its profile names.
// Every kind's pods carry the job's label (k8spod.LabelJobID).
type kindCase struct {
	spec      jobspec.JobSpec
	running   func(t *testing.T, c client.Client, spec jobspec.JobSpec)
	container string
}

// podLabels are the labels Zenthros gives every pod of spec's object.
func podLabels(spec jobspec.JobSpec) map[string]string {
	return map[string]string{k8spod.LabelJobID: spec.ID}
}

// pytorchWithTemplate is a PyTorchJob as its user writes it: its master's
// pod template, which the job's code and env go into.
const pytorchWithTemplate = `{"apiVersion":"kubeflow.org/v1","kind":"PyTorchJob","metadata":{},
"spec":{"pytorchReplicaSpecs":{"Master":{"replicas":1,"template":{"spec":{"containers":[{"name":"pytorch","image":"team/train:1"}]}}}}}}`

func kindCases() map[string]kindCase {
	base := func(kind string) jobspec.JobSpec {
		return jobspec.JobSpec{ID: "uid-" + strings.ToLower(kind), Name: "w", Namespace: "tenant-default", Tenant: "default",
			Kind: kind, Image: "team/train:1"}
	}
	batchSpec := base(v1.WorkloadKindJob)
	batchSpec.Command = []string{"python", "main.py"}
	manifest := manifestSpec(pytorchWithTemplate)
	manifest.Namespace = "tenant-default"
	return map[string]kindCase{
		v1.WorkloadKindJob: {
			spec: batchSpec,
			running: func(t *testing.T, c client.Client, spec jobspec.JobSpec) {
				job := &unstructured.Unstructured{}
				job.SetGroupVersionKind(batchJob)
				get(t, c, spec, job)
				if err := unstructured.SetNestedField(job.Object, int64(1), "status", "active"); err != nil {
					t.Fatal(err)
				}
				if err := c.Status().Update(context.Background(), job); err != nil {
					t.Fatal(err)
				}
			},
			container: "workload",
		},
		// A PyTorchJob, by its profile (kubeflow.pytorchjob.yaml).
		v1.WorkloadKindManifest: {
			spec: manifest,
			running: func(t *testing.T, c client.Client, spec jobspec.JobSpec) {
				job := &unstructured.Unstructured{}
				job.SetGroupVersionKind(pytorchJobGVK)
				get(t, c, spec, job)
				if err := unstructured.SetNestedSlice(job.Object, []any{map[string]any{"type": "Running", "status": "True"}}, "status", "conditions"); err != nil {
					t.Fatal(err)
				}
				update(t, c, job)
			},
			container: "pytorch",
		},
	}
}

func get(t *testing.T, c client.Client, spec jobspec.JobSpec, obj client.Object) {
	t.Helper()
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: spec.Namespace, Name: spec.Name}, obj); err != nil {
		t.Fatal(err)
	}
}

func update(t *testing.T, c client.Client, obj client.Object) {
	t.Helper()
	if err := c.Update(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
}

// withUIDs is funcs with what the fake client lacks: a created or applied
// object gets a UID, as the API server gives it. A funcs Create that passes
// on to the client gets none; one that needs it calls testutil.CreateWithUID.
func withUIDs(funcs *interceptor.Funcs) interceptor.Funcs {
	with := interceptor.Funcs{}
	if funcs != nil {
		with = *funcs
	}
	if with.Create == nil {
		with.Create = testutil.CreateWithUID
	}
	if with.Apply == nil {
		with.Apply = testutil.ApplyWithUID
	}
	return with
}

func workloadPod(name string, labels map[string]string, phase corev1.PodPhase, state corev1.ContainerState, container string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "tenant-default", Labels: labels},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: container}}},
		Status: corev1.PodStatus{Phase: phase, ContainerStatuses: []corev1.ContainerStatus{{
			Name: container, State: state, ImageID: "docker.io/team/train@sha256:ab",
		}}},
	}
}

// Every kind the agent runs keeps the same promises, on the one path they
// share: a resubmit adopts its own object, a resumed one too (what the
// controller derives for a run is not the workload's) but not one whose own
// env changed, an apply whose answer was lost
// is its own on the next submit (C-09),
// another job's object of that name is refused (N11); a dead worker of a
// running workload is the native controller's to retry (C-03), a workload
// that cannot pull its image says so (c2-F1#4, RayCluster included), and
// the digest its pods pulled is reported for every kind (c2-F1#5), and a
// cancel deletes only what carries its job ID (K1/06#1).
func TestEveryKindKeepsTheSamePromises(t *testing.T) {
	cases := kindCases()
	for _, k := range runs {
		c, ok := cases[k.kind]
		if !ok {
			t.Fatalf("kind %s has no conformance case", k.kind)
		}
		t.Run(k.kind, func(t *testing.T) {
			ctx := context.Background()
			t.Run("a resubmit adopts its own object", func(t *testing.T) {
				e := manifestExecutor(t, nil)
				first, err := e.Submit(ctx, c.spec, nil)
				if err != nil {
					t.Fatal(err)
				}
				if again, err := e.Submit(ctx, c.spec, nil); err != nil || again != first {
					t.Fatalf("resubmit = %q, %v", again, err)
				}
			})
			t.Run("a resumed job's resubmit adopts its own object", func(t *testing.T) {
				e := manifestExecutor(t, nil)
				first, err := e.Submit(ctx, c.spec, map[string]string{"EPOCHS": "3"})
				if err != nil {
					t.Fatal(err)
				}
				// What the controller derives for a run (its attempt, the
				// checkpoint it resumes from) is not the workload's.
				resumed := map[string]string{"EPOCHS": "3", jobspec.EnvAttempt: "2",
					checkpoint.EnvGeneration: "2", checkpoint.EnvURI: "s3://bucket/ckpt/2"}
				if again, err := e.Submit(ctx, c.spec, resumed); err != nil || again != first {
					t.Fatalf("a resumed resubmit = %q, %v; want it to adopt %q", again, err, first)
				}
				changed := map[string]string{"EPOCHS": "4"}
				if _, err := e.Submit(ctx, c.spec, changed); !errors.Is(err, backend.ErrSpecMismatch) {
					t.Fatalf("a resubmit whose own env changed: err = %v, want ErrSpecMismatch", err)
				}
			})
			t.Run("an apply whose answer was lost is its own on the next submit", func(t *testing.T) {
				answered := false
				lost := &interceptor.Funcs{Apply: func(ctx context.Context, cl client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
					if err := testutil.ApplyWithUID(ctx, cl, obj, opts...); err != nil || answered {
						return err
					}
					answered = true
					return apierrors.NewTimeoutError("the answer was lost", 1)
				}}
				e := manifestExecutor(t, lost)
				if _, err := e.Submit(ctx, c.spec, nil); err == nil {
					t.Fatal("setup: the first apply's answer was not lost")
				}
				if _, err := e.Submit(ctx, c.spec, nil); err != nil {
					t.Fatalf("Submit after a lost apply answer: %v", err)
				}
			})
			t.Run("another job's object of the name is refused", func(t *testing.T) {
				e := manifestExecutor(t, nil)
				earlier := c.spec
				earlier.ID = "uid-earlier"
				if _, err := e.Submit(ctx, earlier, nil); err != nil {
					t.Fatal(err)
				}
				_, err := e.Submit(ctx, c.spec, nil)
				if !errors.Is(err, backend.ErrSpecMismatch) || !strings.Contains(err.Error(), "uid-earlier") {
					t.Fatalf("Submit over another job's object = %v", err)
				}
			})
			t.Run("a cancel deletes its own object and leaves another job's", func(t *testing.T) {
				e := manifestExecutor(t, nil)
				earlier := c.spec
				earlier.ID = "uid-earlier"
				h, err := e.Submit(ctx, earlier, nil)
				if err != nil {
					t.Fatal(err)
				}
				r, err := parseHandle(h)
				if err != nil {
					t.Fatal(err)
				}
				workload := objectFor(r)
				if err := e.Cancel(ctx, h, c.spec.ID); err != nil {
					t.Fatal(err)
				}
				if err := e.client.Get(ctx, client.ObjectKeyFromObject(workload), workload); err != nil {
					t.Fatalf("a cancel of %s deleted uid-earlier's object of the name: %v", c.spec.ID, err)
				}
				if err := e.Cancel(ctx, h, earlier.ID); err != nil {
					t.Fatal(err)
				}
				if err := e.client.Get(ctx, client.ObjectKeyFromObject(workload), workload); !apierrors.IsNotFound(err) {
					t.Fatalf("its own job's cancel left the object: %v", err)
				}
			})
			t.Run("a dead worker of a running workload is retried by its controller", func(t *testing.T) {
				e := manifestExecutor(t, nil)
				h, err := e.Submit(ctx, c.spec, nil)
				if err != nil {
					t.Fatal(err)
				}
				c.running(t, e.client, c.spec)
				exited := corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "Error"}}
				if err := e.client.Create(ctx, workloadPod("w-worker-0", podLabels(c.spec), corev1.PodFailed, exited, c.container)); err != nil {
					t.Fatal(err)
				}
				state, err := e.Status(ctx, h)
				if err != nil || state.Phase != v1.PhaseRunning {
					t.Fatalf("state = %s %+v, %v; want Running", state.Phase, state.Reasons, err)
				}
				if state.ResolvedImage != "docker.io/team/train@sha256:ab" {
					t.Fatalf("resolved image = %q", state.ResolvedImage)
				}
			})
			t.Run("a workload that cannot pull its image says so", func(t *testing.T) {
				e := manifestExecutor(t, nil)
				h, err := e.Submit(ctx, c.spec, nil)
				if err != nil {
					t.Fatal(err)
				}
				pulling := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "pull access denied"}}
				if err := e.client.Create(ctx, workloadPod("w-0", podLabels(c.spec), corev1.PodPending, pulling, c.container)); err != nil {
					t.Fatal(err)
				}
				state, err := e.Status(ctx, h)
				if err != nil || state.Phase != v1.PhaseFailed || len(state.Reasons) == 0 || state.Reasons[0].Code != v1.ReasonImagePullFailed {
					t.Fatalf("state = %s %+v, %v; want Failed IMAGE_PULL_FAILED", state.Phase, state.Reasons, err)
				}
			})
		})
	}
}

// everyCall counts what reaches the cluster's apiserver.
type everyCall struct {
	client.Client
	calls []string
}

func (c *everyCall) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.calls = append(c.calls, fmt.Sprintf("get %T", obj))
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *everyCall) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	c.calls = append(c.calls, fmt.Sprintf("list %T", list))
	return c.Client.List(ctx, list, opts...)
}

// A running workload's 2-second poll asks the apiserver nothing, whatever its
// kind: its object and pods come from the agent's watch (C-11/12). A
// Manifest was once a GET, a LIST of its namespace's pods and a GET of each
// owner up its pods' chains.
func TestARunningWorkloadOfEveryKindIsReadFromTheCache(t *testing.T) {
	cases := kindCases()
	for _, k := range runs {
		c := cases[k.kind]
		t.Run(k.kind, func(t *testing.T) {
			ctx := context.Background()
			e := manifestExecutor(t, nil)
			h, err := e.Submit(ctx, c.spec, nil)
			if err != nil {
				t.Fatal(err)
			}
			c.running(t, e.client, c.spec)
			alive := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
			if err := e.client.Create(ctx, workloadPod("w-0", podLabels(c.spec), corev1.PodRunning, alive, c.container)); err != nil {
				t.Fatal(err)
			}
			e.StatusCache = e.client
			calls := &everyCall{Client: e.client}
			e.client = calls
			state, err := e.Status(ctx, h)
			if err != nil || state.Phase != v1.PhaseRunning {
				t.Fatalf("state = %s, %v", state.Phase, err)
			}
			if len(calls.calls) != 0 {
				t.Fatalf("a steady poll reached the apiserver: %v", calls.calls)
			}
		})
	}
}

// A restarted agent finds the workloads it installed by their job-id label,
// whatever their kind, so its first heartbeat does not report an idle
// cluster running jobs. One that ended is not work.
func TestARestartedAgentFindsTheRunningWorkloadOfEveryKind(t *testing.T) {
	cases := kindCases()
	for _, k := range runs {
		c := cases[k.kind]
		t.Run(k.kind, func(t *testing.T) {
			ctx := context.Background()
			e := manifestExecutor(t, nil)
			c.spec.TargetBackend = "k8s-self"
			h, err := e.Submit(ctx, c.spec, nil)
			if err != nil {
				t.Fatal(err)
			}
			c.running(t, e.client, c.spec)
			jobs, err := e.InstalledJobs(ctx, "k8s-self")
			if err != nil {
				t.Fatal(err)
			}
			if want := []backend.InstalledJob{{JobID: c.spec.ID, Handle: h}}; !slices.Equal(jobs, want) {
				t.Fatalf("installed = %v, want %v", jobs, want)
			}
		})
	}
}

// A cluster can run another agent beside this one (an attached cluster beside
// the hub's own), in the same namespaces. Its workloads are not this agent's: a
// restart tracked them, and a detach then stopped them, running or ended.
func TestAWorkloadOfAnotherBackendIsNotThisAgents(t *testing.T) {
	cases := kindCases()
	for _, k := range runs {
		c := cases[k.kind]
		t.Run(k.kind, func(t *testing.T) {
			ctx := context.Background()
			e := manifestExecutor(t, nil)
			c.spec.TargetBackend = "k8s-other"
			if _, err := e.Submit(ctx, c.spec, nil); err != nil {
				t.Fatal(err)
			}
			c.running(t, e.client, c.spec)
			installed, err := e.InstalledJobs(ctx, "k8s-self")
			if err != nil {
				t.Fatal(err)
			}
			if len(installed) != 0 {
				t.Fatalf("another backend's running workload is this agent's: %v", installed)
			}
			ended, err := e.EndedJobs(ctx, "k8s-self")
			if err != nil {
				t.Fatal(err)
			}
			if len(ended) != 0 {
				t.Fatalf("another backend's workload is listed as this agent's: %v", ended)
			}
			if mine, err := e.InstalledJobs(ctx, "k8s-other"); err != nil || len(mine) != 1 {
				t.Fatalf("its own agent finds %v, %v; want its workload", mine, err)
			}
		})
	}
}

// A kind the agent may not list (custom RBAC without RayJobs) hides only
// that kind: the restarted agent still tracks the workloads of the others,
// and says what it could not list. The tracker only adds, so a partial list
// is no claim that nothing else runs.
func TestAKindTheAgentMayNotListHidesOnlyThatKind(t *testing.T) {
	ctx := context.Background()
	c := kindCases()[v1.WorkloadKindManifest]
	forbidden := &interceptor.Funcs{List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if l, ok := list.(*unstructured.UnstructuredList); ok && l.GetKind() == "RayJobList" {
			return apierrors.NewForbidden(schema.GroupResource{Group: "ray.io", Resource: "rayjobs"}, "", errors.New("rbac"))
		}
		return cl.List(ctx, list, opts...)
	}}
	e := manifestExecutor(t, forbidden)
	c.spec.TargetBackend = "k8s-self"
	h, err := e.Submit(ctx, c.spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	c.running(t, e.client, c.spec)
	jobs, err := e.InstalledJobs(ctx, "k8s-self")
	if want := []backend.InstalledJob{{JobID: c.spec.ID, Handle: h}}; !slices.Equal(jobs, want) {
		t.Fatalf("installed = %v, want %v", jobs, want)
	}
	if !apierrors.IsForbidden(err) {
		t.Fatalf("err = %v, want the RayJob list's Forbidden", err)
	}
}
