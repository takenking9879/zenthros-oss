// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"fmt"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8s"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec/fingerprint"
)

// A job runs in this cluster as one object, by one path for either kind: a
// Job as the batch/v1 Job the agent builds (k8s.BuildJob), a Manifest as the
// object its user wrote (buildManifest). Either is applied and adopted alike
// (apply), read by its kind's profile (framework.Registry: its state, pods,
// events and log), cancelled and listed alike, and named by one handle.

// batchJob is the kind a Job runs as. Its profile is the chart's
// (frameworks/batch.job.yaml): the agent does not start without it.
var batchJob = batchv1.SchemeGroupVersion.WithKind("Job")

// runs are the kinds this agent runs, with the resource each creates.
// Discovery declares one with a resource only when the cluster serves it and
// the agent may create it. A Manifest creates whatever its user wrote: it is
// always declared, what it may create is whatever RBAC the admin granted,
// and a refusal reaches the user as the API server wrote it.
var runs = []struct {
	kind     string
	resource schema.GroupVersionResource
}{
	{kind: v1.WorkloadKindJob, resource: batchv1.SchemeGroupVersion.WithResource("jobs")},
	{kind: v1.WorkloadKindManifest},
}

// ref is the object a handle names.
type ref struct {
	gvk             schema.GroupVersionKind
	namespace, name string
}

func (r ref) String() string {
	return r.gvk.Kind + " " + r.namespace + "/" + r.name
}

// handlePrefix starts every handle this agent issues.
const handlePrefix = "object:"

// handleOf is object:<group>/<version>/<kind>/<namespace>/<name>; the core
// group is empty.
func handleOf(r ref) string {
	return handlePrefix + strings.Join([]string{r.gvk.Group, r.gvk.Version, r.gvk.Kind, r.namespace, r.name}, "/")
}

// parseHandle reads the object a handle names.
func parseHandle(h string) (ref, error) {
	rest, ok := strings.CutPrefix(h, handlePrefix)
	parts := strings.Split(rest, "/")
	if !ok || len(parts) != 5 || parts[1] == "" || parts[2] == "" || parts[3] == "" || parts[4] == "" {
		return ref{}, fmt.Errorf("%w: handle %q names no object this agent runs (want %s<group>/<version>/<kind>/<namespace>/<name>)", backend.ErrInvalid, h, handlePrefix)
	}
	return ref{
		gvk:       schema.GroupVersionKind{Group: parts[0], Version: parts[1], Kind: parts[2]},
		namespace: parts[3],
		name:      parts[4],
	}, nil
}

func objectFor(r ref) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(r.gvk)
	u.SetNamespace(r.namespace)
	u.SetName(r.name)
	return u
}

// desired is the object the job runs as, by its kind.
func (e *Executor) desired(ctx context.Context, spec jobspec.JobSpec) (*unstructured.Unstructured, error) {
	if spec.Kind == v1.WorkloadKindManifest {
		return buildManifest(e.frameworks, spec)
	}
	job := k8s.BuildJob(spec)
	if _, _, gpus := v1.SizesOf(spec.Workers, spec.Compute); gpus > 0 {
		class, err := e.gpuRuntimeClass(ctx)
		if err != nil {
			return nil, err
		}
		job.Spec.Template.Spec.RuntimeClassName = class
	}
	return jobObject(job), nil
}

// gpuRuntimeClass is the RuntimeClass of a pod that asks for GPUs: NVIDIA's,
// where the cluster has it. Where it is not its nodes' default runtime (k3s),
// the pod got its GPU of the device plugin and saw no GPU. Where the cluster
// has none, the nodes' own runtime shows it.
func (e *Executor) gpuRuntimeClass(ctx context.Context) (*string, error) {
	name := "nvidia"
	if err := e.client.Get(ctx, client.ObjectKey{Name: name}, &nodev1.RuntimeClass{}); apierrors.IsNotFound(err) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("get RuntimeClass %s: %w", name, err)
	}
	return &name, nil
}

// jobObject is the batch/v1 Job a Job runs as, unstructured.
func jobObject(job *batchv1.Job) *unstructured.Unstructured {
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(job)
	if err != nil {
		panic(err) // a core type always converts
	}
	obj := &unstructured.Unstructured{Object: raw}
	obj.SetGroupVersionKind(batchJob)
	return obj
}

// apply makes the job's object, or adopts the one this job made before: an
// object of the name some other job made, or none, is refused, and so is
// one this job made from another spec (fingerprint.Mismatch). The apply is
// server-side and never forced: a field another manager owns is a conflict
// the user reads.
func (e *Executor) apply(ctx context.Context, spec jobspec.JobSpec) (string, error) {
	desired, err := e.desired(ctx, spec)
	if err != nil {
		return "", err
	}
	gvk := desired.GroupVersionKind()
	mapping, err := e.client.RESTMapper().RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		// NoMatch: the cluster does not serve the kind (no CRD, no operator).
		return "", err
	}
	if mapping.Scope.Name() != meta.RESTScopeNameNamespace {
		return "", invalidManifest("%s is cluster-scoped: a Manifest runs namespaced objects in the job's namespace %q", gvk.GroupKind(), spec.Namespace)
	}
	if err := e.refuseUserAccounts(ctx, desired); err != nil {
		return "", err
	}
	if err := e.existingIsThere(ctx, spec); err != nil {
		return "", err
	}
	r := ref{gvk: gvk, namespace: desired.GetNamespace(), name: desired.GetName()}
	existing := objectFor(r)
	err = e.client.Get(ctx, client.ObjectKeyFromObject(existing), existing)
	switch {
	case apierrors.IsNotFound(err):
		if err := e.client.Apply(ctx, client.ApplyConfigurationFromUnstructured(desired), client.FieldOwner(fieldOwner)); err != nil {
			return "", fmt.Errorf("apply %s: %w", r, err)
		}
		e.logger.Info("applied", "kind", gvk.String(), "namespace", r.namespace, "name", r.name)
	case err != nil:
		return "", fmt.Errorf("get %s: %w", r, err)
	case existing.GetLabels()[k8spod.LabelJobID] != desired.GetLabels()[k8spod.LabelJobID]:
		// An earlier job of this name applied it (N11), or someone else:
		// adopting it would run that object as this job's.
		whose := fmt.Sprintf("job %q", existing.GetLabels()[k8spod.LabelJobID])
		if existing.GetLabels()[k8spod.LabelJobID] == "" {
			whose = "no Zenthros job"
		}
		return "", fmt.Errorf("%w: %s belongs to %s, not this one (%q); delete it or give the job another name",
			backend.ErrSpecMismatch, r, whose, desired.GetLabels()[k8spod.LabelJobID])
	default:
		if mismatch := fingerprint.Mismatch(existing.GetAnnotations(), desired.GetAnnotations()); mismatch != nil {
			return "", mismatch
		}
		e.logger.Info("already applied, reconciled idempotently", "kind", gvk.String(), "namespace", r.namespace, "name", r.name)
	}
	return handleOf(r), nil
}

// read reads the object, from the status cache when the agent has one, and
// its state by its profile under the job's override
// (framework.Registry.State).
func (e *Executor) read(ctx context.Context, reads client.Client, r ref) (*unstructured.Unstructured, backend.JobState, error) {
	obj := objectFor(r)
	if err := reads.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		return nil, backend.JobState{}, fmt.Errorf("get %s: %w", r, err)
	}
	return obj, e.frameworks.State(obj, readOverride(obj)), nil
}

// pods are the object's pods (framework.Registry.Pods): those of its job's
// label from cached, else those the apiserver says it owns.
func (e *Executor) pods(ctx context.Context, cached client.Reader, obj *unstructured.Unstructured) ([]corev1.Pod, error) {
	return e.frameworks.Pods(ctx, cached, recordingAPIClient{Client: e.client}, obj, readOverride(obj).LogSelector)
}

// cachedReads reads what the status cache holds (the objects and pods the
// agent made) from it and events through the agent's event cache; it asks
// the apiserver for everything else, and for an object the cache does not
// hold yet (just created): not found there is not found.
type cachedReads struct {
	client.Client
	cache  client.Reader
	events *eventCache
}

func (c cachedReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.cache.Get(ctx, key, obj, opts...); err == nil {
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c cachedReads) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	switch typed := list.(type) {
	case *corev1.PodList:
		return c.cache.List(ctx, list, opts...)
	case *corev1.EventList:
		if c.events != nil {
			return c.events.list(ctx, c.Client, typed, opts...)
		}
	}
	return c.Client.List(ctx, list, opts...)
}
