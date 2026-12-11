// SPDX-License-Identifier: Apache-2.0

package kuberay

import (
	"context"
	"fmt"
	"slices"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
)

// submitter is the log source ray-submitter: the log of the pod that runs
// `ray job submit` for a RayJob (KubeRay's K8sJobMode), which follows the
// driver's. It is a pod of the Job the RayJob controls, found by that Job's
// UID: by its name alone, a pod an earlier RayJob of the name left was read.
// It outlives a cluster that shut down after its job. A RayJob with no such
// Job or pod (one sent over HTTP, a pod gone) has no log here: ErrNotHere.
type submitter struct{}

func (submitter) Logs(ctx context.Context, in framework.LogInput, req backend.LogRequest) (<-chan backend.LogChunk, error) {
	obj := in.Object
	var job batchv1.Job
	err := in.Reader.Get(ctx, client.ObjectKey{Namespace: obj.GetNamespace(), Name: obj.GetName()}, &job)
	if apierrors.IsNotFound(err) {
		return nil, framework.ErrNotHere
	}
	if err != nil {
		return nil, fmt.Errorf("get the submitter Job of %s %s/%s: %w", obj.GetKind(), obj.GetNamespace(), obj.GetName(), err)
	}
	if owner := metav1.GetControllerOf(&job); owner == nil || owner.UID != obj.GetUID() {
		return nil, framework.ErrNotHere
	}
	var pods corev1.PodList
	if err := in.Reader.List(ctx, &pods, client.InNamespace(job.Namespace),
		client.MatchingLabels{batchv1.ControllerUidLabel: string(job.UID)}); err != nil {
		return nil, fmt.Errorf("list the submitter pods of %s %s/%s: %w", obj.GetKind(), obj.GetNamespace(), obj.GetName(), err)
	}
	if len(pods.Items) == 0 {
		return nil, framework.ErrNotHere
	}
	// A submitter that failed is tried again in a new pod: the newest is
	// the one that runs.
	pod := slices.MaxFunc(pods.Items, func(a, b corev1.Pod) int {
		return a.CreationTimestamp.Compare(b.CreationTimestamp.Time)
	})
	return in.PodLogs(ctx, &pod, pod.Spec.Containers[0].Name, req)
}
