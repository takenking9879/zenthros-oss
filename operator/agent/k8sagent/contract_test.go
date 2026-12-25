// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/takenking9879/zenthros-oss/operator/agent/executortest"
	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8s"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// jobEnds ends the batch/v1 Job behind handle by condition; with reason,
// its pod first, whose container exited 137 for that reason (the kubelet's
// word: "OOMKilled" when the kernel killed it for memory).
func jobEnds(container, condition, reason string) func(t *testing.T, e executortest.Executor, handle string) {
	return func(t *testing.T, e executortest.Executor, handle string) {
		ctx := context.Background()
		k := e.(*Executor)
		r, err := parseHandle(handle)
		if err != nil {
			t.Fatal(err)
		}
		job := objectFor(r)
		if err := k.client.Get(ctx, client.ObjectKeyFromObject(job), job); err != nil {
			t.Fatal(err)
		}
		if reason != "" {
			exited := corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: reason}}
			pod := workloadPod(r.name+"-0", map[string]string{k8spod.LabelJobID: job.GetLabels()[k8spod.LabelJobID]}, corev1.PodFailed, exited, container)
			pod.Namespace = r.namespace
			if err := k.client.Create(ctx, pod); err != nil {
				t.Fatal(err)
			}
		}
		if err := unstructured.SetNestedSlice(job.Object, []any{map[string]any{"type": condition, "status": "True"}}, "status", "conditions"); err != nil {
			t.Fatal(err)
		}
		if err := k.client.Status().Update(ctx, job); err != nil {
			t.Fatal(err)
		}
	}
}

func TestK8sagentKeepsTheExecutorContract(t *testing.T) {
	executortest.Contract(t, executortest.Harness{
		New: func(t *testing.T) executortest.Executor { return manifestExecutor(t, nil) },
		Spec: jobspec.JobSpec{ID: "uid-contract", Name: "contract", Namespace: "tenant-default", Tenant: "default",
			Kind: v1.WorkloadKindJob, Image: "team/train:1", Command: []string{"sleep", "300"}},
		End:             jobEnds(k8s.WorkloadContainerName, "Complete", ""),
		Missing:         handleOf(ref{gvk: batchJob, namespace: "tenant-default", name: "never-submitted"}),
		KilledForMemory: jobEnds(k8s.WorkloadContainerName, "Failed", "OOMKilled"),
		Killed:          jobEnds(k8s.WorkloadContainerName, "Failed", "Error"),
		Confirms:        true,
	})
}

// manifestJob is a batch/v1 Job a Manifest applies, by its profile
// (batch.job.yaml).
const manifestJob = `{"apiVersion":"batch/v1","kind":"Job","metadata":{},"spec":{"template":{"spec":{"restartPolicy":"Never",
"containers":[{"name":"main","image":"team/train:1","command":["sleep","300"]}]}}}}`

// A Manifest keeps every executor's promises, adoption by its fingerprint
// among them: the object as the job wrote it, and the code, secrets and env
// injected into it.
func TestK8sagentManifestKeepsTheExecutorContract(t *testing.T) {
	spec := manifestSpec(manifestJob)
	spec.ID, spec.Name = "uid-contract", "contract"
	executortest.Contract(t, executortest.Harness{
		New:             func(t *testing.T) executortest.Executor { return manifestExecutor(t, nil) },
		Spec:            spec,
		End:             jobEnds("main", "Complete", ""),
		Missing:         handleOf(ref{gvk: batchJob, namespace: "tenant-a", name: "never-submitted"}),
		KilledForMemory: jobEnds("main", "Failed", "OOMKilled"),
		Killed:          jobEnds("main", "Failed", "Error"),
		Confirms:        true,
	})
}
