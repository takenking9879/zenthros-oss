// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// A job's pod that ends, and its Job with it, wakes the status watcher at
// the Job's change, well before its next 2 s tick: a job on a Kubernetes
// agent waited that tick for its end to reach the hub, and its successor
// for its seat. The end is read from the agent's watch: the apiserver is
// asked nothing more than before. A Job that has not ended wakes no one,
// and a wait that ends stops watching.
func TestAJobThatEndsWakesTheWatcherBeforeItsTick(t *testing.T) {
	job, pod := runningBatchJob("ending", corev1.PodRunning)
	e := newTestExecutor(t, job.DeepCopy(), pod.DeepCopy())
	calls := &apiserverCalls{Client: e.client}
	e.client = calls
	watched := fake.NewClientBuilder().WithScheme(calls.Scheme()).WithObjects(job.DeepCopy(), pod.DeepCopy()).
		WithStatusSubresource(&batchv1.Job{}).Build()
	e.StatusCache = watched
	e.changes = &objectChanges{}
	informers := &informertest.FakeInformers{Scheme: calls.Scheme()}
	kind := &unstructured.Unstructured{}
	kind.SetGroupVersionKind(batchJob)
	if err := e.changes.watchObjects(context.Background(), informers, []client.Object{kind}); err != nil {
		t.Fatal(err)
	}
	jobs, err := informers.FakeInformerFor(context.Background(), kind)
	if err != nil {
		t.Fatal(err)
	}
	asUnstructured := func(obj runtime.Object) *unstructured.Unstructured {
		t.Helper()
		content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
		if err != nil {
			t.Fatal(err)
		}
		u := &unstructured.Unstructured{Object: content}
		u.SetGroupVersionKind(batchJob)
		return u
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ended := e.Ended(ctx, handleFor(batchJob, "tenant-default", "ending"))
	if ended == nil {
		t.Fatal("no wait on the end of a job the agent watches")
	}

	// A change that is not the end.
	before := job.DeepCopy()
	job.Status.Ready = new(int32)
	if err := watched.Status().Update(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	jobs.Update(asUnstructured(before), asUnstructured(job))
	select {
	case <-ended:
		t.Fatal("a Job still running ended its wait")
	case <-time.After(100 * time.Millisecond):
	}

	// The pod ends, and the Job with it.
	before = job.DeepCopy()
	now := job.CreationTimestamp
	job.Status.Active, job.Status.Succeeded = 0, 1
	job.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue, LastTransitionTime: now},
		{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastTransitionTime: now},
	}
	if err := watched.Status().Update(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	changedAt := time.Now()
	jobs.Update(asUnstructured(before), asUnstructured(job))
	select {
	case <-ended:
		if waited := time.Since(changedAt); waited > time.Second {
			t.Fatalf("the end woke the watcher %s after the Job's change, want well before its 2 s tick", waited)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the Job's end did not wake the watcher before its tick")
	}
	if calls.jobGets != 0 || calls.podLists != 0 || calls.evLists != 0 {
		t.Fatalf("waiting on the end reached the apiserver: %d Job GETs, %d pod LISTs, %d event LISTs",
			calls.jobGets, calls.podLists, calls.evLists)
	}
	deadline := time.Now().Add(time.Second)
	for {
		e.changes.mu.Lock()
		left := len(e.changes.waiters)
		e.changes.mu.Unlock()
		if left == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d objects still watched after the end", left)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
