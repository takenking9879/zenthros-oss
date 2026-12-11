// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"context"
	"fmt"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
)

func owned(kind, apiVersion, name string, uid types.UID) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: apiVersion, Kind: kind, Name: name, UID: uid}}
}

func pod(name string, labels map[string]string, owners []metav1.OwnerReference, age time.Duration) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: name, Labels: labels, OwnerReferences: owners, CreationTimestamp: metav1.NewTime(time.Now().Add(-age))},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
	}
}

func widget() *unstructured.Unstructured {
	root := &unstructured.Unstructured{}
	root.SetAPIVersion("e2e.zenthros.ai/v1")
	root.SetKind("Widget")
	root.SetNamespace("tenant-a")
	root.SetName("train")
	root.SetUID("uid-widget")
	root.SetLabels(map[string]string{k8spod.LabelJobID: "job-1"})
	return root
}

func names(pods []corev1.Pod) string {
	var out []string
	for _, p := range pods {
		out = append(out, p.Name)
	}
	return fmt.Sprint(out)
}

// Without the job's label on them, the object's pods are found through the
// owner chain (object -> batch Job -> pod here), newest first, and never a
// neighbour's; a logSelector picks instead.
func TestPodsFollowTheOwnerChain(t *testing.T) {
	root := widget()
	middle := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "train-worker", UID: "uid-job",
		OwnerReferences: owned("Widget", "e2e.zenthros.ai/v1", "train", "uid-widget")}}
	direct := pod("train-master-0", nil, owned("Widget", "e2e.zenthros.ai/v1", "train", "uid-widget"), time.Minute)
	chained := pod("train-worker-abc", nil, owned("Job", "batch/v1", "train-worker", "uid-job"), 0)
	neighbour := pod("other-0", nil, owned("Job", "batch/v1", "other", "uid-other"), 0)
	scheme := testutil.Scheme(t, corev1.AddToScheme, batchv1.AddToScheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(root, middle, direct, chained, neighbour).Build()

	pods, err := registryOf(t, Adapters{}).Pods(context.Background(), c, c, root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(pods); got != "[train-worker-abc train-master-0]" {
		t.Fatalf("pods = %s, want the chained and the direct pod, newest first", got)
	}
	selected, err := registryOf(t, Adapters{}).Pods(context.Background(), c, c, root, &metav1.LabelSelector{MatchLabels: map[string]string{"role": "none"}})
	if err != nil || len(selected) != 0 {
		t.Fatalf("logSelector matched %v, %v", selected, err)
	}
}

// liveRefuses fails every read: what a test asks of it reached the
// apiserver.
type liveRefuses struct{ client.Reader }

func (liveRefuses) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return fmt.Errorf("the apiserver was asked")
}

func (liveRefuses) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return fmt.Errorf("the apiserver was asked")
}

// The pods that carry the job's label are the object's, read from the
// status cache alone: a steady poll walks no owner chain on the apiserver.
func TestPodsOfTheJobsLabelAskTheApiserverNothing(t *testing.T) {
	root := widget()
	labelled := pod("train-0", map[string]string{k8spod.LabelJobID: "job-1"}, nil, 0)
	another := pod("other-0", map[string]string{k8spod.LabelJobID: "job-2"}, nil, 0)
	scheme := testutil.Scheme(t, corev1.AddToScheme)
	cached := fake.NewClientBuilder().WithScheme(scheme).WithObjects(labelled, another).Build()
	pods, err := registryOf(t, Adapters{}).Pods(context.Background(), cached, liveRefuses{}, root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(pods); got != "[train-0]" {
		t.Fatalf("pods = %s, want the labelled one", got)
	}
}

// A kind whose pods the agent labels (its profile has pod templates) has
// none until its operator makes them: a poll while it waits walks no owner
// chain on the apiserver.
func TestPodsOfALabelledKindNotMadeYetAskTheApiserverNothing(t *testing.T) {
	r := registryOf(t, Adapters{}, `{group: e2e.zenthros.ai, kind: Widget, resource: widgets, podTemplates: [{path: spec.template}]}`)
	cached := fake.NewClientBuilder().WithScheme(testutil.Scheme(t, corev1.AddToScheme)).Build()
	pods, err := r.Pods(context.Background(), cached, liveRefuses{}, widget(), nil)
	if err != nil || len(pods) != 0 {
		t.Fatalf("pods = %v, %v; want none, from the cache alone", pods, err)
	}
}

// A re-run makes the job's object again under its name while the one
// deleted before it still has pods with the job's label: those are not this
// object's (N12). A pod its operator makes through another object is.
func TestPodsOfAnObjectDeletedBeforeThisOneAreNotItsOwn(t *testing.T) {
	root := widget()
	label := map[string]string{k8spod.LabelJobID: "job-1"}
	controlled := func(name string, uid types.UID) []metav1.OwnerReference {
		return []metav1.OwnerReference{{APIVersion: "e2e.zenthros.ai/v1", Kind: "Widget", Name: name, UID: uid, Controller: ptr.To(true)}}
	}
	own := pod("train-new", label, controlled("train", "uid-widget"), 0)
	before := pod("train-old", label, controlled("train", "uid-deleted"), time.Minute)
	made := pod("train-worker-0", label, []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "train", UID: "uid-other", Controller: ptr.To(true)}}, 0)
	c := fake.NewClientBuilder().WithScheme(testutil.Scheme(t, corev1.AddToScheme)).WithObjects(own, before, made).Build()

	pods, err := registryOf(t, Adapters{}).Pods(context.Background(), c, liveRefuses{}, root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(pods); got != "[train-new train-worker-0]" && got != "[train-worker-0 train-new]" {
		t.Fatalf("pods = %s, want this Widget's and the one another object made for it", got)
	}
}
