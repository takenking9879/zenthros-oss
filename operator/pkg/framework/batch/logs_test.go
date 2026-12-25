// SPDX-License-Identifier: Apache-2.0

package batch

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/logsourcetest"
)

// jobWorld is a Job tried twice: its first pod failed, its second runs.
type jobWorld struct {
	*logsourcetest.Container
	pods []corev1.Pod
}

func newJobWorld() jobWorld {
	pod := func(name string, at time.Time) corev1.Pod {
		return corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "tenant-a", CreationTimestamp: metav1.NewTime(at)},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "workload"}}}}
	}
	// Newest first, as framework.Registry.Pods gives them.
	return jobWorld{Container: logsourcetest.NewContainer(), pods: []corev1.Pod{pod("train-b", time.Now()), pod("train-a", time.Now().Add(-time.Minute))}}
}

func (w jobWorld) Input() framework.LogInput {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("batch/v1")
	obj.SetKind("Job")
	obj.SetNamespace("tenant-a")
	obj.SetName("train")
	return framework.LogInput{Object: obj, Logger: logr.Discard(),
		Pods: func(context.Context) ([]corev1.Pod, error) { return w.pods, nil },
		PodLogs: func(ctx context.Context, pod *corev1.Pod, container string, req backend.LogRequest) (<-chan backend.LogChunk, error) {
			if pod.Name != "train-b" || container != "workload" {
				return nil, errors.New("read " + pod.Name + "/" + container + ", not the newest pod's workload")
			}
			return w.PodLogs(ctx, pod, container, req)
		}}
}

// A Job's log is its program's, line for line, as on any machine.
func (jobWorld) Line(text string) string { return text }

func TestTheNewestPodKeepsTheLogSourceContract(t *testing.T) {
	logsourcetest.Contract(t, newestPod{}, func(t *testing.T) logsourcetest.World { return newJobWorld() })
}

func TestAJobWithNoPodYetHasNoLog(t *testing.T) {
	w := newJobWorld()
	w.pods = nil
	if _, err := (newestPod{}).Logs(context.Background(), w.Input(), backend.LogRequest{TailLines: -1}); err == nil {
		t.Fatal("a Job with no pod read a log")
	}
}

// The Job's profile reads its log from the newest pod, not every pod's
// containers prefixed.
func TestAJobsLogIsItsNewestPods(t *testing.T) {
	w := newJobWorld()
	w.Write("one\n")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	chunks, err := registry(t).Logs(ctx, w.Input(), backend.LogRequest{TailLines: -1, HistoryBytes: backend.AllHistory})
	if err != nil {
		t.Fatal(err)
	}
	got := ""
	for c := range chunks {
		got += string(c.Data)
	}
	if got != "one\n" {
		t.Fatalf("a Job's log read %q, want its newest pod's own lines", got)
	}
}
