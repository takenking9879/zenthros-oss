// SPDX-License-Identifier: Apache-2.0

package framework_test

import (
	"context"
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/logsourcetest"
)

// sourceFunc is a function as a LogSource.
type sourceFunc func(context.Context, framework.LogInput, backend.LogRequest) (<-chan backend.LogChunk, error)

func (f sourceFunc) Logs(ctx context.Context, in framework.LogInput, req backend.LogRequest) (<-chan backend.LogChunk, error) {
	return f(ctx, in, req)
}

// podsWorld is a kind with no profile, so its log is its pods': one pod of
// one container.
type podsWorld struct {
	*logsourcetest.Container
}

func (w podsWorld) Input() framework.LogInput {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("example.com/v1")
	obj.SetKind("Widget")
	obj.SetNamespace("tenant-a")
	obj.SetName("w")
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "w-0", Namespace: "tenant-a"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
	}
	return framework.LogInput{
		Object:  obj,
		Pods:    func(context.Context) ([]corev1.Pod, error) { return []corev1.Pod{pod}, nil },
		PodLogs: w.PodLogs,
		Logger:  logr.Discard(),
	}
}

func (podsWorld) Line(text string) string { return framework.LinePrefix("w-0", "main") + text }

func TestThePodsSourceKeepsTheLogSourceContract(t *testing.T) {
	registry, err := framework.NewRegistry(framework.Adapters{})
	if err != nil {
		t.Fatal(err)
	}
	logsourcetest.Contract(t, sourceFunc(registry.Logs), func(*testing.T) logsourcetest.World {
		return podsWorld{logsourcetest.NewContainer()}
	})
}
