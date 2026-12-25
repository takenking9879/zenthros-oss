// SPDX-License-Identifier: Apache-2.0

package kuberay

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utiljson "k8s.io/apimachinery/pkg/util/json"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/frameworktest"
)

func TestRayJobProfileKeepsTheContract(t *testing.T) {
	frameworktest.Contract(t, "kuberay.rayjob.yaml", Adapters(), frameworktest.Cases{
		APIVersion: "ray.io/v1",
		Submitted:  `{"status":{"jobDeploymentStatus":"Initializing","jobStatus":"PENDING"}}`,
		Running:    `{"status":{"jobDeploymentStatus":"Running","jobStatus":"RUNNING","startTime":"2026-12-08T10:00:00Z"}}`,
		Succeeded:  `{"status":{"jobDeploymentStatus":"Complete","jobStatus":"SUCCEEDED"}}`,
		Failed:     `{"status":{"jobDeploymentStatus":"Failed","jobStatus":"FAILED","reason":"AppFailed","message":"Job entrypoint command failed with exit code 2"}}`,
		Cancelled:  `{"status":{"jobDeploymentStatus":"Running","jobStatus":"STOPPED"}}`,
		UserFailed: `{"status":{"jobDeploymentStatus":"Failed","jobStatus":"FAILED","message":"Job entrypoint command failed with exit code 2"}}`,
		NeverRan:   `{"status":{"jobDeploymentStatus":"Failed","jobStatus":"RUNNING","reason":"DeadlineExceeded","message":"The RayJob has passed the activeDeadlineSeconds."}}`,
	})
}

func TestRayClusterProfileKeepsTheContract(t *testing.T) {
	frameworktest.Contract(t, "kuberay.raycluster.yaml", Adapters(), frameworktest.Cases{
		APIVersion: "ray.io/v1",
		Submitted:  `{"status":{}}`,
		Running:    `{"status":{"state":"ready"}}`,
		Failed:     `{"status":{"state":"failed","reason":"the head pod failed"}}`,
		NeverRan:   `{"status":{"state":"failed","reason":"the head pod failed"}}`,
	})
}

func rayJob(t *testing.T, text string) *unstructured.Unstructured {
	t.Helper()
	obj := &unstructured.Unstructured{Object: map[string]any{}}
	if err := utiljson.Unmarshal([]byte(text), &obj.Object); err != nil {
		t.Fatal(err)
	}
	obj.SetAPIVersion("ray.io/v1")
	obj.SetKind("RayJob")
	obj.SetName("rj")
	return obj
}

func registry(t *testing.T) *framework.Registry {
	t.Helper()
	r, err := framework.NewRegistry(Adapters(), frameworktest.Load(t, "kuberay.rayjob.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// The Ray job's own end decides first, then KubeRay's deployment: a job
// that succeeded while the deployment still runs has succeeded; a
// deployment that failed or was suspended before the job had an end ends
// it.
func TestARayJobReadsTheJobFirstThenTheDeployment(t *testing.T) {
	r := registry(t)
	for _, c := range []struct {
		deployment, job string
		want            v1.Phase
	}{
		{"Running", "SUCCEEDED", v1.PhaseSucceeded},
		{"Running", "FAILED", v1.PhaseFailed},
		{"Running", "STOPPED", v1.PhaseCancelled},
		{"Failed", "", v1.PhaseFailed},
		{"ValidationFailed", "", v1.PhaseFailed},
		{"Complete", "", v1.PhaseSucceeded},
		{"Running", "RUNNING", v1.PhaseRunning},
		{"Suspended", "", v1.PhaseCancelled},
		{"Initializing", "", v1.PhaseSubmitted},
		{"Waiting", "PENDING", v1.PhaseSubmitted},
		// A deployment that failed under a job Ray still runs: KubeRay ends it.
		{"Failed", "RUNNING", v1.PhaseFailed},
	} {
		obj := rayJob(t, `{"status":{"jobDeploymentStatus":"`+c.deployment+`","jobStatus":"`+c.job+`"}}`)
		if got := r.State(obj, framework.Override{}); got.Phase != c.want {
			t.Errorf("deployment %s, job %s: %s, want %s", c.deployment, c.job, got.Phase, c.want)
		}
	}
}

// A RayJob's events are its own cluster's too, never an existing one's:
// those are its other jobs'.
func TestARayJobSpeaksWithItsOwnClustersEvents(t *testing.T) {
	r := registry(t)
	own := rayJob(t, `{"spec":{"rayClusterSpec":{"headGroupSpec":{}}},"status":{"rayClusterName":"rj-abcde"}}`)
	if got := r.EventObjects(own); len(got) != 2 || got[1] != "rj-abcde" {
		t.Fatalf("a RayJob with its own cluster speaks with %v", got)
	}
	shared := rayJob(t, `{"spec":{"clusterSelector":{"ray.io/cluster":"shared"}},"status":{"rayClusterName":"shared"}}`)
	if got := r.EventObjects(shared); len(got) != 1 {
		t.Fatalf("a RayJob on an existing cluster speaks with %v", got)
	}
}
