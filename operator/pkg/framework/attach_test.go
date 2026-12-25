// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
)

// rayJobProfile says where a RayJob names the RayCluster it runs on, as the
// chart's kuberay profile does.
const rayJobProfile = `{group: ray.io, kind: RayJob, resource: rayjobs,
attach: {path: "spec.clusterSelector[ray.io/cluster]", group: ray.io, kind: RayCluster}}`

func rayJob(cluster string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "ray.io/v1", "kind": "RayJob",
		"spec": map[string]any{"entrypoint": "python train.py"}}}
	if cluster != "" {
		_ = unstructured.SetNestedField(obj.Object, cluster, "spec", "clusterSelector", "ray.io/cluster")
	}
	return obj
}

// A job's spec.target.existing and its object's own word on where it runs
// agree, or the job is refused naming both: an object on a standing one the
// job does not name would skip the queue on it, and a job naming one its
// object cannot run on would queue for nothing. An object with no word on it
// and a job that names none are the ordinary case.
func TestAnObjectAndItsJobAgreeOnTheExistingObject(t *testing.T) {
	r := registryOf(t, Adapters{}, rayJobProfile, `{group: kubeflow.org, kind: PyTorchJob, resource: pytorchjobs}`)
	shared := &v1.ExistingObject{APIVersion: "ray.io/v1", Kind: "RayCluster", Name: "shared"}
	pytorch := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "kubeflow.org/v1", "kind": "PyTorchJob"}}
	for name, tc := range map[string]struct {
		obj      *unstructured.Unstructured
		existing *v1.ExistingObject
		want     string
	}{
		"a RayJob on the cluster it names":   {rayJob("shared"), shared, ""},
		"a RayJob that makes its own":        {rayJob(""), nil, ""},
		"a kind with no profile":             {&unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap"}}, nil, ""},
		"an object on one the job not names": {rayJob("shared"), nil, `runs on RayCluster "shared"`},
		"a job on one the object not names":  {rayJob(""), shared, `the RayJob's spec.clusterSelector[ray.io/cluster] says ""`},
		"another cluster":                    {rayJob("other"), shared, `says "other"`},
		"another kind":                       {rayJob("shared"), &v1.ExistingObject{APIVersion: "ray.io/v1", Kind: "RayService", Name: "shared"}, "runs on a RayCluster.ray.io"},
		"another group":                      {rayJob("shared"), &v1.ExistingObject{APIVersion: "example.io/v1", Kind: "RayCluster", Name: "shared"}, "runs on a RayCluster.ray.io"},
		"a kind with no attach":              {pytorch, shared, "has no attach"},
	} {
		t.Run(name, func(t *testing.T) {
			err := r.Attachment(tc.obj, tc.existing)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("Attachment = %v, want %q", err, tc.want)
			}
		})
	}
}
