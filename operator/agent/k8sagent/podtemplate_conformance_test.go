// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"testing"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8s"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
)

// A Job's pods carry the job's placement and the labels other jobs'
// placement rules select (C-10, c2-F1#7), and its object its Workspace
// (F1#8). A Manifest's pods get the same labels by its profile
// (pkg/framework's TestInjectionAddsOnlyWhatTheJobAsked); its object says
// where its pods run.
func TestEveryWorkloadPodCarriesTheJobsPlacementAndLabels(t *testing.T) {
	spec := kindCases()[v1.WorkloadKindJob].spec
	spec.Workspace = "ws"
	spec.Labels = map[string]string{"team": "a"}
	spec.Placement = &v1.PlacementPolicy{Affinity: []v1.JobAffinityTerm{{JobName: "producer", TopologyKey: v1.TopologyMachine}}}
	job := k8s.BuildJob(spec)
	if job.Labels[v1.LabelWorkspace] != "ws" || job.Labels[k8spod.LabelTenant] != spec.Tenant {
		t.Errorf("object labels %v lack the tenant or Workspace", job.Labels)
	}
	pod := job.Spec.Template
	for k, v := range map[string]string{"team": "a", k8spod.LabelJobID: spec.ID, k8spod.LabelJobName: spec.Name,
		k8spod.LabelTenant: spec.Tenant, v1.LabelWorkspace: "ws"} {
		if pod.Labels[k] != v {
			t.Errorf("pod label %s=%q, want %q (labels %v)", k, pod.Labels[k], v, pod.Labels)
		}
	}
	if pod.Spec.Affinity == nil || pod.Spec.Affinity.PodAffinity == nil {
		t.Errorf("the pod template has no rendered placement: %+v", pod.Spec.Affinity)
	}
}
