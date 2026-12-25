// SPDX-License-Identifier: Apache-2.0

package kubeflow

import (
	"testing"

	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/frameworktest"
)

func TestPyTorchJobProfileKeepsTheContract(t *testing.T) {
	frameworktest.Contract(t, "kubeflow.pytorchjob.yaml", framework.Adapters{}, frameworktest.Cases{
		APIVersion: "kubeflow.org/v1",
		Submitted:  `{"status":{"conditions":[{"type":"Created","status":"True"}]}}`,
		// A replica restarting within its policy: the job still runs.
		Running:   `{"status":{"startTime":"2026-12-08T10:00:00Z","conditions":[{"type":"Created","status":"True"},{"type":"Restarting","status":"True"}]}}`,
		Succeeded: `{"status":{"conditions":[{"type":"Running","status":"False"},{"type":"Succeeded","status":"True"}]}}`,
		Failed:    `{"status":{"conditions":[{"type":"Failed","status":"True","reason":"PyTorchJobFailed","message":"PyTorchJob w is failed because 1 Master replica(s) failed."}]}}`,
	})
}

func TestTrainJobProfileKeepsTheContract(t *testing.T) {
	frameworktest.Contract(t, "kubeflow.trainjob.yaml", framework.Adapters{}, frameworktest.Cases{
		APIVersion: "trainer.kubeflow.org/v1alpha1",
		Submitted:  `{"status":{"jobsStatus":[{"name":"node","active":0,"ready":0}]}}`,
		Running:    `{"status":{"jobsStatus":[{"name":"initializer","active":0},{"name":"node","active":2,"ready":2}]}}`,
		Succeeded:  `{"status":{"conditions":[{"type":"Complete","status":"True","reason":"JobsCompleted"}]}}`,
		Failed:     `{"status":{"conditions":[{"type":"Failed","status":"True","reason":"JobsFailed","message":"trainer node failed"}]}}`,
	})
}
