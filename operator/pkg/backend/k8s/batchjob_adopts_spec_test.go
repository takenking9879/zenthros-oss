// SPDX-License-Identifier: Apache-2.0

package k8s

import (
	"testing"

	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec/fingerprint"
)

// Whether the workload already there is the one a resubmit wants has an
// owner, fingerprint.Of (what runs on a host, to adopt it: the spec and the
// user's env, never the env the controller derives per run), which every
// executor uses; on Kubernetes the agent compares the annotation BuildJob
// writes. A batch Job compared image, command and args only: a resubmit
// whose user env changed (a spec edited while the job runs) adopted the Job
// that runs with the old one, where a VM refuses it (ErrSpecMismatch).
func TestABatchJobWhoseUserEnvChangedIsNotAdopted(t *testing.T) {
	first := testSpec()
	first.Env = map[string]string{"LEARNING_RATE": "0.1"}
	changed := first
	changed.Env = map[string]string{"LEARNING_RATE": "0.01"}
	if fingerprint.Of(first, first.Env) == fingerprint.Of(changed, changed.Env) {
		t.Fatal("setup: the owner sees no change")
	}
	if mismatch := fingerprint.Mismatch(BuildJob(first).Annotations, BuildJob(changed).Annotations); mismatch == nil {
		t.Fatal("a batch Job whose user env changed is adopted as the same workload; on a VM it is a spec mismatch")
	}
}
