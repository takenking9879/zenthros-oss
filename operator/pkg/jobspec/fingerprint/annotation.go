// SPDX-License-Identifier: Apache-2.0

package fingerprint

import (
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// Annotation holds Of of what a cluster object runs (a Job, a RayJob, a
// RayCluster, a SparkApplication): a resubmit adopts the object whose
// fingerprint is its own, as a VM's unit and a container's process are
// adopted, and any other is a spec mismatch.
const Annotation = "zenthros.ai/fingerprint"

// Annotated is annotations with spec's fingerprint, over the env it runs
// with, leaving annotations itself unchanged.
func Annotated(annotations map[string]string, spec jobspec.JobSpec) map[string]string {
	return jobspec.WithEnv(annotations, Annotation, Of(spec, spec.Env))
}

// Mismatch is the spec mismatch of a live object against the one a resubmit
// would create, by the fingerprints they were built with.
func Mismatch(existing, desired map[string]string) *backend.SpecMismatchError {
	have, want := existing[Annotation], desired[Annotation]
	if have == want {
		return nil
	}
	return backend.NewSpecMismatchError("fingerprint", want, have)
}
