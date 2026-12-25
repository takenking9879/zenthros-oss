// SPDX-License-Identifier: Apache-2.0

package jobspec

import (
	"testing"

	"github.com/takenking9879/zenthros-oss/operator/internal/testutil/jobenv"
)

// The SDK names the runner's packages and their Python in each call's spec,
// and its runner reads the folder the agent made: wire.json's job_env holds
// the three names, which the SDK's test_job_env reads too. One renamed on a
// side fails without a machine.
func TestTheRunnersVariablesAreTheTables(t *testing.T) {
	all, err := jobenv.All()
	if err != nil {
		t.Fatal(err)
	}
	for name, by := range map[string]string{
		EnvRunnerPackages: jobenv.Call,
		EnvRunnerPython:   jobenv.Call,
		EnvRunnerSite:     jobenv.Agent,
	} {
		if all[name] != by {
			t.Errorf("wire.json job_env: %s is set by %q, want %q", name, all[name], by)
		}
	}
}
