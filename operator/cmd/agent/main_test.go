// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/agent/daemon"
)

// A VM and a container run one job at a time; a local agent, in a
// container of this computer, counts none: the container's limits are its
// budget.
func TestMachineDefaultsRunOneJob(t *testing.T) {
	t.Setenv(agent.EnvLocal, "")
	for _, mode := range []string{daemon.ModeVM, daemon.ModeContainer} {
		d, err := machineDefaults(mode)
		if err != nil || d.MaxJobs != 1 {
			t.Fatalf("%s: max jobs %d, %v; want 1", mode, d.MaxJobs, err)
		}
	}
	t.Setenv(agent.EnvLocal, "1")
	if d, err := machineDefaults(daemon.ModeContainer); err != nil || d.MaxJobs != 0 {
		t.Fatalf("a local agent: max jobs %d, %v; want 0 (no count)", d.MaxJobs, err)
	}
}

// The machine agent is not the cluster's: told to run a cluster's jobs it
// stops at start, naming the one that does, instead of running without a
// Kubernetes client it does not carry.
func TestTheMachineAgentRefusesAClustersMode(t *testing.T) {
	if _, err := machineDefaults(daemon.ModeK8s); err == nil || !strings.Contains(err.Error(), "zenthros/agent") {
		t.Fatalf("k8s mode: %v, want a refusal naming the cluster agent's image", err)
	}
	if _, err := machineDefaults("docker"); err == nil {
		t.Fatal("an unknown mode was accepted")
	}
}
