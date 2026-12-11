// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"

	"github.com/takenking9879/zenthros-oss/operator/agent/daemon"
)

// The cluster agent runs a cluster's jobs: told to run a machine's or a
// container's it stops at start, naming the one that does. The chart says
// k8s; a mode left unset is the cluster's.
func TestTheClusterAgentRefusesAMachinesMode(t *testing.T) {
	for _, mode := range []string{"", daemon.ModeK8s} {
		t.Setenv(daemon.EnvMode, mode)
		if err := clusterMode(); err != nil {
			t.Fatalf("mode %q: %v", mode, err)
		}
	}
	for _, mode := range []string{daemon.ModeVM, daemon.ModeContainer} {
		t.Setenv(daemon.EnvMode, mode)
		if err := clusterMode(); err == nil || !strings.Contains(err.Error(), "zenthros-agent-linux") {
			t.Fatalf("mode %q: %v, want a refusal naming the machine agent", mode, err)
		}
	}
}

// The cluster's scheduler fits its jobs: the agent counts none. Its pods
// get their code inline, a node's notice is the node's, and a Manifest's
// endpoints are read from its object: no code, preempt or service
// directory of its own.
func TestTheClusterAgentCountsNoJobs(t *testing.T) {
	if defaults.MaxJobs != 0 || defaults.CodeDir != "" || defaults.PreemptDir != "" || defaults.ServiceDir != "" {
		t.Fatalf("defaults = %+v", defaults)
	}
}
