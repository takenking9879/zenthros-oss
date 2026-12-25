// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"testing"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
)

// LocalStatus is "the job as the hub would state it". The hub's controller
// states a Service whose endpoint does not resolve with the code the agent
// sent (pkg/controller/endpoints.go noteEndpoints, through v1.ServiceWaiting):
// Reason EndpointUnresolved, Message the detail. A local copy of that rule
// said WaitingForPort for every problem, with the whole text.
func TestALocalServiceStatesItsEndpointProblemAsTheHubDoes(t *testing.T) {
	status := localStatusOne(&agentpb.JobStatus{Phase: string(v1.PhaseRunning),
		EndpointProblem: string(v1.EndpointUnresolved), EndpointDetail: `ZENTHROS_ENDPOINT_TEMPLATE does not make an absolute URL for port 8000`})
	if len(status.Conditions) != 1 {
		t.Fatalf("conditions %+v", status.Conditions)
	}
	if got := status.Conditions[0]; got.Reason != string(v1.EndpointUnresolved) || got.Message != `ZENTHROS_ENDPOINT_TEMPLATE does not make an absolute URL for port 8000` {
		t.Fatalf("ServiceReady %s %q %q, the hub says Reason %s and the detail", got.Status, got.Reason, got.Message, v1.EndpointUnresolved)
	}
}
