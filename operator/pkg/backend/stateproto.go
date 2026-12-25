// SPDX-License-Identifier: Apache-2.0

package backend

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
)

// ProtoJobState is state as the agent's protocol carries it: what the agent
// answers a Status with and sends in a status update.
func ProtoJobState(state JobState) *agentpb.JobStatus {
	out := &agentpb.JobStatus{
		Phase:           string(state.Phase),
		Message:         state.Message,
		RetryCount:      state.Restarts,
		ResolvedImage:   state.ResolvedImage,
		EndpointProblem: string(state.EndpointProblem),
		EndpointDetail:  state.EndpointDetail,
		ExitCode:        state.ExitCode,
	}
	for _, e := range state.Endpoints {
		out.Endpoints = append(out.Endpoints, &agentpb.Endpoint{Name: e.Name, Port: e.Port, Url: e.URL, Scope: e.Scope})
	}
	for _, r := range state.Reasons {
		out.Reasons = append(out.Reasons, &agentpb.Reason{Code: r.Code, Detail: r.Detail})
	}
	if state.StartTime != nil {
		out.StartTimeUnix = state.StartTime.Unix()
	}
	if state.CompletionTime != nil {
		out.CompletionTimeUnix = state.CompletionTime.Unix()
	}
	return out
}

// JobStateOf is a state the agent's protocol carried; times to the second,
// as the protocol has them.
func JobStateOf(status *agentpb.JobStatus) JobState {
	out := JobState{
		Phase:           v1.Phase(status.GetPhase()),
		Message:         status.GetMessage(),
		Restarts:        status.GetRetryCount(),
		ResolvedImage:   status.GetResolvedImage(),
		EndpointProblem: v1.EndpointProblem(status.GetEndpointProblem()),
		EndpointDetail:  status.GetEndpointDetail(),
		ExitCode:        status.ExitCodeIfAny(),
	}
	for _, e := range status.GetEndpoints() {
		out.Endpoints = append(out.Endpoints, v1.Endpoint{Name: e.GetName(), Port: e.GetPort(), URL: e.GetUrl(), Scope: e.GetScope()})
	}
	for _, r := range status.GetReasons() {
		out.Reasons = append(out.Reasons, v1.Reason{Code: r.GetCode(), Detail: r.GetDetail()})
	}
	if unix := status.GetStartTimeUnix(); unix != 0 {
		at := metav1.NewTime(time.Unix(unix, 0))
		out.StartTime = &at
	}
	if unix := status.GetCompletionTimeUnix(); unix != 0 {
		at := metav1.NewTime(time.Unix(unix, 0))
		out.CompletionTime = &at
	}
	return out
}
