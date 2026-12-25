// SPDX-License-Identifier: Apache-2.0

package v1

// EndpointProblem is why a running Service publishes no endpoint yet, as the
// machine that runs it says it: the reason of the job's ServiceReady
// condition. It travels as this code, with the words beside it (the detail),
// never inside them: a reason the CRD's pattern refuses (a space, a dot)
// fails every status write of the job while its machine keeps saying it.
type EndpointProblem string

const (
	// EndpointWaitingForPort: a port the Service declares does not accept
	// connections yet, or the object it runs has not published its endpoint.
	EndpointWaitingForPort EndpointProblem = "WaitingForPort"
	// EndpointUnresolved: the machine cannot make the endpoint's URL (an
	// empty variable, a template or a field that is no absolute URL).
	EndpointUnresolved EndpointProblem = "EndpointUnresolved"
)

// The ServiceReady condition's other reasons.
const (
	// ReasonEndpointsPublished: every endpoint the Service declares is published.
	ReasonEndpointsPublished = "EndpointsPublished"
	// ReasonServiceNotRunning: the Service is not running (a phase short of Running).
	ReasonServiceNotRunning = "NotRunning"
)

// Known is the problem as the hub states it: a code it does not know (a
// newer or a modified agent's) reads as WaitingForPort, the endpoint not
// there yet, its words left to the message.
func (p EndpointProblem) Known() EndpointProblem {
	switch p {
	case EndpointWaitingForPort, EndpointUnresolved:
		return p
	}
	return EndpointWaitingForPort
}

// ServiceWaiting is the reason and message of a running Service's
// ServiceReady=False for what its machine said: the hub's controller and a
// This computer's agent state it alike. No problem said is one waiting for
// its ports.
func ServiceWaiting(problem EndpointProblem, detail string) (reason, message string) {
	if detail == "" {
		detail = "the Service runs; its ports do not accept connections yet"
	}
	return string(problem.Known()), detail
}
