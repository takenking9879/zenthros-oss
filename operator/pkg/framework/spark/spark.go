// SPDX-License-Identifier: Apache-2.0

// Package spark is what Zenthros knows of Apache Spark's SparkApplication
// beyond its profile (spark.sparkapplication.yaml in the agent chart's
// frameworks/): its status, which the operator keeps as a history of
// states.
package spark

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
)

// StatusAdapter is the status adapter this package adds.
const StatusAdapter = "spark-status"

// Adapters are a SparkApplication's.
func Adapters() framework.Adapters {
	return framework.Adapters{Status: map[string]framework.StatusAdapter{StatusAdapter: status{}}}
}

// status reads a SparkApplication's state. The operator's current state is
// a summary; once it releases the application's resources the summary says
// only that, and the outcome is the newest end in its history.
type status struct{}

func (status) State(obj *unstructured.Unstructured) backend.JobState {
	summary, _, _ := unstructured.NestedString(obj.Object, "status", "currentState", "currentStateSummary")
	message, _, _ := unstructured.NestedString(obj.Object, "status", "currentState", "message")
	phase := phaseOf(summary)
	if released(summary) {
		phase, message = outcome(obj)
	}
	label := obj.GetKind() + "/" + obj.GetName()
	shown := summary
	if shown == "" {
		shown = "Pending"
	}
	state := backend.JobState{Phase: phase, Message: label + " " + shown, Restarts: restarts(obj)}
	if message != "" {
		state.Message += ": " + message
	}
	state.StartTime, state.CompletionTime = times(obj)
	if state.Phase.Terminal() && state.CompletionTime == nil {
		transition, _, _ := unstructured.NestedString(obj.Object, "status", "currentState", "lastTransitionTime")
		state.CompletionTime = parseTime(transition)
	}
	if code := backend.DiagnosticReasonCode(message); code != "" {
		state.Reasons = []v1.Reason{{Code: code, Detail: state.Message}}
		state.Phase = backend.PhaseForDiagnosticReason(code)
	} else if state.Phase == v1.PhaseFailed {
		state.Reasons = []v1.Reason{{Code: v1.ReasonSubmissionFailed, Detail: state.Message}}
	}
	return state
}

func phaseOf(summary string) v1.Phase {
	switch summary {
	case "Submitted", "DriverRequested", "ScheduledToRestart":
		return v1.PhaseSubmitted
	case "DriverStarted", "DriverReady", "InitializedBelowThresholdExecutors",
		"RunningHealthy", "RunningWithBelowThresholdExecutors", "RunningWithPartialCapacity":
		return v1.PhaseRunning
	case "Succeeded":
		return v1.PhaseSucceeded
	case "SchedulingFailure":
		return v1.PhaseUnschedulable
	case "DriverEvicted", "DriverReadyTimedOut", "DriverStartTimedOut", "ExecutorsStartTimedOut", "Failed":
		return v1.PhaseFailed
	}
	return v1.PhasePending
}

// released is a summary that says only that the operator let the
// application's resources go: the outcome is in the history.
func released(summary string) bool {
	return summary == "ResourceReleased" || summary == "TerminatedWithoutReleaseResources"
}

func restarts(obj *unstructured.Unstructured) int32 {
	n, _, _ := unstructured.NestedInt64(obj.Object, "status", "currentAttemptSummary", "attemptInfo", "restartCounter")
	return int32(max(n, 0))
}

// history is every entry of the application's state history and of its
// current attempt's.
func history(obj *unstructured.Unstructured, attempt bool) []map[string]any {
	paths := [][]string{{"status", "stateTransitionHistory"}}
	if attempt {
		paths = append(paths, []string{"status", "currentAttemptSummary", "stateTransitionHistory"})
	}
	var entries []map[string]any
	for _, path := range paths {
		raw, _, _ := unstructured.NestedMap(obj.Object, path...)
		for _, entry := range raw {
			if m, ok := entry.(map[string]any); ok {
				entries = append(entries, m)
			}
		}
	}
	return entries
}

// times are the first running and the last end in the history.
func times(obj *unstructured.Unstructured) (start, end *metav1.Time) {
	for _, entry := range history(obj, true) {
		summary, _ := entry["currentStateSummary"].(string)
		value, _ := entry["lastTransitionTime"].(string)
		at := parseTime(value)
		if at == nil || released(summary) {
			continue
		}
		phase := phaseOf(summary)
		if phase == v1.PhaseRunning && (start == nil || at.Before(start)) {
			start = at
		}
		if phase.Terminal() && (end == nil || at.After(end.Time)) {
			end = at
		}
	}
	return start, end
}

// outcome is how a released application ended: its newest end in the
// history, or else a failure, a success, a run it saw.
func outcome(obj *unstructured.Unstructured) (v1.Phase, string) {
	var latest *metav1.Time
	var latestPhase v1.Phase
	var latestMessage string
	seen := map[v1.Phase]string{}
	for _, entry := range history(obj, false) {
		summary, _ := entry["currentStateSummary"].(string)
		if released(summary) {
			continue
		}
		message, _ := entry["message"].(string)
		phase := phaseOf(summary)
		if phase.Terminal() {
			value, _ := entry["lastTransitionTime"].(string)
			if at := parseTime(value); at != nil && (latest == nil || at.After(latest.Time)) {
				latest, latestPhase, latestMessage = at, phase, message
			}
		}
		if phase == v1.PhaseFailed || phase == v1.PhaseSucceeded || phase == v1.PhaseRunning {
			seen[phase] = message
		}
	}
	switch {
	case latest != nil:
		return latestPhase, latestMessage
	case has(seen, v1.PhaseFailed):
		return v1.PhaseFailed, seen[v1.PhaseFailed]
	case has(seen, v1.PhaseSucceeded):
		return v1.PhaseSucceeded, seen[v1.PhaseSucceeded]
	case has(seen, v1.PhaseRunning):
		return v1.PhaseSucceeded, seen[v1.PhaseRunning]
	}
	return v1.PhasePending, ""
}

func has(seen map[v1.Phase]string, phase v1.Phase) bool {
	_, ok := seen[phase]
	return ok
}

func parseTime(value string) *metav1.Time {
	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return nil
	}
	t := metav1.NewTime(at)
	return &t
}
