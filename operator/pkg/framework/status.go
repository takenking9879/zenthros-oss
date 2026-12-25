// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
)

// Override is what a job's manifest says over its object's profile: how its
// status reads, which pods are its own, where its URLs are. A job that says
// how its status reads says it all: its conditions or phase path, over the
// generic ones, and neither the profile's rules nor its adapter.
type Override struct {
	SuccessWhen  []v1.ConditionMatch   `json:"successWhen,omitempty"`
	FailureWhen  []v1.ConditionMatch   `json:"failureWhen,omitempty"`
	RunningWhen  []v1.ConditionMatch   `json:"runningWhen,omitempty"`
	PhasePath    *v1.PhasePath         `json:"phasePath,omitempty"`
	LogSelector  *metav1.LabelSelector `json:"logSelector,omitempty"`
	EndpointFrom []v1.EndpointSource   `json:"endpointFrom,omitempty"`
}

// OverrideOf is the job's manifest's override.
func OverrideOf(m *v1.ManifestSpec) Override {
	return Override{
		SuccessWhen: m.SuccessWhen, FailureWhen: m.FailureWhen, RunningWhen: m.RunningWhen,
		PhasePath: m.PhasePath, LogSelector: m.LogSelector, EndpointFrom: m.EndpointFrom,
	}
}

func (o Override) saysStatus() bool {
	return o.PhasePath != nil || len(o.SuccessWhen)+len(o.FailureWhen)+len(o.RunningWhen) > 0
}

// The generic conditions are how batch/v1 Jobs and the Kubeflow training
// jobs write them.
var (
	genericSuccessWhen = []v1.ConditionMatch{{Type: "Succeeded", Status: "True"}, {Type: "Complete", Status: "True"}}
	genericFailureWhen = []v1.ConditionMatch{{Type: "Failed", Status: "True"}}
	// Restarting is the training operators' "a replica failed and is being
	// restarted within its policy": the job still runs.
	genericRunningWhen = []v1.ConditionMatch{{Type: "Running", Status: "True"}, {Type: "Restarting", Status: "True"}}
	genericMessage     = []string{"status.message"}
	genericActive      = []string{"status.active"}
)

// State is the object's status as a Zenthros phase: by the job's override,
// over the object's profile, over the generic rule. A Service object that
// runs publishes its URLs (Endpoints).
func (r *Registry) State(obj *unstructured.Unstructured, o Override) backend.JobState {
	p := r.Of(obj.GroupVersionKind().GroupKind())
	label := obj.GetKind() + "/" + obj.GetName()
	var state backend.JobState
	switch {
	case o.PhasePath != nil:
		state = phaseState(obj, label, o.PhasePath)
	case o.saysStatus():
		state = ruleState(obj, label, Status{SuccessWhen: o.SuccessWhen, FailureWhen: o.FailureWhen, RunningWhen: o.RunningWhen})
	case p == nil:
		state = ruleState(obj, label, Status{})
	case p.Status.Adapter != "":
		state = r.adapters.Status[p.Status.Adapter].State(obj)
	default:
		state = ruleState(obj, label, p.Status)
	}
	if p != nil {
		state.StartTime = timeAt(obj, p.Status.StartTime, state.StartTime)
		state.CompletionTime = timeAt(obj, p.Status.EndTime, state.CompletionTime)
		if code := p.Status.SucceededExitCode; code != nil && state.Phase == v1.PhaseSucceeded && !o.saysStatus() {
			state.ExitCode = ptr.To(*code)
		}
	}
	return Endpoints(obj, o.EndpointFrom, state)
}

// Workload is the container whose image digest and exit code are the job's
// (resolved against its pods: "" for none), and whether a diagnosis of its
// pods only explains (k8spod.Observed.DetailOnly). An object with no profile
// has neither: its operator decides its fate.
func (r *Registry) Workload(obj *unstructured.Unstructured, pods []corev1.Pod) (container string, detailOnly bool) {
	p := r.Of(obj.GroupVersionKind().GroupKind())
	if p == nil {
		return "", true
	}
	if ref := p.Status.WorkloadContainer; ref != nil {
		container = ref.Name
		for i := 0; container == "" && i < len(pods); i++ {
			if ref.Index < len(pods[i].Spec.Containers) {
				container = pods[i].Spec.Containers[ref.Index].Name
			}
		}
	}
	return container, !p.Status.PodsDecide
}

func ruleState(obj *unstructured.Unstructured, label string, s Status) backend.JobState {
	for _, rule := range s.Rules {
		value := MustPath(rule.Path).Text(obj.Object)
		seen := fmt.Sprintf("%s %s=%q", label, rule.Path, value)
		switch {
		case value == "":
		case slices.Contains(rule.Succeeded, value):
			return backend.JobState{Phase: v1.PhaseSucceeded}
		case slices.Contains(rule.Failed, value):
			if detail := joinedText(obj, orGeneric(s.Message, genericMessage)); detail != "" {
				seen += ": " + detail
			}
			return failedState(obj, s, seen)
		case slices.Contains(rule.Cancelled, value):
			return backend.JobState{Phase: v1.PhaseCancelled, Message: seen}
		case slices.Contains(rule.Running, value):
			return backend.JobState{Phase: v1.PhaseRunning, Message: seen}
		}
	}
	conds := conditionsOf(obj)
	// Success first: a Job's Complete wins over a stale Failed.
	if _, ok := matching(conds, orGeneric(s.SuccessWhen, genericSuccessWhen)); ok {
		return backend.JobState{Phase: v1.PhaseSucceeded}
	}
	if cond, ok := matching(conds, orGeneric(s.FailureWhen, genericFailureWhen)); ok {
		state := failedState(obj, s, fmt.Sprintf("%s condition %s=%s reason=%s: %s", label, cond.Type, cond.Status, cond.Reason, cond.Message))
		if code, named := s.FailureCodes[cond.Reason]; named {
			state.Reasons[0].Code = code
		}
		return state
	}
	if cond, ok := matching(conds, orGeneric(s.RunningWhen, genericRunningWhen)); ok {
		return backend.JobState{Phase: v1.PhaseRunning, Message: fmt.Sprintf("%s condition %s=%s", label, cond.Type, cond.Status)}
	}
	for _, path := range orGeneric(s.Active, genericActive) {
		for _, value := range MustPath(path).Values(obj.Object) {
			if n, ok := value.(int64); ok && n > 0 {
				return backend.JobState{Phase: v1.PhaseRunning, Message: fmt.Sprintf("%s %s=%d", label, path, n)}
			}
		}
	}
	return backend.JobState{Phase: v1.PhaseSubmitted, Message: label + " applied; waiting for its operator to report it running"}
}

// failedState is a failure with msg as its detail: the user's program's
// (PROCESS_FAILED) unless the profile says when it is, and it is not. One the
// profile says is the program's stays so, whatever msg says: it carries the
// program's own words (a RayJob's message ends with its last log lines).
func failedState(obj *unstructured.Unstructured, s Status, msg string) backend.JobState {
	code := v1.ReasonProcessFailed
	programs := s.UserFailure != nil && slices.ContainsFunc(s.UserFailure, func(w When) bool { return w.Holds(obj.Object) })
	if s.UserFailure != nil && !programs {
		code = v1.ReasonSubmissionFailed
	}
	if known := backend.DiagnosticReasonCode(msg); known != "" && !programs {
		code = known
	}
	return backend.JobState{Phase: v1.PhaseFailed, Message: msg, Reasons: []v1.Reason{{Code: code, Detail: msg}}}
}

// phaseState reads a job's phase path. A failure carries the object's
// status.message, if it has one, after the phase.
func phaseState(obj *unstructured.Unstructured, label string, p *v1.PhasePath) backend.JobState {
	path, err := ParsePath(p.Path)
	phase := ""
	if err == nil {
		phase = path.Text(obj.Object)
	}
	seen := fmt.Sprintf("%s %s=%q", label, p.Path, phase)
	switch {
	case phase == "":
		return backend.JobState{Phase: v1.PhaseSubmitted, Message: label + " applied; " + p.Path + " not set yet"}
	case slices.Contains(p.Succeeded, phase):
		return backend.JobState{Phase: v1.PhaseSucceeded}
	case slices.Contains(p.Failed, phase):
		if detail := joinedText(obj, genericMessage); detail != "" {
			seen += ": " + detail
		}
		return failedState(obj, Status{}, seen)
	case slices.Contains(p.Running, phase):
		return backend.JobState{Phase: v1.PhaseRunning, Message: seen}
	}
	return backend.JobState{Phase: v1.PhaseSubmitted, Message: seen}
}

type condition struct {
	Type, Status, Reason, Message string
}

func conditionsOf(obj *unstructured.Unstructured) []condition {
	raw, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	out := make([]condition, 0, len(raw))
	for _, item := range raw {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		str := func(k string) string { s, _ := m[k].(string); return s }
		out = append(out, condition{Type: str("type"), Status: str("status"), Reason: str("reason"), Message: str("message")})
	}
	return out
}

func matching(conds []condition, matches []v1.ConditionMatch) (condition, bool) {
	for _, m := range matches {
		want := m.Status
		if want == "" {
			want = "True"
		}
		for _, c := range conds {
			if c.Type == m.Type && c.Status == want {
				return c, true
			}
		}
	}
	return condition{}, false
}

func orGeneric[T any](given, generic []T) []T {
	if len(given) == 0 {
		return generic
	}
	return given
}

// joinedText is the value at each of paths that has one, joined by "; ".
func joinedText(obj *unstructured.Unstructured, paths []string) string {
	var texts []string
	for _, p := range paths {
		if text := MustPath(p).Text(obj.Object); text != "" {
			texts = append(texts, text)
		}
	}
	return strings.Join(texts, "; ")
}

// EventObjects are the objects whose events speak for obj: itself, and those
// its profile names.
func (r *Registry) EventObjects(obj *unstructured.Unstructured) []string {
	names := []string{obj.GetName()}
	if p := r.Of(obj.GroupVersionKind().GroupKind()); p != nil {
		for _, o := range p.Status.EventsFrom {
			if name := MustPath(o.Path).Text(obj.Object); name != "" && o.When.Holds(obj.Object) {
				names = append(names, name)
			}
		}
	}
	return names
}

// timeAt is the time at path, or else given.
func timeAt(obj *unstructured.Unstructured, path string, given *metav1.Time) *metav1.Time {
	if path == "" {
		return given
	}
	at, err := time.Parse(time.RFC3339, MustPath(path).Text(obj.Object))
	if err != nil {
		return given
	}
	return &metav1.Time{Time: at}
}

// Endpoints reads the URLs a running Service object publishes, at the paths
// from names. All of them or none: a path not set yet, or not an absolute
// URL, is why there are none.
func Endpoints(obj *unstructured.Unstructured, from []v1.EndpointSource, state backend.JobState) backend.JobState {
	if state.Phase != v1.PhaseRunning || len(from) == 0 {
		return state
	}
	label := obj.GetKind() + "/" + obj.GetName()
	endpoints := make([]v1.Endpoint, 0, len(from))
	for _, f := range from {
		raw := ""
		if path, err := ParsePath(f.Path); err == nil {
			raw = path.Text(obj.Object)
		}
		if raw == "" {
			state.EndpointProblem, state.EndpointDetail = v1.EndpointWaitingForPort, fmt.Sprintf("%s has no %s yet", label, f.Path)
			return state
		}
		u, err := url.Parse(raw)
		if err != nil || u.Scheme == "" || u.Host == "" {
			state.EndpointProblem, state.EndpointDetail = v1.EndpointUnresolved, fmt.Sprintf("%s %s=%q is not an absolute URL", label, f.Path, raw)
			return state
		}
		endpoints = append(endpoints, v1.Endpoint{Name: f.Name, URL: raw, Scope: urlScope(u.Hostname())})
	}
	state.Endpoints = endpoints
	return state
}

// urlScope: a cluster-local name is reached inside the cluster only.
func urlScope(host string) string {
	if strings.HasSuffix(host, ".svc") || strings.Contains(host, ".svc.") || strings.HasSuffix(host, ".cluster.local") {
		return v1.EndpointScopeCluster
	}
	return v1.EndpointScopePublic
}
