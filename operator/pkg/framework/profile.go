// SPDX-License-Identifier: Apache-2.0

// Package framework is what Zenthros knows of the objects an operator runs
// (a batch Job, a PyTorchJob, a RayJob), as data: a Profile per group and
// kind says how its status reads as a Zenthros phase, which of its pods run
// the workload and where its logs come from. What data cannot say is an
// adapter, code with a name a profile names (a framework's own log API, a
// status kept as a history). The agent applies a job's Manifest and reads it
// through its profile; an object with no profile reads by the generic rule.
//
// Profiles are YAML files: the agent's chart installs them, and the tests of
// each framework's package load those same files.
package framework

import (
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/yaml"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/capability"
)

// Profile is one group and kind, at any version.
type Profile struct {
	Group string `json:"group"`
	Kind  string `json:"kind"`
	// Resource is the kind's API resource (its plural): the agent's chart
	// grants reading it, so the status cache can watch it.
	Resource string `json:"resource"`
	// Lifecycle is RunToCompletion (the default) or Service: an object that
	// runs until it is cancelled.
	Lifecycle string `json:"lifecycle,omitempty"`
	// PodTemplates are where the object describes its pods: where the job's
	// code, secrets, env and labels go (Registry.Inject).
	PodTemplates []PodTemplate `json:"podTemplates,omitempty"`
	// PodOwners are the kinds between the object and its pods (a
	// TrainJob's JobSets and Jobs): pods without the job's label are found
	// by walking their owners up to the object, and the agent's chart
	// grants reading each of these for that walk.
	PodOwners []GroupResource `json:"podOwners,omitempty"`
	// RuntimeUID is who the workload containers run as, for the files the
	// job's code and secrets are: its image's user. Left out, Zenthros's
	// default (k8spod.DefaultRuntime).
	RuntimeUID *int64 `json:"runtimeUID,omitempty"`
	Status     Status `json:"status,omitempty"`
	// Logs are where the log comes from, the first rule whose When holds;
	// with none, or none that holds, the object's pods.
	Logs []LogRule `json:"logs,omitempty"`
	// Attach is where the object names a standing object it runs on (a
	// RayJob's RayCluster): a job's spec.target.existing must agree with it
	// (Registry.Attachment).
	Attach *Attach `json:"attach,omitempty"`

	// file is where the profile was read from, to name it in an error.
	file string
}

// GroupResource is an API group and resource (its plural).
type GroupResource struct {
	Group    string `json:"group"`
	Resource string `json:"resource"`
}

// Attach is the path of the standing object's name in the object, and that
// object's group and kind.
type Attach struct {
	Path  string `json:"path"`
	Group string `json:"group"`
	Kind  string `json:"kind"`
}

// Status is how the object's status reads as a Zenthros phase. The first
// that says: the adapter, the rules in order, the conditions, then the
// active counts. With none of them saying, the object is Submitted.
type Status struct {
	// Adapter names code that reads the status (Adapters.Status).
	Adapter string `json:"adapter,omitempty"`
	// Rules read a phase string at a path: the first rule whose path holds
	// one of its values decides.
	Rules []Rule `json:"rules,omitempty"`
	// SuccessWhen, FailureWhen and RunningWhen read status.conditions; each
	// left out is the generic one (Succeeded or Complete, Failed, Running or
	// Restarting).
	SuccessWhen []v1.ConditionMatch `json:"successWhen,omitempty"`
	FailureWhen []v1.ConditionMatch `json:"failureWhen,omitempty"`
	RunningWhen []v1.ConditionMatch `json:"runningWhen,omitempty"`
	// Active are paths to counts of the pods that run: any above 0 is
	// Running. Left out, status.active (a batch Job's).
	Active []string `json:"active,omitempty"`
	// Message are the paths whose values, each one set, in order and joined
	// by "; ", are a failure's detail; left out, status.message.
	Message []string `json:"message,omitempty"`
	// UserFailure says a failure was the user's program (PROCESS_FAILED):
	// when any of its Whens holds. Left out, every failure is; an empty
	// list, none is; with some and none holding, the workload never ran
	// (SUBMISSION_FAILED). A failure whose detail names a known cause (a
	// quota, an eviction) carries that cause's code instead.
	UserFailure []When `json:"userFailure,omitempty"`
	// EventsFrom are other objects whose events speak for this one while
	// it waits: each the name at its Path, in the object's namespace, when
	// its When holds (a RayJob's own RayCluster, which the operator makes).
	EventsFrom []ObjectAt `json:"eventsFrom,omitempty"`
	// StartTime and EndTime are where the object says it started and ended.
	StartTime string `json:"startTime,omitempty"`
	EndTime   string `json:"endTime,omitempty"`
	// PodsDecide: the operator waits forever on a pod that cannot start (an
	// image that does not pull, a request over the quota), so the pods'
	// diagnosis of why ends the job. Without it the operator gets past those
	// itself, and a diagnosis only explains (k8spod.Observed.DetailOnly).
	PodsDecide bool `json:"podsDecide,omitempty"`
	// WorkloadContainer is the container whose image digest and exit code
	// are the job's.
	WorkloadContainer *ContainerRef `json:"workloadContainer,omitempty"`
	// SucceededExitCode is the exit code of a program whose object
	// Succeeded, when its success says it (a batch Job is Complete only
	// when its pods exited 0).
	SucceededExitCode *int32 `json:"succeededExitCode,omitempty"`
	// FailureCodes name a failure's cause by the reason of the condition
	// that failed it (a batch Job's DeadlineExceeded is DEADLINE_EXCEEDED):
	// each value a reason code Zenthros has (v1.CauseOf knows it).
	FailureCodes map[string]string `json:"failureCodes,omitempty"`
}

// Rule reads the phase string at Path.
type Rule struct {
	Path      string   `json:"path"`
	Succeeded []string `json:"succeeded,omitempty"`
	Failed    []string `json:"failed,omitempty"`
	Cancelled []string `json:"cancelled,omitempty"`
	Running   []string `json:"running,omitempty"`
}

// Match holds when the value at Path is one of In; "" in In matches a value
// that is not set. With Set instead, it holds when the path reaches a value
// (an object or a list too), or with set: false when it reaches none.
type Match struct {
	Path string   `json:"path"`
	In   []string `json:"in,omitempty"`
	Set  *bool    `json:"set,omitempty"`
}

// When holds when every one of its matches does.
type When []Match

// ObjectAt is the object another names at Path, when When holds.
type ObjectAt struct {
	Path string `json:"path"`
	When When   `json:"when,omitempty"`
}

// ContainerRef picks a container of a pod: by Name, or else the Index-th.
type ContainerRef struct {
	Name  string `json:"name,omitempty"`
	Index int    `json:"index,omitempty"`
}

// LogRule is a log source and when it is the one.
type LogRule struct {
	When   When   `json:"when,omitempty"`
	Source string `json:"source"`
	// Params are the source's, each a path into the object (a dashboard's
	// URL, a job's ID).
	Params map[string]string `json:"params,omitempty"`
	// Container, with the pods source, reads only the container of that
	// name in each pod (Spark's driver, not its executors).
	Container string `json:"container,omitempty"`
}

// GroupKind is the profile's group and kind.
func (p *Profile) GroupKind() schema.GroupKind {
	return schema.GroupKind{Group: p.Group, Kind: p.Kind}
}

// File is where the profile was read from.
func (p *Profile) File() string { return p.file }

// Parse reads a profile from its YAML. A field the format does not have, a
// path that does not parse or a lifecycle that is not one is an error that
// names the file.
func Parse(file string, data []byte) (*Profile, error) {
	p := &Profile{file: file}
	if err := yaml.UnmarshalStrict(data, p); err != nil {
		return nil, fmt.Errorf("profile %s: %w", file, err)
	}
	if err := p.check(); err != nil {
		return nil, fmt.Errorf("profile %s: %w", file, err)
	}
	return p, nil
}

func (p *Profile) check() error {
	if p.Kind == "" {
		return fmt.Errorf("no kind")
	}
	if p.Resource == "" {
		return fmt.Errorf("no resource: the chart grants reading %s by it", p.Kind)
	}
	if p.Lifecycle != "" && p.Lifecycle != capability.RunToCompletion && p.Lifecycle != capability.Service {
		return fmt.Errorf("lifecycle %q is neither %s nor %s", p.Lifecycle, capability.RunToCompletion, capability.Service)
	}
	for reason, code := range p.Status.FailureCodes {
		if v1.CauseOf(code) == v1.CauseUnknown {
			return fmt.Errorf("failureCodes: %s names %q, which is no reason code Zenthros has", reason, code)
		}
	}
	paths := slices.Concat(p.Status.Message, p.Status.Active)
	for _, r := range p.Status.Rules {
		paths = append(paths, r.Path)
	}
	for _, w := range p.Status.UserFailure {
		paths = append(paths, w.paths()...)
	}
	for _, at := range []string{p.Status.StartTime, p.Status.EndTime} {
		if at != "" {
			paths = append(paths, at)
		}
	}
	for _, l := range p.Logs {
		if l.Source == "" {
			return fmt.Errorf("a log rule names no source")
		}
		paths = append(paths, l.When.paths()...)
		for _, param := range l.Params {
			paths = append(paths, param)
		}
	}
	for _, o := range p.Status.EventsFrom {
		paths = append(paths, o.Path)
		paths = append(paths, o.When.paths()...)
	}
	if a := p.Attach; a != nil {
		if a.Kind == "" {
			return fmt.Errorf("attach %s names no kind", a.Path)
		}
		paths = append(paths, a.Path)
	}
	for _, t := range p.PodTemplates {
		path, err := ParsePath(t.Path)
		if err != nil {
			return err
		}
		if t.Make && (t.Container.Name == "" || !path.fieldsOnly()) {
			return fmt.Errorf("pod template %s: make needs a path of fields and a container by name", t.Path)
		}
	}
	for _, path := range paths {
		if _, err := ParsePath(path); err != nil {
			return err
		}
	}
	return nil
}

func (w When) paths() []string {
	paths := make([]string, 0, len(w))
	for _, m := range w {
		paths = append(paths, m.Path)
	}
	return paths
}

// Holds reports whether every match of w holds on obj; an empty When does.
func (w When) Holds(obj map[string]any) bool {
	for _, m := range w {
		path := MustPath(m.Path)
		if m.Set != nil {
			if (len(path.Values(obj)) > 0) != *m.Set {
				return false
			}
			continue
		}
		if !slices.Contains(m.In, path.Text(obj)) {
			return false
		}
	}
	return true
}
