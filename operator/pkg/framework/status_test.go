// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
)

func objectWithStatus(kind string, status map[string]any) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{"status": status}}
	obj.SetKind(kind)
	obj.SetName("train")
	return obj
}

func conds(pairs ...string) map[string]any {
	var list []any
	for i := 0; i+1 < len(pairs); i += 2 {
		list = append(list, map[string]any{"type": pairs[i], "status": pairs[i+1], "reason": pairs[i] + "Reason", "message": pairs[i] + " said so"})
	}
	return map[string]any{"conditions": list}
}

func registryOf(t *testing.T, adapters Adapters, profiles ...string) *Registry {
	t.Helper()
	var parsed []*Profile
	for i, yaml := range profiles {
		p, err := Parse(string(rune('a'+i))+".yaml", []byte(yaml))
		if err != nil {
			t.Fatal(err)
		}
		parsed = append(parsed, p)
	}
	r, err := NewRegistry(adapters, parsed...)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// An object with no profile reads by the generic rule, the way batch/v1 Jobs
// and the Kubeflow training jobs write their conditions; a job's override
// reads operators that report otherwise (Volcano's phase string, a serving
// object's Ready).
func TestGenericReadingAndTheJobsOverride(t *testing.T) {
	volcano := Override{PhasePath: &v1.PhasePath{Path: "status.state.phase", Succeeded: []string{"Completed"}, Failed: []string{"Failed", "Aborted"}, Running: []string{"Running"}}}
	serving := Override{RunningWhen: []v1.ConditionMatch{{Type: "Ready", Status: "True"}}}
	generic := registryOf(t, Adapters{})
	for name, tc := range map[string]struct {
		obj      *unstructured.Unstructured
		override Override
		want     v1.Phase
	}{
		"batch Complete":             {objectWithStatus("Job", conds("Complete", "True")), Override{}, v1.PhaseSucceeded},
		"batch Failed":               {objectWithStatus("Job", conds("Failed", "True")), Override{}, v1.PhaseFailed},
		"batch active":               {objectWithStatus("Job", map[string]any{"active": int64(1)}), Override{}, v1.PhaseRunning},
		"pytorch created":            {objectWithStatus("PyTorchJob", conds("Created", "True")), Override{}, v1.PhaseSubmitted},
		"pytorch running":            {objectWithStatus("PyTorchJob", conds("Created", "True", "Running", "True")), Override{}, v1.PhaseRunning},
		"pytorch restarting":         {objectWithStatus("PyTorchJob", conds("Running", "False", "Restarting", "True")), Override{}, v1.PhaseRunning},
		"pytorch succeeded":          {objectWithStatus("PyTorchJob", conds("Running", "False", "Succeeded", "True")), Override{}, v1.PhaseSucceeded},
		"pytorch failed":             {objectWithStatus("PyTorchJob", conds("Running", "False", "Failed", "True")), Override{}, v1.PhaseFailed},
		"complete wins over failed":  {objectWithStatus("Job", conds("Failed", "True", "Complete", "True")), Override{}, v1.PhaseSucceeded},
		"false condition is ignored": {objectWithStatus("PyTorchJob", conds("Failed", "False")), Override{}, v1.PhaseSubmitted},
		"custom failure":             {objectWithStatus("Widget", conds("Broken", "True")), Override{FailureWhen: []v1.ConditionMatch{{Type: "Broken"}}}, v1.PhaseFailed},
		"volcano running":            {objectWithStatus("Job", map[string]any{"state": map[string]any{"phase": "Running"}}), volcano, v1.PhaseRunning},
		"volcano completed":          {objectWithStatus("Job", map[string]any{"state": map[string]any{"phase": "Completed"}}), volcano, v1.PhaseSucceeded},
		"volcano aborted":            {objectWithStatus("Job", map[string]any{"state": map[string]any{"phase": "Aborted"}}), volcano, v1.PhaseFailed},
		"volcano pending":            {objectWithStatus("Job", map[string]any{"state": map[string]any{"phase": "Pending"}}), volcano, v1.PhaseSubmitted},
		// Serving (docs/serving.md): RayService and InferenceService say Ready,
		// not Running, so the documented override is runningWhen Ready.
		"rayservice ready":            {objectWithStatus("RayService", conds("Ready", "True")), serving, v1.PhaseRunning},
		"inferenceservice ready":      {objectWithStatus("InferenceService", conds("Ready", "True")), serving, v1.PhaseRunning},
		"rayservice without override": {objectWithStatus("RayService", conds("Ready", "True")), Override{}, v1.PhaseSubmitted},
	} {
		t.Run(name, func(t *testing.T) {
			if got := generic.State(tc.obj, tc.override); got.Phase != tc.want {
				t.Fatalf("phase = %s (%q), want %s", got.Phase, got.Message, tc.want)
			}
		})
	}
}

// A failure is the operator's condition as it wrote it, after the object's
// kind and name; a phase's failure, the object's status.message after it.
func TestAFailureSaysTheOperatorsWords(t *testing.T) {
	generic := registryOf(t, Adapters{})
	obj := objectWithStatus("PyTorchJob", map[string]any{"conditions": []any{
		map[string]any{"type": "Failed", "status": "True", "reason": "PyTorchJobFailed", "message": "boom: CUDA OOM"},
	}})
	state := generic.State(obj, Override{})
	const want = "PyTorchJob/train condition Failed=True reason=PyTorchJobFailed: boom: CUDA OOM"
	if state.Message != want || len(state.Reasons) != 1 || state.Reasons[0].Detail != want || state.Reasons[0].Code != v1.ReasonProcessFailed {
		t.Fatalf("state = %+v, want message %q", state, want)
	}
	aborted := objectWithStatus("Job", map[string]any{"state": map[string]any{"phase": "Aborted"}, "message": "queue closed"})
	state = generic.State(aborted, Override{PhasePath: &v1.PhasePath{Path: "status.state.phase", Failed: []string{"Aborted"}}})
	if state.Message != `Job/train status.state.phase="Aborted": queue closed` {
		t.Fatalf("phase failure message = %q", state.Message)
	}
}

const rayLike = `
group: example.io
kind: Run
resource: runs
status:
  rules:
    - {path: status.jobStatus, succeeded: [SUCCEEDED], failed: [FAILED], cancelled: [STOPPED]}
    - {path: status.deployment, failed: [Failed], running: [Running]}
  message: [status.reason, status.message]
  userFailure:
    - [{path: status.reason, in: [AppFailed]}]
    - [{path: status.reason, in: [""]}, {path: status.jobStatus, in: [FAILED]}]
  startTime: status.startTime
  workloadContainer: {index: 1}
`

func run(status map[string]any) *unstructured.Unstructured {
	obj := objectWithStatus("Run", status)
	obj.SetAPIVersion("example.io/v1")
	return obj
}

// A profile's rules read in order, the first whose value is listed deciding,
// before its conditions; a value no rule lists goes on to the next.
func TestAProfilesRulesReadInOrder(t *testing.T) {
	r := registryOf(t, Adapters{}, rayLike)
	for name, tc := range map[string]struct {
		status map[string]any
		want   v1.Phase
	}{
		"job status first":       {map[string]any{"jobStatus": "SUCCEEDED", "deployment": "Failed"}, v1.PhaseSucceeded},
		"stopped is cancelled":   {map[string]any{"jobStatus": "STOPPED"}, v1.PhaseCancelled},
		"an unlisted value":      {map[string]any{"jobStatus": "PENDING", "deployment": "Running"}, v1.PhaseRunning},
		"no rule, a condition":   {conds("Running", "True"), v1.PhaseRunning},
		"nothing yet":            {map[string]any{}, v1.PhaseSubmitted},
		"the deployment failing": {map[string]any{"deployment": "Failed"}, v1.PhaseFailed},
	} {
		t.Run(name, func(t *testing.T) {
			if got := r.State(run(tc.status), Override{}); got.Phase != tc.want {
				t.Fatalf("phase = %s (%q), want %s", got.Phase, got.Message, tc.want)
			}
		})
	}
}

// A failure is the user's program's when one of the profile's userFailure
// holds, whatever the program wrote, and the workload never ran otherwise;
// its detail is the first of the profile's message paths that is set.
func TestAProfileSaysWhoseAFailureIs(t *testing.T) {
	r := registryOf(t, Adapters{}, rayLike)
	for name, tc := range map[string]struct {
		status map[string]any
		code   string
	}{
		"the app failed":         {map[string]any{"jobStatus": "FAILED", "reason": "AppFailed"}, v1.ReasonProcessFailed},
		"failed with no reason":  {map[string]any{"jobStatus": "FAILED"}, v1.ReasonProcessFailed},
		"its submission failed":  {map[string]any{"jobStatus": "FAILED", "reason": "SubmissionFailed"}, v1.ReasonSubmissionFailed},
		"the deployment, unsaid": {map[string]any{"deployment": "Failed", "message": "head pod never ready"}, v1.ReasonSubmissionFailed},
		// The program's own words (Ray puts its last log lines in the
		// message) never name the cluster's failure: the program failed.
		"the app failed, saying evicted": {map[string]any{"jobStatus": "FAILED", "reason": "AppFailed",
			"message": "Job entrypoint command failed with exit code 1, last available logs:\nKeyError: cache entry evicted\ninsufficient memory for the batch"}, v1.ReasonProcessFailed},
		// A failure that is not the program's is still read for what it says.
		"its submission, over quota": {map[string]any{"jobStatus": "FAILED", "reason": "SubmissionFailed", "message": "pods is forbidden: exceeded quota"}, v1.ReasonQuotaExceeded},
	} {
		t.Run(name, func(t *testing.T) {
			got := r.State(run(tc.status), Override{})
			if got.Phase != v1.PhaseFailed || got.Reasons[0].Code != tc.code {
				t.Fatalf("state = %s %v, want Failed %s", got.Phase, got.Reasons, tc.code)
			}
		})
	}
	got := r.State(run(map[string]any{"deployment": "Failed", "message": "head pod never ready"}), Override{})
	if got.Message != `Run/train status.deployment="Failed": head pod never ready` {
		t.Fatalf("message = %q", got.Message)
	}
}

// A job that says how its status reads says it all: its own conditions over
// the generic ones, and neither the profile's rules nor its adapter.
func TestTheJobsReadingReplacesTheProfiles(t *testing.T) {
	r := registryOf(t, Adapters{}, rayLike)
	obj := run(map[string]any{"jobStatus": "SUCCEEDED", "conditions": []any{map[string]any{"type": "Broken", "status": "True"}}})
	if got := r.State(obj, Override{FailureWhen: []v1.ConditionMatch{{Type: "Broken"}}}); got.Phase != v1.PhaseFailed {
		t.Fatalf("the job's failureWhen gave %s: the profile's rules read over it", got.Phase)
	}
	adapted := registryOf(t, Adapters{Status: map[string]StatusAdapter{"fixed": fixedState(v1.PhaseRunning)}}, `{group: example.io, kind: Run, resource: runs, status: {adapter: fixed}}`)
	if got := adapted.State(run(nil), Override{}); got.Phase != v1.PhaseRunning {
		t.Fatalf("the adapter's reading gave %s", got.Phase)
	}
	if got := adapted.State(run(conds("Failed", "True")), Override{RunningWhen: []v1.ConditionMatch{{Type: "Ready"}}}); got.Phase != v1.PhaseFailed {
		t.Fatalf("the job's override gave %s: the adapter read over it", got.Phase)
	}
}

type fixedState v1.Phase

func (f fixedState) State(*unstructured.Unstructured) backend.JobState {
	return backend.JobState{Phase: v1.Phase(f)}
}

// The start the profile reads is the state's; the workload container is the
// one the profile names, by its index in the pods.
func TestAProfileReadsTimesAndTheWorkloadContainer(t *testing.T) {
	r := registryOf(t, Adapters{}, rayLike)
	got := r.State(run(map[string]any{"deployment": "Running", "startTime": "2026-12-08T10:00:00Z"}), Override{})
	if got.StartTime == nil || got.StartTime.UTC().Format("15:04") != "10:00" {
		t.Fatalf("start = %v", got.StartTime)
	}
	pods := []corev1.Pod{{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "sidecar"}, {Name: "ray-head"}}}}}
	if container, detailOnly := r.Workload(run(nil), pods); container != "ray-head" || !detailOnly {
		t.Fatalf("workload = %q, detail only %v; want ray-head, true (podsDecide not set)", container, detailOnly)
	}
	if container, detailOnly := registryOf(t, Adapters{}).Workload(run(nil), pods); container != "" || !detailOnly {
		t.Fatalf("no profile: workload = %q, %v; its operator decides", container, detailOnly)
	}
}

// A profile that does not parse, names a field the format has not (the
// endpoints a Service publishes are its job's, not its kind's), or names
// code the agent does not have is refused where it is read, naming its file.
func TestAProfileIsCheckedWhereItIsRead(t *testing.T) {
	for name, tc := range map[string]struct{ yaml, want string }{
		"unknown field":   {`{group: g, kind: K, resource: ks, statsu: {}}`, `unknown field "statsu"`},
		"no kind":         {`{group: g}`, "no kind"},
		"bad path":        {`{group: g, kind: K, resource: ks, status: {rules: [{path: "status..x"}]}}`, "empty field"},
		"bad lifecycle":   {`{group: g, kind: K, resource: ks, lifecycle: Forever}`, "lifecycle"},
		"unclosed [":      {`{group: g, kind: K, resource: ks, status: {message: ["status.x[0"]}}`, "unclosed"},
		"log rule source": {`{group: g, kind: K, resource: ks, logs: [{when: []}]}`, "names no source"},
		"no resource":     {`{group: g, kind: K}`, "no resource"},
		"attach no kind":  {`{group: g, kind: K, resource: ks, attach: {path: spec.on, group: g}}`, "names no kind"},
		"attach bad path": {`{group: g, kind: K, resource: ks, attach: {path: "spec..on", group: g, kind: C}}`, "empty field"},
		// Where a Service publishes is the job's (its Manifest's endpointFrom):
		// the hub keeps the URLs only of a job that names them (fit.Endpoints).
		"endpoints of the kind": {`{group: g, kind: K, resource: ks, endpointFrom: [{name: http, path: status.url}]}`, `unknown field "endpointFrom"`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse("bad.yaml", []byte(tc.yaml))
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "bad.yaml") {
				t.Fatalf("err = %v, want it to say %q and name the file", err, tc.want)
			}
		})
	}
	p, err := Parse("adapted.yaml", []byte(`{group: g, kind: K, resource: ks, status: {adapter: missing}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewRegistry(Adapters{}, p); err == nil || !strings.Contains(err.Error(), `"missing"`) {
		t.Fatalf("an adapter the agent lacks: %v", err)
	}
	twice, _ := Parse("twice.yaml", []byte(`{group: g, kind: K, resource: ks}`))
	if _, err := NewRegistry(Adapters{}, twice, twice); err == nil {
		t.Fatal("two profiles of one kind were taken")
	}
}

// A running Service object's URLs are read by its endpointFrom, all of them
// or none; a cluster-local name is reached inside the cluster only.
func TestEndpoints(t *testing.T) {
	from := []v1.EndpointSource{
		{Name: "http", Path: "status.url"},
		{Name: "internal", Path: "status.address.url"},
	}
	running := backend.JobState{Phase: v1.PhaseRunning}
	both := objectWithStatus("InferenceService", map[string]any{
		"url":     "https://llm.example.com",
		"address": map[string]any{"url": "http://llm.tenant-a.svc.cluster.local"},
	})
	got := Endpoints(both, from, running)
	if got.EndpointProblem != "" || len(got.Endpoints) != 2 {
		t.Fatalf("both published: %+v", got)
	}
	if e := got.Endpoints[0]; e.Name != "http" || e.URL != "https://llm.example.com" || e.Scope != v1.EndpointScopePublic {
		t.Errorf("public endpoint %+v", e)
	}
	if e := got.Endpoints[1]; e.Name != "internal" || e.Scope != v1.EndpointScopeCluster {
		t.Errorf("cluster endpoint %+v", e)
	}
	half := objectWithStatus("InferenceService", map[string]any{"url": "https://llm.example.com"})
	if got := Endpoints(half, from, running); len(got.Endpoints) != 0 || got.EndpointProblem != v1.EndpointWaitingForPort {
		t.Errorf("one path not set yet: %+v, want none and WaitingForPort", got)
	}
	relative := objectWithStatus("InferenceService", map[string]any{"url": "/v1", "address": map[string]any{"url": "http://x"}})
	if got := Endpoints(relative, from, running); len(got.Endpoints) != 0 || got.EndpointProblem != v1.EndpointUnresolved {
		t.Errorf("a relative URL: %+v, want none and EndpointUnresolved", got)
	}
	// Only a running object publishes; one without endpointFrom never does.
	if got := Endpoints(both, from, backend.JobState{Phase: v1.PhaseSubmitted}); got.Endpoints != nil || got.EndpointProblem != "" {
		t.Errorf("not running: %+v", got)
	}
	if got := Endpoints(both, nil, running); got.Endpoints != nil || got.EndpointProblem != "" {
		t.Errorf("no endpointFrom: %+v", got)
	}
}
