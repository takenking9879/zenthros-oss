// SPDX-License-Identifier: Apache-2.0

// Package frameworktest is what every framework's profile promises, one
// test each framework's package runs on its own profile files (R2). A
// profile in the agent's chart whose package runs no Contract on it fails
// pkg/framework/all.
package frameworktest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utiljson "k8s.io/apimachinery/pkg/util/json"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/capability"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
)

// Dir is the agent chart's frameworks/, where every profile is: the files
// the chart installs are the files the tests read.
func Dir(t testing.TB) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return filepath.Join(dir, "..", "k3s", "helm", "zenthros-agent", "frameworks")
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above the test's folder")
		}
		dir = parent
	}
}

// Load reads one profile of Dir.
func Load(t testing.TB, file string) *framework.Profile {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(Dir(t), file))
	if err != nil {
		t.Fatal(err)
	}
	p, err := framework.Parse(file, data)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// Cases are objects of the profile's kind as its operator writes them, each
// a JSON object merged over the object's apiVersion, kind and metadata (in
// practice its status), by the phase it must read as. Cancelled is for a
// kind whose operator says so; Succeeded is left out for a Service.
type Cases struct {
	// APIVersion is the version the objects are written at.
	APIVersion string
	Submitted  string
	Running    string
	Succeeded  string
	Failed     string
	Cancelled  string
	// UserFailed and NeverRan are failures the profile tells apart
	// (Status.UserFailure): the user's program failed, or it never ran.
	UserFailed string
	NeverRan   string
}

// Contract runs what every profile promises on file, with adapters:
//   - it loads, and its adapters are there;
//   - each case reads as its phase, a run-to-completion kind's cases cover
//     Submitted, Running, Succeeded and Failed, a Service's all but
//     Succeeded;
//   - a failure says whose it is and names the object;
//   - a job that says how its status reads overrides the profile;
//   - a time the profile reads from the object is the state's.
func Contract(t *testing.T, file string, adapters framework.Adapters, cases Cases) {
	t.Helper()
	p := Load(t, file)
	registry, err := framework.NewRegistry(adapters, p)
	if err != nil {
		t.Fatal(err)
	}
	object := func(t *testing.T, status string) *unstructured.Unstructured {
		t.Helper()
		obj := &unstructured.Unstructured{Object: map[string]any{}}
		if err := utiljson.Unmarshal([]byte(status), &obj.Object); err != nil {
			t.Fatalf("case %s: %v", status, err)
		}
		obj.SetAPIVersion(cases.APIVersion)
		obj.SetKind(p.Kind)
		obj.SetNamespace("tenant-a")
		obj.SetName("w")
		return obj
	}
	if obj := object(t, "{}"); obj.GroupVersionKind().GroupKind() != p.GroupKind() {
		t.Fatalf("cases.APIVersion %q is not of the profile's group %q", cases.APIVersion, p.Group)
	}
	want := map[v1.Phase]string{
		v1.PhaseSubmitted: cases.Submitted, v1.PhaseRunning: cases.Running,
		v1.PhaseSucceeded: cases.Succeeded, v1.PhaseFailed: cases.Failed,
	}
	if p.Lifecycle == capability.Service {
		delete(want, v1.PhaseSucceeded)
		if cases.Succeeded != "" {
			t.Errorf("%s is a Service, which never succeeds: drop the Succeeded case", file)
		}
	}
	for phase, status := range want {
		if status == "" {
			t.Errorf("%s: no %s case: every profile shows how each phase reads", file, phase)
		}
	}
	if cases.Cancelled != "" {
		want[v1.PhaseCancelled] = cases.Cancelled
	}
	for phase, status := range want {
		if status == "" {
			continue
		}
		t.Run(string(phase), func(t *testing.T) {
			state := registry.State(object(t, status), framework.Override{})
			if state.Phase != phase {
				t.Fatalf("%s reads as %s (%q), want %s", status, state.Phase, state.Message, phase)
			}
			if phase == v1.PhaseFailed && (len(state.Reasons) == 0 || !strings.Contains(state.Message, p.Kind+"/w")) {
				t.Fatalf("a failure says %q with reasons %v: it names the object and whose it is", state.Message, state.Reasons)
			}
			if phase == v1.PhaseRunning && p.Status.StartTime != "" && state.StartTime == nil {
				t.Fatalf("the Running case sets %s and the state has no start", p.Status.StartTime)
			}
		})
	}
	// userFailure left out: every failure is the user's, none to tell
	// apart; empty: none is, a NeverRan case shows it.
	for name, c := range map[string]struct {
		status string
		code   string
		shown  bool
	}{
		"UserFailed": {cases.UserFailed, v1.ReasonProcessFailed, len(p.Status.UserFailure) > 0},
		"NeverRan":   {cases.NeverRan, v1.ReasonSubmissionFailed, p.Status.UserFailure != nil},
	} {
		if !c.shown {
			if c.status != "" {
				t.Errorf("%s has a %s case its userFailure cannot read as one", file, name)
			}
			continue
		}
		if c.status == "" {
			t.Errorf("%s says when a failure is the user's: a %s case shows it", file, name)
			continue
		}
		t.Run(name, func(t *testing.T) {
			state := registry.State(object(t, c.status), framework.Override{})
			if state.Phase != v1.PhaseFailed || len(state.Reasons) == 0 || state.Reasons[0].Code != c.code {
				t.Fatalf("%s reads as %s %v, want Failed %s", c.status, state.Phase, state.Reasons, c.code)
			}
		})
	}
	t.Run("the job's reading wins", func(t *testing.T) {
		override := framework.Override{PhasePath: &v1.PhasePath{Path: "status.zenthrosTest", Failed: []string{"Bad"}}}
		// The object the profile reads as healthiest.
		healthy := cases.Succeeded
		if healthy == "" {
			healthy = cases.Running
		}
		obj := object(t, healthy)
		if err := unstructured.SetNestedField(obj.Object, "Bad", "status", "zenthrosTest"); err != nil {
			t.Fatal(err)
		}
		if state := registry.State(obj, override); state.Phase != v1.PhaseFailed {
			t.Fatalf("a job's phasePath says Failed and the profile's reading gave %s", state.Phase)
		}
	})
}
