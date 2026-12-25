// SPDX-License-Identifier: Apache-2.0

package batch

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utiljson "k8s.io/apimachinery/pkg/util/json"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/frameworktest"
)

func TestJobProfileKeepsTheContract(t *testing.T) {
	frameworktest.Contract(t, "batch.job.yaml", Adapters(), frameworktest.Cases{
		APIVersion: "batch/v1",
		Submitted:  `{"status":{}}`,
		Running:    `{"status":{"active":2,"startTime":"2026-12-08T10:00:00Z"}}`,
		// A stale Failed next to Complete: only Complete ends a Job well.
		Succeeded: `{"status":{"succeeded":1,"conditions":[{"type":"Failed","status":"False"},{"type":"Complete","status":"True"}]}}`,
		Failed:    `{"status":{"failed":4,"conditions":[{"type":"Failed","status":"True","reason":"BackoffLimitExceeded","message":"Job has reached the specified backoff limit"}]}}`,
	})
}

func job(t *testing.T, text string) *unstructured.Unstructured {
	t.Helper()
	obj := &unstructured.Unstructured{Object: map[string]any{}}
	if err := utiljson.Unmarshal([]byte(text), &obj.Object); err != nil {
		t.Fatal(err)
	}
	obj.SetAPIVersion("batch/v1")
	obj.SetKind("Job")
	obj.SetName("train")
	return obj
}

func registry(t *testing.T) *framework.Registry {
	t.Helper()
	r, err := framework.NewRegistry(Adapters(), frameworktest.Load(t, "batch.job.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// Only the Complete condition ends a Job: an indexed Job with one index
// succeeded and another still in backoff counts succeeded>0 and active==0,
// and read off the counts it was Succeeded (K9). A failed pod the Job may
// retry is not its end either.
func TestOnlyTheCompleteConditionEndsAJob(t *testing.T) {
	r := registry(t)
	for _, c := range []struct {
		name, status string
		want         v1.Phase
	}{
		{"one index done, another in backoff", `{"status":{"succeeded":1,"failed":1}}`, v1.PhaseSubmitted},
		{"a failed pod the Job may retry", `{"status":{"failed":1}}`, v1.PhaseSubmitted},
		{"running", `{"status":{"active":1}}`, v1.PhaseRunning},
		{"Complete after a retried pod failed", `{"status":{"failed":1,"conditions":[{"type":"Complete","status":"True"}]}}`, v1.PhaseSucceeded},
	} {
		if got := r.State(job(t, c.status), framework.Override{}).Phase; got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
}

// A Job is Complete only when its pods exited 0: that is its exit code.
func TestACompleteJobExitedZero(t *testing.T) {
	state := registry(t).State(job(t, `{"status":{"conditions":[{"type":"Complete","status":"True"}]}}`), framework.Override{})
	if state.Phase != v1.PhaseSucceeded || state.ExitCode == nil || *state.ExitCode != 0 {
		t.Fatalf("state = %s exit %v, want Succeeded exit 0", state.Phase, state.ExitCode)
	}
}

// A Job's failure says the Job controller's words, and the cause it names:
// past its activeDeadlineSeconds is DEADLINE_EXCEEDED, a backoff that ran out
// is the program's.
func TestAJobsFailureIsTheJobControllersWords(t *testing.T) {
	r := registry(t)
	state := r.State(job(t, `{"status":{"failed":3,"conditions":[
{"type":"FailureTarget","status":"True","reason":"BackoffLimitExceeded"},
{"type":"Failed","status":"True","reason":"BackoffLimitExceeded","message":"Job has reached the specified backoff limit"}]}}`), framework.Override{})
	want := "Job/train condition Failed=True reason=BackoffLimitExceeded: Job has reached the specified backoff limit"
	if state.Phase != v1.PhaseFailed || state.Message != want {
		t.Fatalf("state = %s %q, want Failed %q", state.Phase, state.Message, want)
	}
	if len(state.Reasons) != 1 || state.Reasons[0].Code != v1.ReasonProcessFailed || state.Reasons[0].Detail != want {
		t.Fatalf("reasons = %+v", state.Reasons)
	}
	late := r.State(job(t, `{"status":{"conditions":[{"type":"Failed","status":"True","reason":"DeadlineExceeded","message":"Job was active longer than specified deadline"}]}}`), framework.Override{})
	if len(late.Reasons) != 1 || late.Reasons[0].Code != v1.ReasonDeadlineExceeded {
		t.Fatalf("a Job past its deadline: %+v", late.Reasons)
	}
}
