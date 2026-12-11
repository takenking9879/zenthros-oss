// SPDX-License-Identifier: Apache-2.0

package spark

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utiljson "k8s.io/apimachinery/pkg/util/json"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/frameworktest"
)

func TestSparkApplicationProfileKeepsTheContract(t *testing.T) {
	frameworktest.Contract(t, "spark.sparkapplication.yaml", Adapters(), frameworktest.Cases{
		APIVersion: "spark.apache.org/v1",
		Submitted:  `{"status":{"currentState":{"currentStateSummary":"DriverRequested"}}}`,
		Running:    `{"status":{"currentState":{"currentStateSummary":"RunningHealthy"}}}`,
		Succeeded:  `{"status":{"currentState":{"currentStateSummary":"Succeeded"}}}`,
		Failed:     `{"status":{"currentState":{"currentStateSummary":"DriverStartTimedOut","message":"the driver did not start in time"}}}`,
	})
}

func application(t *testing.T, text string) *unstructured.Unstructured {
	t.Helper()
	obj := &unstructured.Unstructured{Object: map[string]any{}}
	if err := utiljson.Unmarshal([]byte(text), &obj.Object); err != nil {
		t.Fatal(err)
	}
	obj.SetAPIVersion("spark.apache.org/v1")
	obj.SetKind("SparkApplication")
	obj.SetName("pi")
	return obj
}

func stateOf(t *testing.T, text string) backend.JobState {
	t.Helper()
	return status{}.State(application(t, text))
}

// The operator's words that name a known cause give its code and phase,
// its history the start, its attempt the restarts.
func TestTheOperatorsWordsTimesAndRestarts(t *testing.T) {
	state := stateOf(t, `{"status":{
"currentState":{"currentStateSummary":"SchedulingFailure","message":"0/1 nodes are available: 1 Insufficient cpu","lastTransitionTime":"2026-08-07T10:02:00Z"},
"currentAttemptSummary":{"attemptInfo":{"restartCounter":2},
  "stateTransitionHistory":{"running":{"currentStateSummary":"RunningHealthy","lastTransitionTime":"2026-08-07T10:01:00Z"}}}}}`)
	if state.Phase != v1.PhaseUnschedulable || state.Restarts != 2 {
		t.Fatalf("state = %#v", state)
	}
	if state.StartTime == nil || !state.StartTime.Time.Equal(time.Date(2026, 8, 7, 10, 1, 0, 0, time.UTC)) {
		t.Errorf("start = %v", state.StartTime)
	}
	if len(state.Reasons) != 1 || state.Reasons[0].Code != v1.ReasonInsufficientCPU {
		t.Errorf("reasons = %#v", state.Reasons)
	}
}

// Once the operator lets the resources go, the outcome is in the history:
// its newest end, or else a failure it saw, or a run it saw end.
func TestAReleasedApplicationEndsAsItsHistorySays(t *testing.T) {
	for name, c := range map[string]struct {
		text    string
		phase   v1.Phase
		message string
	}{
		"a failure": {`{"status":{"currentState":{"currentStateSummary":"ResourceReleased"},
"stateTransitionHistory":{"1":{"currentStateSummary":"RunningHealthy"},"2":{"currentStateSummary":"Failed"}}}}`, v1.PhaseFailed, ""},
		"a healthy run": {`{"status":{"currentState":{"currentStateSummary":"ResourceReleased"},
"stateTransitionHistory":{"1":{"currentStateSummary":"Submitted"},"2":{"currentStateSummary":"RunningHealthy"}}}}`, v1.PhaseSucceeded, ""},
		"kept, succeeded": {`{"status":{"currentState":{"currentStateSummary":"TerminatedWithoutReleaseResources","lastTransitionTime":"2026-08-07T10:03:01Z"},
"stateTransitionHistory":{"1":{"currentStateSummary":"RunningHealthy","lastTransitionTime":"2026-08-07T10:02:00Z"},
"2":{"currentStateSummary":"Succeeded","lastTransitionTime":"2026-08-07T10:03:00Z","message":"Spark application completed successfully."},
"3":{"currentStateSummary":"TerminatedWithoutReleaseResources","lastTransitionTime":"2026-08-07T10:03:01Z"}}}}`, v1.PhaseSucceeded, "Spark application completed successfully."},
		"kept, failed": {`{"status":{"currentState":{"currentStateSummary":"TerminatedWithoutReleaseResources"},
"stateTransitionHistory":{"1":{"currentStateSummary":"RunningHealthy","lastTransitionTime":"2026-08-07T10:02:00Z"},
"2":{"currentStateSummary":"Failed","lastTransitionTime":"2026-08-07T10:03:00Z","message":"driver exited 1"}}}}`, v1.PhaseFailed, "driver exited 1"},
	} {
		t.Run(name, func(t *testing.T) {
			state := stateOf(t, c.text)
			if state.Phase != c.phase || !strings.Contains(state.Message, c.message) || !strings.HasPrefix(state.Message, "SparkApplication/pi ") {
				t.Fatalf("state = %#v, want %s saying %q", state, c.phase, c.message)
			}
			if (c.phase == v1.PhaseFailed) != (len(state.Reasons) == 1) {
				t.Fatalf("reasons = %v", state.Reasons)
			}
			if c.message != "" && state.CompletionTime == nil {
				t.Fatal("an end in the history and no completion time")
			}
		})
	}
}
