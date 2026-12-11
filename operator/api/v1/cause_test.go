// SPDX-License-Identifier: Apache-2.0

package v1

import "testing"

func TestWaitingForNamesTheOneThingAJobWaitsFor(t *testing.T) {
	pending := func(code string) ZenthrosJobStatus {
		return ZenthrosJobStatus{Phase: PhasePending, Reasons: []Reason{{Code: code}}}
	}
	held := ZenthrosJobStatus{Phase: PhasePending, Reasons: []Reason{{Code: ReasonExclusiveQueued}},
		Scheduling: &SchedulingStatus{Decision: SchedulingDecision{Held: true}}}
	for name, c := range map[string]struct {
		job  ZenthrosJob
		want Wait
	}{
		"just created":       {ZenthrosJob{}, WaitAdmissionQueue},
		"machine booting":    {ZenthrosJob{Status: pending(ReasonCapacityBooting)}, WaitMachineStarting},
		"all taken":          {ZenthrosJob{Status: pending(ReasonExclusiveQueued)}, WaitNoFreeSlot},
		"workspace-limit":    {ZenthrosJob{Status: held}, WaitWorkspaceLimit},
		"quota of machines":  {ZenthrosJob{Status: pending(ReasonQuotaExceeded)}, WaitWorkspaceLimit},
		"budget":             {ZenthrosJob{Status: pending(ReasonBudgetExceeded)}, WaitSpendCap},
		"nothing fits":       {ZenthrosJob{Status: ZenthrosJobStatus{Phase: PhaseUnschedulable, Reasons: []Reason{{Code: ReasonUnschedulable}}}}, WaitNoCandidate},
		"upstream running":   {ZenthrosJob{Spec: ZenthrosJobSpec{DependsOn: []string{"a"}}, Status: pending(ReasonDependencyNotReady)}, WaitUpstream},
		"running":            {ZenthrosJob{Status: ZenthrosJobStatus{Phase: PhaseRunning}}, ""},
		"sent to a machine":  {ZenthrosJob{Status: ZenthrosJobStatus{Phase: PhasePending, BackendJobName: "j"}}, ""},
		"ended":              {ZenthrosJob{Status: ZenthrosJobStatus{Phase: PhaseFailed}}, ""},
		"a code of no queue": {ZenthrosJob{Status: pending(ReasonQueueFull)}, WaitAdmissionQueue},
	} {
		if got := c.job.WaitingFor(); got != c.want {
			t.Errorf("%s: waits for %q, want %q", name, got, c.want)
		}
	}
}

func TestCauseOfAnUnclassifiedCodeIsUnknown(t *testing.T) {
	for code, want := range map[string]Cause{
		ReasonProcessFailed: CauseJob, ReasonPreempted: CauseCloud, ReasonSubmissionFailed: CauseHub, "A_NEW_CODE": CauseUnknown,
	} {
		if got := CauseOf(code); got != want {
			t.Errorf("CauseOf(%s) = %s, want %s", code, got, want)
		}
	}
}
