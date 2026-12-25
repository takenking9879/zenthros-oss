// SPDX-License-Identifier: Apache-2.0

package v1

// Wait is why a job that has not started is waiting, as the hub's metrics
// name it: the one thing it waits for now.
type Wait string

const (
	// WaitUpstream is a job whose dependsOn have not ended well yet.
	WaitUpstream Wait = "upstream"
	// WaitMachineStarting is a job whose machine is being made.
	WaitMachineStarting Wait = "machine_starting"
	// WaitNoFreeSlot is a job whose machines are all taken.
	WaitNoFreeSlot Wait = "no_free_slot"
	// WaitWorkspaceLimit is a job at a count its Workspace may have: a
	// template's workspace-limit or a QuotaPolicy's machines.
	WaitWorkspaceLimit Wait = "workspace_limit"
	// WaitSpendCap is a job a budget, or a suspension of new machines, holds.
	WaitSpendCap Wait = "spend_cap"
	// WaitNoCandidate is a job no machine, price or region fits.
	WaitNoCandidate Wait = "no_candidate"
	// WaitAdmissionQueue is a job that waits only for the hub: for the
	// Scheduler to decide or for the controller to send it.
	WaitAdmissionQueue Wait = "admission_queue"
)

// Waits is every Wait, the hub's own turn last.
var Waits = []Wait{WaitUpstream, WaitMachineStarting, WaitNoFreeSlot, WaitWorkspaceLimit, WaitSpendCap, WaitNoCandidate, WaitAdmissionQueue}

// WaitingFor is what a job that has not been sent to a machine waits for, ""
// once it was sent or has ended.
func (j *ZenthrosJob) WaitingFor() Wait {
	switch {
	case j.Status.Phase.Terminal() || j.Status.BackendJobName != "" || j.Status.Phase == PhaseSubmitted || j.Status.Phase == PhaseRunning:
		return ""
	case j.WaitsForUpstream():
		return WaitUpstream
	}
	if d := j.CurrentDecision(); d != nil && d.Held {
		return WaitWorkspaceLimit
	}
	if len(j.Status.Reasons) == 0 {
		return WaitAdmissionQueue
	}
	switch j.Status.Reasons[0].Code {
	case ReasonCapacityProvisioning, ReasonCapacityBooting, ReasonCapacityAwaitingEnrollment, ReasonCapacityResolving, ReasonMachineFailed:
		return WaitMachineStarting
	case ReasonExclusiveQueued, ReasonBackendBusy, ReasonPlacementUnsatisfied, ReasonBackendUnavailable, ReasonDestinationUnavailable:
		return WaitNoFreeSlot
	case ReasonQuotaExceeded:
		return WaitWorkspaceLimit
	case ReasonBudgetExceeded, ReasonProvisioningSuspended:
		return WaitSpendCap
	case ReasonUnschedulable:
		return WaitNoCandidate
	}
	return WaitAdmissionQueue
}

// Cause is where a failure came from: what the job did or asked for, the
// cloud, or the hub. The API gives it with each failed job; the hub's error
// board counts by it.
type Cause string

const (
	// CauseJob is what the job did or asked for: its code, its image, its
	// request or a limit it reached.
	CauseJob Cause = "job"
	// CauseCloud is a machine the cloud took, lost or could not make.
	CauseCloud Cause = "cloud"
	// CauseHub is a failure of Zenthros itself.
	CauseHub Cause = "hub"
	// CauseUnknown is a code nobody classified: it counts as the hub's.
	CauseUnknown Cause = "unknown"
)

// causes is where each reason a job fails for comes from.
var causes = map[string]Cause{
	ReasonProcessFailed: CauseJob, ReasonOOMKilled: CauseJob, ReasonServiceEnded: CauseJob, ReasonDeadlineExceeded: CauseJob,
	ReasonImagePullFailed: CauseJob, ReasonWorkloadForbidden: CauseJob, ReasonWorkloadInvalid: CauseJob, ReasonWorkloadNotFound: CauseJob,
	ReasonInvalidSecretSource: CauseJob, ReasonUnsupportedSecretSource: CauseJob, ReasonSecretNotFound: CauseJob,
	ReasonSecretKeyNotFound: CauseJob, ReasonSecretNamespaceForbidden: CauseJob, ReasonSecretAccessDenied: CauseJob,
	ReasonInsufficientCPU: CauseJob, ReasonInsufficientMemory: CauseJob, ReasonInsufficientGPU: CauseJob, ReasonNodeResourceMissing: CauseJob,
	ReasonSpecMismatch: CauseJob, ReasonUnsupportedKind: CauseJob, ReasonUnsupportedBackend: CauseJob, ReasonBackendForbidden: CauseJob,
	ReasonDependencyFailed: CauseJob, ReasonDependencyNotFound: CauseJob, ReasonDependencyNotReady: CauseJob,
	ReasonAdmissionRejected: CauseJob, ReasonQuotaExceeded: CauseJob, ReasonBudgetExceeded: CauseJob, ReasonUnschedulable: CauseJob,
	ReasonMemberFailed: CauseJob, ReasonCheckpointIncomplete: CauseJob, ReasonMachineLifetime: CauseJob,

	ReasonProviderGone: CauseCloud, ReasonPreempted: CauseCloud, ReasonVMFailed: CauseCloud, ReasonMachineFailed: CauseCloud,
	ReasonCapacityFailed: CauseCloud, ReasonPodEvicted: CauseCloud, ReasonWorkerLost: CauseCloud, ReasonAgentDead: CauseCloud,
	ReasonNetworkPartition: CauseCloud, ReasonDestinationUnavailable: CauseCloud,

	ReasonSubmissionFailed: CauseHub, ReasonSubmitRetriesExhausted: CauseHub, ReasonSecretResolutionFailed: CauseHub,
	ReasonBackendUnavailable: CauseHub, ReasonLogsNotSaved: CauseHub, ReasonOutputsNotSaved: CauseJob,
}

// FailureCause is where the job's failure came from, by its first reason's
// code; "" for a job that has not failed.
func (j *ZenthrosJob) FailureCause() Cause {
	if j.Status.Phase != PhaseFailed {
		return ""
	}
	if len(j.Status.Reasons) == 0 {
		return CauseUnknown
	}
	return CauseOf(j.Status.Reasons[0].Code)
}

// CauseOf is where a job's failure with that reason code came from.
func CauseOf(code string) Cause {
	if cause, ok := causes[code]; ok {
		return cause
	}
	return CauseUnknown
}
