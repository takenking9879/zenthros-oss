// SPDX-License-Identifier: Apache-2.0

package v1

// SeatWhereMode is how a job names where it may sit.
type SeatWhereMode string

const (
	SeatWherePool      SeatWhereMode = "pool"
	SeatWhereBackends  SeatWhereMode = "backends"
	SeatWhereBoth      SeatWhereMode = "both"
	SeatWhereScheduler SeatWhereMode = "scheduler"
)

// SeatWhere classifies poolRef vs target.backends.
func SeatWhere(spec ZenthrosJobSpec) SeatWhereMode {
	hasPool := spec.NamesPool()
	hasBackends := spec.Target.HasBackends()
	switch {
	case hasPool && hasBackends:
		return SeatWhereBoth
	case hasPool:
		return SeatWherePool
	case hasBackends:
		return SeatWhereBackends
	default:
		return SeatWhereScheduler
	}
}

// DefaultSeatSteps is the omitted-list default for a where mode.
func DefaultSeatSteps(mode SeatWhereMode) []SeatStep {
	switch mode {
	case SeatWhereBackends:
		return []SeatStep{SeatStepBackends}
	case SeatWhereBoth:
		return []SeatStep{SeatStepBackends, SeatStepReuse, SeatStepCreate}
	default:
		return []SeatStep{SeatStepReuse, SeatStepCreate}
	}
}

// ResolvedAcquire is written acquire, or the mode default. Empty written lists
// are invalid at admission; this helper treats them as omitted.
func (s ZenthrosJobSpec) ResolvedAcquire() []SeatStep {
	if s.Capacity != nil && len(s.Capacity.Acquire) > 0 {
		return s.Capacity.Acquire
	}
	return DefaultSeatSteps(SeatWhere(s))
}

// ResolvedReplace is written replace, or the mode default.
func (s ZenthrosJobSpec) ResolvedReplace() []SeatStep {
	if s.Resilience != nil && len(s.Resilience.Replace) > 0 {
		return s.Resilience.Replace
	}
	return DefaultSeatSteps(SeatWhere(s))
}

// LeaseFenced reports a job whose worker was lost: the lease generation
// survives but no backend holds it, so the next seat walk is replace.
func (j *ZenthrosJob) LeaseFenced() bool {
	return j != nil && j.Status.Lease != nil && j.Status.Lease.Generation > 0 && j.Status.Lease.BackendID == ""
}

// ReplacingWorker reports a job whose next seat replaces a worker it lost:
// fenced, with a loss counted. A first seat fenced by its machine finding
// no capacity (a give-back NoCapacity) is still its first.
func (j *ZenthrosJob) ReplacingWorker() bool {
	return j.LeaseFenced() && j.Status.WorkerLostRetries > 0
}
