// SPDX-License-Identifier: Apache-2.0

package v1

import "testing"

func TestSeatWhereAndDefaults(t *testing.T) {
	tests := []struct {
		name string
		spec ZenthrosJobSpec
		mode SeatWhereMode
		want []SeatStep
	}{
		{name: "pool", spec: ZenthrosJobSpec{PoolRef: "gpu"}, mode: SeatWherePool, want: []SeatStep{SeatStepReuse, SeatStepCreate}},
		{name: "backends", spec: ZenthrosJobSpec{Target: Target{Backends: []string{"vm-a"}}}, mode: SeatWhereBackends, want: []SeatStep{SeatStepBackends}},
		{name: "both", spec: ZenthrosJobSpec{PoolRef: "gpu", Target: Target{Backends: []string{"vm-a"}}}, mode: SeatWhereBoth, want: []SeatStep{SeatStepBackends, SeatStepReuse, SeatStepCreate}},
		{name: "scheduler", spec: ZenthrosJobSpec{}, mode: SeatWhereScheduler, want: []SeatStep{SeatStepReuse, SeatStepCreate}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := SeatWhere(test.spec); got != test.mode {
				t.Fatalf("SeatWhere = %q, want %q", got, test.mode)
			}
			got := test.spec.ResolvedAcquire()
			if !seatStepsEqual(got, test.want) {
				t.Fatalf("ResolvedAcquire = %v, want %v", got, test.want)
			}
			if !seatStepsEqual(test.spec.ResolvedReplace(), test.want) {
				t.Fatalf("ResolvedReplace = %v, want %v", test.spec.ResolvedReplace(), test.want)
			}
		})
	}
}

func TestResolvedListsPreferWritten(t *testing.T) {
	spec := ZenthrosJobSpec{
		PoolRef:  "gpu",
		Capacity: &CapacitySpec{Acquire: []SeatStep{SeatStepCreate}},
		Resilience: &ResilienceSpec{
			OnWorkerLost: OnWorkerLostReschedule,
			Replace:      []SeatStep{SeatStepReuse},
		},
	}
	if !seatStepsEqual(spec.ResolvedAcquire(), []SeatStep{SeatStepCreate}) {
		t.Fatalf("acquire = %v, want [Create]", spec.ResolvedAcquire())
	}
	if !seatStepsEqual(spec.ResolvedReplace(), []SeatStep{SeatStepReuse}) {
		t.Fatalf("replace = %v, want [Reuse]", spec.ResolvedReplace())
	}
}

func seatStepsEqual(got, want []SeatStep) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
