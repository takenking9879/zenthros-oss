// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"slices"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
)

// IdleSnapshotsOfSharedUnits is one exclusive idle unit per shared unit the
// jobs show: a unit a job queues on (v1.SharedUnitOf), and a unit a running
// Service job keeps standing (v1.StandingUnitOf). A unit is occupied while a
// job on it was sent there or holds it, the queue's own rule. The jobs are
// those that have not ended: a unit whose last job ended stays seen while
// its Service job stands, and idles. runsOn is seats.RunsOn, given by the
// controller: this package is linked by the agent too, and seats is the
// hub's.
func IdleSnapshotsOfSharedUnits(jobs []v1.ZenthrosJob, runsOn func(*v1.ZenthrosJob) string) []IdleSnapshot {
	occupied := map[string]int{}
	var seen []string
	see := func(id string) {
		if !slices.Contains(seen, id) {
			seen = append(seen, id)
		}
	}
	for i := range jobs {
		job := &jobs[i]
		if job.Status.Phase.Terminal() {
			continue
		}
		if unit, ok := v1.StandingUnitOf(job, runsOn(job)); ok {
			see(unit.ID())
		}
		unit, ok := v1.SharedUnitOf(job)
		if !ok {
			continue
		}
		see(unit.ID())
		if job.Status.BackendJobName != "" || job.Annotations[v1.AnnotationExclusiveHold] != "" {
			occupied[unit.ID()]++
		}
	}
	out := make([]IdleSnapshot, 0, len(seen))
	for _, id := range seen {
		out = append(out, IdleSnapshot{
			ID:          id,
			Type:        v1.BackendKindK8s,
			Ownership:   "External",
			RunningJobs: occupied[id],
		})
	}
	return out
}
