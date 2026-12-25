// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// The parts of the time Zenthros adds around a job's own code, in the order
// they happen. Each is observed by the process that does it.
const (
	// SegmentPack is the SDK packing the call (its computer says it).
	SegmentPack = "pack"
	// SegmentSave is zenthros-api checking the job and writing it.
	SegmentSave = "save"
	// SegmentDecide is from the job's create to the Scheduler's decision.
	SegmentDecide = "decide"
	// SegmentTurn is from that decision to the controller sending the job.
	SegmentTurn = "turn"
	// SegmentSend is the controller's Submit, by the gateway, to its machine.
	SegmentSend = "send"
	// SegmentStart is from that Submit to the machine's word that it runs.
	SegmentStart = "start"
	// SegmentResult is the SDK reading the result (its computer says it).
	SegmentResult = "result"
)

// JobSegment is how long each part took. The jobs that waited for a machine,
// a free slot or a limit count in no part before it was sent: that wait is
// not the hub's (zenthros_jobs has it). The controller and zenthros-api
// register it.
var JobSegment = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "zenthros_job_segment_seconds",
	Help:    "Time Zenthros adds around a job's own code, by part, of the jobs that waited for no machine.",
	Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60},
}, []string{"segment"})

// ObserveJobSegment records one job's part.
func ObserveJobSegment(segment string, took time.Duration) {
	JobSegment.WithLabelValues(segment).Observe(max(took, 0).Seconds())
}
