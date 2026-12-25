// SPDX-License-Identifier: Apache-2.0

package executionreport

// Outranks is whether report a is a producer's latest over b: the later
// attempt, then within one attempt a final over every report that is not,
// then the higher sequence. The agent numbers reports as its spool takes
// them, and a post the job had given up on was taken after its final (an
// agent frozen 96 s, 2026-11-09): numbered after the final, it is still the
// older report, and it hid the job's result. reportstore's latestReports
// orders rows the same way.
func Outranks(a, b Snapshot) bool {
	if attemptA, attemptB := AttemptOf(a.Sequence), AttemptOf(b.Sequence); attemptA != attemptB {
		return attemptA > attemptB
	}
	if a.Final != b.Final {
		return a.Final
	}
	return a.Sequence > b.Sequence
}

// IsRetryableACK is true when the Agent should keep the spool row and replay
// after Controller or PostgreSQL recovery.
func IsRetryableACK(ack ControllerAck) bool {
	if ack.Accepted {
		return false
	}
	return ack.ErrorCode == CodeStoreUnavailable
}

// AttemptFloor is the sequence a job's attempt numbers its reports above:
// the attempt in the high 32 bits. Every report of an attempt sorts after
// every report of the attempts before it, whichever machine's spool
// numbered them; the first attempt (0) numbers from 1.
func AttemptFloor(attempt int32) int64 {
	return int64(attempt) << 32
}

// AttemptOf is the attempt a report's sequence was numbered in
// (AttemptFloor).
func AttemptOf(sequence int64) int32 {
	return int32(sequence >> 32)
}

// NumberOf is a report's number among its producer's reports of its
// attempt, the first 1: the agent's spool numbers them one by one above the
// attempt's floor (AttemptFloor).
func NumberOf(sequence int64) int64 {
	return sequence - AttemptFloor(AttemptOf(sequence))
}
