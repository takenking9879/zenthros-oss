// SPDX-License-Identifier: Apache-2.0

package executionreport

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func validSnapshot() Snapshot {
	return Snapshot{
		APIVersion: APIVersion,
		Kind:       Kind,
		JobID:      "uid-1",
		ProducerID: "worker-0",
		ReportID:   "rep-1",
		ProducedAt: time.Unix(1, 0).UTC(),
		Payload:    json.RawMessage(`{"accuracy":0.9}`),
	}
}

func TestValidateSnapshotAcceptsCompleteObject(t *testing.T) {
	if err := ValidateSnapshot(validSnapshot()); err != nil {
		t.Fatalf("ValidateSnapshot: %v", err)
	}
}

func TestValidateSnapshotTable(t *testing.T) {
	oversize := Snapshot(validSnapshot())
	oversize.Payload = json.RawMessage("{" + strings.Repeat(`"k":1,`, MaxPayloadBytes) + `"x":1}`)

	cases := []struct {
		name string
		mut  func(*Snapshot)
		code string
	}{
		{"wrong version", func(s *Snapshot) { s.APIVersion = "v0" }, CodeInvalidSnapshot},
		{"wrong kind", func(s *Snapshot) { s.Kind = "LogChunk" }, CodeInvalidSnapshot},
		{"missing job", func(s *Snapshot) { s.JobID = "" }, CodeInvalidSnapshot},
		{"missing producer", func(s *Snapshot) { s.ProducerID = "" }, CodeInvalidSnapshot},
		{"missing report id", func(s *Snapshot) { s.ReportID = "" }, CodeInvalidSnapshot},
		{"zero time", func(s *Snapshot) { s.ProducedAt = time.Time{} }, CodeInvalidSnapshot},
		{"array payload", func(s *Snapshot) { s.Payload = json.RawMessage(`[1]`) }, CodeInvalidJSON},
		{"empty payload", func(s *Snapshot) { s.Payload = nil }, CodeInvalidJSON},
		// The store's JSON cannot keep a NUL: the job hears it here (20#3).
		{"NUL in a value", func(s *Snapshot) { s.Payload = json.RawMessage(`{"log":"a\u0000b"}`) }, CodeInvalidJSON},
		{"NUL in a nested key", func(s *Snapshot) { s.Payload = json.RawMessage(`{"m":[{"k\u0000":1}]}`) }, CodeInvalidJSON},
		{"oversize payload", func(s *Snapshot) { *s = oversize }, CodePayloadTooLarge},
		{"file uri", func(s *Snapshot) {
			s.Artifacts = []ArtifactRef{{URI: "file:///tmp/out"}}
		}, CodeInvalidArtifactURI},
		{"postgres uri", func(s *Snapshot) {
			s.Artifacts = []ArtifactRef{{URI: "postgres://db/table"}}
		}, CodeInvalidArtifactURI},
		{"too many artifacts", func(s *Snapshot) {
			s.Artifacts = make([]ArtifactRef, MaxArtifactCount+1)
			for i := range s.Artifacts {
				s.Artifacts[i] = ArtifactRef{URI: "s3://bucket/obj"}
			}
		}, CodeInvalidArtifactURI},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := validSnapshot()
			tc.mut(&snapshot)
			err := ValidateSnapshot(snapshot)
			if err == nil {
				t.Fatal("expected error")
			}
			if CodeOf(err) != tc.code {
				t.Fatalf("code = %s, want %s (%v)", CodeOf(err), tc.code, err)
			}
		})
	}
}

func TestValidateSnapshotAllowsObjectStoreURIs(t *testing.T) {
	snapshot := validSnapshot()
	snapshot.Artifacts = []ArtifactRef{
		{URI: "s3://bucket/key", Name: "weights"},
		{URI: "gs://bucket/key"},
		{URI: "https://objects.example.com/a"},
	}
	if err := ValidateSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
}

// A producer's latest report (Outranks): the later attempt, then a final,
// then the higher sequence.
func TestOutranks(t *testing.T) {
	retry := AttemptFloor(1)
	cases := []struct {
		a, b Snapshot
		want bool
	}{
		{Snapshot{Sequence: 2}, Snapshot{Sequence: 1}, true},
		{Snapshot{Sequence: 1}, Snapshot{Sequence: 2}, false},
		// A post the job had given up on, taken by the spool after its final
		// (2026-11-09): numbered after it, it is still older.
		{Snapshot{Sequence: 5}, Snapshot{Sequence: 4, Final: true}, false},
		{Snapshot{Sequence: 4, Final: true}, Snapshot{Sequence: 5}, true},
		// A later final of the same attempt, and any report of the next one.
		{Snapshot{Sequence: 6, Final: true}, Snapshot{Sequence: 4, Final: true}, true},
		{Snapshot{Sequence: retry + 1}, Snapshot{Sequence: 4, Final: true}, true},
		{Snapshot{Sequence: 4, Final: true}, Snapshot{Sequence: retry + 1}, false},
	}
	for _, tc := range cases {
		if got := Outranks(tc.a, tc.b); got != tc.want {
			t.Errorf("Outranks(%+v, %+v) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}

// A report's number counts its producer's reports of its attempt from 1,
// whatever the attempt: what the store's cap (KeptReports) reads.
func TestNumberOfCountsWithinTheAttempt(t *testing.T) {
	for sequence, want := range map[int64]int64{1: 1, 1000: 1000, AttemptFloor(1) + 1: 1, AttemptFloor(3) + 1001: 1001} {
		if got := NumberOf(sequence); got != want {
			t.Errorf("NumberOf(%d) = %d, want %d", sequence, got, want)
		}
	}
}

func TestIsRetryableACK(t *testing.T) {
	if IsRetryableACK(ControllerAck{Accepted: true}) {
		t.Fatal("accepted ACK is not retryable")
	}
	if !IsRetryableACK(ControllerAck{ErrorCode: CodeStoreUnavailable}) {
		t.Fatal("store unavailable must replay")
	}
	if IsRetryableACK(ControllerAck{ErrorCode: CodeInvalidSnapshot}) {
		t.Fatal("validation rejection must not replay")
	}
}

// A backslash and "u0000" as text is no NUL: it is kept.
func TestAnEscapedBackslashIsNoNUL(t *testing.T) {
	snapshot := validSnapshot()
	snapshot.Payload = json.RawMessage(`{"log":"\\u0000"}`)
	if err := ValidateSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
}

// CodeOf reads the code through any wrapping, and an error without one is
// STORE_UNAVAILABLE: retried, never read as the report's own fault (c4-C2).
func TestCodeOfSeesThroughWrapsAndRetriesTheUnknown(t *testing.T) {
	if got := CodeOf(fmt.Errorf("store: %w", NewError(CodeJobMismatch, "x"))); got != CodeJobMismatch {
		t.Fatalf("wrapped = %s, want %s", got, CodeJobMismatch)
	}
	if got := CodeOf(errors.New("connection reset")); got != CodeStoreUnavailable {
		t.Fatalf("unknown = %s, want %s", got, CodeStoreUnavailable)
	}
}
