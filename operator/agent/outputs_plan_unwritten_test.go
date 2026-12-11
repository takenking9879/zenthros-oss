// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/internal/grpc/envelope"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// A job's outputs are saved from the plan Submit writes on the machine's
// disk. When that write fails (a full disk, a state folder it may not
// write), Submit logs it and runs the job anyway (handlers.go, planOutputs);
// at its end no plan is found (outputSaver.start), so the end goes as it
// is: Succeeded, no OUTPUTS_NOT_SAVED, and the folder never reaches its
// bucket. The job should either not start or end saying its outputs are not
// saved.
func TestAJobWhoseOutputsPlanWasNotWrittenDoesNotEndAsIfSaved(t *testing.T) {
	exec := &outputsExecutor{mockExecutor: newMockExecutor(), root: t.TempDir()}
	// The state folder is a file: no plan can be written under it.
	state := filepath.Join(t.TempDir(), "state")
	if err := os.WriteFile(state, []byte("not a folder"), 0o600); err != nil {
		t.Fatal(err)
	}
	files := &fakeFiles{}
	a := outputsAgent(t, exec, state, files)
	spec := jobspec.JobSpec{ID: "job-1", Name: "j", Namespace: "tenant-a", Kind: v1.WorkloadKindJob, Entrypoint: "true",
		Env: map[string]string{backend.DataOutputEnv: "s3://b/runs/r1", backend.DataOutputURIEnv: "s3://b/runs/r1"}}
	job, err := envelope.Encode(spec)
	if err != nil {
		t.Fatal(err)
	}
	resp := a.Submit(context.Background(), &agentpb.SubmitRequest{RequestId: "r", Job: job})
	if resp.GetError() != "" {
		// Refused: nothing runs whose outputs would be lost, and it says why.
		if !strings.Contains(resp.GetError(), "outputs") {
			t.Fatalf("refused with %q, which does not name the outputs", resp.GetError())
		}
		// The workload the executor started is stopped: the hub, told the
		// submit failed, tracks none.
		if want := []string{"zenthros-job-1.service"}; !slices.Equal(exec.cancelled, want) {
			t.Fatalf("refused, but cancelled %v, want %v: the workload runs with no one tracking it", exec.cancelled, want)
		}
		return
	}
	handle := resp.GetHandleName()
	folder := filepath.Join(exec.root, "job-1", "output")
	if err := os.MkdirAll(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "model.pt"), []byte("weights"), 0o644); err != nil {
		t.Fatal(err)
	}
	exec.setPhase(handle, v1.PhaseSucceeded)
	got := statusOf(a, handle)
	saidSo := false
	for _, r := range got.GetReasons() {
		saidSo = saidSo || r.GetCode() == v1.ReasonOutputsNotSaved
	}
	if got.GetPhase() == string(v1.PhaseSucceeded) && !saidSo && len(files.got) == 0 {
		t.Fatalf("the job ended %s with no %s, and its outputs folder never reached its bucket", got.GetPhase(), v1.ReasonOutputsNotSaved)
	}
}
