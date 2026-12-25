// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/internal/grpc/envelope"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// The report spool is where a job's results, checkpoints and children go
// before the hub has them. When it does not open, NewWithExecutor logs
// "reports disabled" and the agent runs on: no report socket, and every job
// it takes starts without its report token (injectReportEnv), so whatever
// it reports is refused and its results never reach the hub. A machine
// that cannot keep reports should take no job.
func TestAnAgentWhoseReportSpoolDidNotOpenTakesNoJob(t *testing.T) {
	notAFolder := filepath.Join(t.TempDir(), "state")
	if err := os.WriteFile(notAFolder, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	exec := &outputsExecutor{mockExecutor: newMockExecutor(), root: t.TempDir()}
	a := NewWithExecutor(Config{BackendID: "vm-a", BackendType: "vm", MaxJobs: 2,
		ReportSpoolPath: filepath.Join(notAFolder, "reports.sqlite")}, exec, logr.Discard())
	spec := jobspec.JobSpec{ID: "job-1", Name: "j", Namespace: "tenant-a", Kind: v1.WorkloadKindJob, Entrypoint: "true"}
	job, err := envelope.Encode(spec)
	if err != nil {
		t.Fatal(err)
	}
	resp := a.Submit(context.Background(), &agentpb.SubmitRequest{RequestId: "r", Job: job})
	if resp.GetError() != "" {
		// It takes no job, and does not run as if it could.
		if err := a.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "report spool") {
			t.Fatalf("Run = %v, want the spool's error", err)
		}
		return
	}
	if exec.env[EnvReportToken] == "" {
		t.Fatalf("the job started (handle %s) with no report token: its reports have nowhere to go", resp.GetHandleName())
	}
}
