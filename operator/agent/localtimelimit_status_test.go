// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/agent/procagent"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/runtimegate"
)

// A local job's time limit is kept by the agent's own timer (stopAfter).
// The container executor's Cancel removes the job's result, so its Status
// answers not found: the timer writes how the job ended (v1 WallEnd) before
// it stops it, and the status reads that end, the controller's own, never
// a lost container ("run it again").
func TestALocalJobStoppedAtItsTimeLimitEndsAsTheControllerEndsIt(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(runtimegate.EnvReadyFile, filepath.Join(dir, "ready"))
	t.Setenv(runtimegate.EnvPendingFile, filepath.Join(dir, "pending"))
	executor, err := procagent.New(procagent.Config{
		StateDir:  filepath.Join(dir, "state"),
		KillGrace: time.Second,
		BaseEnv:   []string{"PATH=" + os.Getenv("PATH")},
		Logger:    logr.Discard(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { executor.Close(context.Background()) })
	run := startLocal(t, executor, backend.TypeContainer)

	job := localJob("")
	job.Spec.Workload.Template.Command = []string{"sleep", "30"}
	seconds := int64(1)
	job.Spec.ActiveDeadlineSeconds = &seconds
	out, stderr, code := run("submit", job)
	if code != 0 {
		t.Fatalf("submit: %s", stderr)
	}
	var local LocalJob
	if err := json.Unmarshal([]byte(out), &local); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(20 * time.Second)
	var status LocalStatus
	for {
		out, stderr, code = run("status", local)
		if code != 0 {
			t.Fatalf("status: %s", stderr)
		}
		status = LocalStatus{}
		if err := json.Unmarshal([]byte(out), &status); err != nil {
			t.Fatal(err)
		}
		if status.Phase.Terminal() || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	phase, reason, detail := job.WallEnd()
	if status.Phase != phase || status.Reason != reason || status.Message != detail {
		t.Fatalf("a job the agent stopped at its time limit reads %s %q %q, want %s %q %q",
			status.Phase, status.Reason, status.Message, phase, reason, detail)
	}
}
