// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/agent/procagent"
	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/runtimegate"
)

// A local task's Status is decided by its refusal's class: a task the agent
// does not hold (NOT_FOUND) is lost, and any other refusal (the executor
// busy, its runtime away) is asked again, never read as a lost container.
func TestALocalStatusRefusalIsDecidedByItsClass(t *testing.T) {
	job := LocalJob{Tasks: []LocalTask{{Rank: -1, ID: "task-1", Handle: "h"}}}

	gone := startLocal(t, statusRefusingExecutor{err: backend.Classified(backend.ErrNotFound, errors.New("job task-1 is not running here"))}, backend.TypeContainer)
	out, stderr, code := gone("status", job)
	if code != 0 {
		t.Fatalf("status of a task the agent does not hold: %s", stderr)
	}
	var status LocalStatus
	if err := json.Unmarshal([]byte(out), &status); err != nil {
		t.Fatal(err)
	}
	if status.Phase != v1.PhaseFailed || status.Reason != v1.ReasonWorkerLost {
		t.Fatalf("a task the agent does not hold reads %s %s, want Failed %s", status.Phase, status.Reason, v1.ReasonWorkerLost)
	}

	away := startLocal(t, statusRefusingExecutor{err: backend.Classified(backend.ErrBackendUnavailable, errors.New("the runtime does not answer"))}, backend.TypeContainer)
	if out, _, code := away("status", job); code == 0 {
		t.Fatalf("a passing refusal of Status was answered as a status: %s", out)
	}
}

// The agent's timer writes a task's end only while the task runs: a job that
// ended before its limit keeps its own end.
func TestALocalJobThatEndedBeforeItsLimitKeepsItsEnd(t *testing.T) {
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
	time.Sleep(1500 * time.Millisecond) // past the limit, its timer fired
	out, stderr, code = run("status", local)
	if code != 0 {
		t.Fatalf("status: %s", stderr)
	}
	var status LocalStatus
	if err := json.Unmarshal([]byte(out), &status); err != nil {
		t.Fatal(err)
	}
	if status.Phase != v1.PhaseSucceeded {
		t.Fatalf("a job that ended before its limit reads %s %q %q, want Succeeded", status.Phase, status.Reason, status.Message)
	}
}
