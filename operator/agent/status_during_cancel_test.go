// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"sync"
	"testing"

	"github.com/go-logr/logr"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// killedThenHeld is an executor whose Cancel stops the workload (SIGTERM,
// as stopping a unit does), says so, and holds the teardown until released.
type killedThenHeld struct {
	mu      sync.Mutex
	state   backend.JobState
	killed  chan struct{}
	release chan struct{}
}

func (e *killedThenHeld) Submit(context.Context, jobspec.JobSpec, map[string]string) (string, error) {
	return "h-1", nil
}

func (e *killedThenHeld) Cancel(context.Context, string, string) error {
	e.mu.Lock()
	e.state = backend.JobState{Phase: v1.PhaseFailed, Message: "process killed by signal TERM (result=signal)",
		Reasons: []v1.Reason{{Code: v1.ReasonProcessFailed, Detail: "process killed by signal TERM"}}}
	e.mu.Unlock()
	close(e.killed)
	<-e.release
	return nil
}

func (e *killedThenHeld) Status(context.Context, string) (backend.JobState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state, nil
}

func (e *killedThenHeld) Logs(context.Context, string, backend.LogRequest) (<-chan backend.LogChunk, error) {
	return nil, nil
}

// The end of a workload a Cancel stopped is the Cancel's teardown, not how
// the job ended: the controller cancelled it and records the end itself
// (Agent.Cancel, "The watcher must not push it"; the watcher checks
// tracker.Watching after its read). A Status asked during that Cancel reads
// the same teardown and answers it as the job's end: Failed, killed by
// SIGTERM, which the controller would take for the job's own failure.
func TestAStatusDuringACancelDoesNotAnswerTheTeardownAsTheEnd(t *testing.T) {
	exec := &killedThenHeld{state: backend.JobState{Phase: v1.PhaseRunning}, killed: make(chan struct{}), release: make(chan struct{})}
	a := NewWithExecutor(Config{BackendID: "vm-1", BackendType: "vm"}, exec, logr.Discard())
	a.tracker.Add("uid-1", "h-1")
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.Cancel(context.Background(), &agentpb.CancelRequest{RequestId: "c1", Id: "uid-1", HandleName: "h-1"})
	}()
	<-exec.killed
	resp := a.Status(context.Background(), &agentpb.StatusRequest{RequestId: "s1", Id: "uid-1", HandleName: "h-1"})
	close(exec.release)
	<-done
	if phase := v1.Phase(resp.GetStatus().GetPhase()); phase.Terminal() && phase != v1.PhaseCancelled {
		t.Fatalf("a Status during the job's Cancel answered %s %q: the teardown, as the job's end", phase, resp.GetStatus().GetMessage())
	}
}
