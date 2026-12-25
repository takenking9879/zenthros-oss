// SPDX-License-Identifier: Apache-2.0

// Package executortest is what every agent executor promises, as one test
// each executor runs: systemd units on a VM, processes in a container,
// native resources in a cluster. A promise kept by two of them and not the
// third was a fix made in one place (R2).
package executortest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// Executor is the part of agent.Executor the contract exercises (the agent
// package's own tests use this one, so it cannot import that one).
type Executor interface {
	Submit(ctx context.Context, spec jobspec.JobSpec, env map[string]string) (string, error)
	Cancel(ctx context.Context, handle, jobID string) error
	Status(ctx context.Context, handle string) (backend.JobState, error)
	EndedJobs(ctx context.Context, backendID string) ([]backend.InstalledJob, error)
}

// Harness gives the contract a fresh executor and a job it runs that does
// not end on its own, a way to end that job as if it had, and a handle of this
// executor's kind that names nothing.
type Harness struct {
	New     func(t *testing.T) Executor
	Spec    jobspec.JobSpec
	End     func(t *testing.T, e Executor, handle string)
	Missing string
	// KilledForMemory ends the job as the kernel ends one out of memory,
	// with the evidence this executor's runtime leaves; Killed ends it by
	// SIGKILL with none. Confirms: that evidence is the job's own (its
	// unit, its pod's container), and the job is OOM_KILLED; without it
	// (a cgroup the job shares) the job is PROCESS_FAILED and says it
	// probably ran out of memory.
	KilledForMemory, Killed func(t *testing.T, e Executor, handle string)
	Confirms                bool
}

// Contract runs every promise against h.
func Contract(t *testing.T, h Harness) {
	ctx := context.Background()
	job := h.Spec.ID
	// A job that ended keeps what it left, secrets included, until its Cancel:
	// a detached machine, which no Cancel reaches, asks for these and cancels
	// them itself. A running one is the tracker's, and one cancelled is gone.
	t.Run("a job that ended is listed until its Cancel", func(t *testing.T) {
		const self = "backend-self"
		e := h.New(t)
		spec := h.Spec
		spec.TargetBackend = self
		handle, err := e.Submit(ctx, spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		listed := func() []backend.InstalledJob {
			t.Helper()
			jobs, err := e.EndedJobs(ctx, self)
			if err != nil {
				t.Fatal(err)
			}
			return jobs
		}
		if jobs := listed(); len(jobs) != 0 {
			t.Fatalf("a job that runs is listed as ended: %v", jobs)
		}
		h.End(t, e, handle)
		if jobs, want := listed(), []backend.InstalledJob{{JobID: spec.ID, Handle: handle}}; !slices.Equal(jobs, want) {
			t.Fatalf("ended = %v, want %v", jobs, want)
		}
		if err := e.Cancel(ctx, handle, job); err != nil {
			t.Fatal(err)
		}
		if jobs := listed(); len(jobs) != 0 {
			t.Fatalf("a job cancelled is still listed: %v", jobs)
		}
	})
	t.Run("a resubmit is the same job", func(t *testing.T) {
		e := h.New(t)
		first, err := e.Submit(ctx, h.Spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		again, err := e.Submit(ctx, h.Spec, nil)
		if err != nil || again != first {
			t.Fatalf("resubmit = %q, %v; want %q", again, err, first)
		}
	})
	// Whether the workload there is the one a resubmit wants is
	// fingerprint.Of's, for every executor: what the controller derives per
	// run (a new report token, a checkpoint cursor) is the same job, adopted;
	// a user variable changed is another, refused, never run with the old one.
	t.Run("a resubmit adopts by its fingerprint", func(t *testing.T) {
		e := h.New(t)
		env := map[string]string{"LEARNING_RATE": "0.1", jobspec.EnvReportToken: "token-1"}
		first, err := e.Submit(ctx, h.Spec, env)
		if err != nil {
			t.Fatal(err)
		}
		again, err := e.Submit(ctx, h.Spec, jobspec.WithEnv(env, jobspec.EnvReportToken, "token-2"))
		if err != nil || again != first {
			t.Fatalf("a resubmit with a new report token = %q, %v; want %q adopted", again, err, first)
		}
		if _, err := e.Submit(ctx, h.Spec, jobspec.WithEnv(env, "LEARNING_RATE", "0.01")); !errors.Is(err, backend.ErrSpecMismatch) {
			t.Fatalf("a resubmit whose user env changed = %v, want ErrSpecMismatch", err)
		}
	})
	t.Run("a submitted job has not ended", func(t *testing.T) {
		e := h.New(t)
		handle, err := e.Submit(ctx, h.Spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		state, err := e.Status(ctx, handle)
		if err != nil || state.Phase.Terminal() {
			t.Fatalf("Status of a job just submitted = %s, %v", state.Phase, err)
		}
	})
	t.Run("a cancel is idempotent", func(t *testing.T) {
		e := h.New(t)
		handle, err := e.Submit(ctx, h.Spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 2 {
			if err := e.Cancel(ctx, handle, job); err != nil {
				t.Fatalf("cancel %d: %v", i+1, err)
			}
		}
		if err := e.Cancel(ctx, h.Missing, job); err != nil {
			t.Fatalf("a cancel of what is not there: %v", err)
		}
	})
	t.Run("a cancelled job does not run", func(t *testing.T) {
		e := h.New(t)
		handle, err := e.Submit(ctx, h.Spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Cancel(ctx, handle, job); err != nil {
			t.Fatal(err)
		}
		state, err := e.Status(ctx, handle)
		if err == nil && (state.Phase == v1.PhaseRunning || state.Phase == v1.PhasePending || state.Phase == v1.PhaseSubmitted) {
			t.Fatalf("Status after cancel = %s", state.Phase)
		}
	})
	// The user is told it was memory only on evidence of it, and how sure it
	// is: a SIGKILL from elsewhere is no memory (observaciones P25, 4d).
	t.Run("a job killed for memory says so only on evidence", func(t *testing.T) {
		for _, c := range []struct {
			name   string
			end    func(t *testing.T, e Executor, handle string)
			memory bool
		}{{"for memory", h.KilledForMemory, true}, {"by a signal", h.Killed, false}} {
			t.Run(c.name, func(t *testing.T) {
				e := h.New(t)
				handle, err := e.Submit(ctx, h.Spec, nil)
				if err != nil {
					t.Fatal(err)
				}
				c.end(t, e, handle)
				state, err := e.Status(ctx, handle)
				if err != nil || state.Phase != v1.PhaseFailed {
					t.Fatalf("Status = %s, %v; want Failed", state.Phase, err)
				}
				var codes []string
				for _, reason := range state.Reasons {
					codes = append(codes, reason.Code)
				}
				switch {
				case c.memory && h.Confirms:
					if !slices.Equal(codes, []string{v1.ReasonOOMKilled}) || !strings.Contains(state.Message, v1.OutOfMemoryAdvice) {
						t.Fatalf("reasons %v, message %q; want OOM_KILLED with what to do", codes, state.Message)
					}
				case c.memory:
					if !slices.Equal(codes, []string{v1.ReasonProcessFailed}) || !strings.Contains(state.Message, "probably ran out of memory") ||
						!strings.Contains(state.Message, v1.OutOfMemoryAdvice) {
						t.Fatalf("reasons %v, message %q; want PROCESS_FAILED that says it probably ran out of memory", codes, state.Message)
					}
				case slices.Contains(codes, v1.ReasonOOMKilled) || strings.Contains(strings.ToLower(state.Message), "memory"):
					t.Fatalf("a SIGKILL with no evidence of memory: reasons %v, message %q", codes, state.Message)
				}
			})
		}
	})
	t.Run("what names nothing is not found", func(t *testing.T) {
		_, err := h.New(t).Status(ctx, h.Missing)
		if !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("Status of a handle that names nothing = %v, want ErrNotFound", err)
		}
	})
}
