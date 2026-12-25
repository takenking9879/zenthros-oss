// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"time"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	ctd "github.com/takenking9879/zenthros-oss/operator/pkg/containerd"
	"github.com/takenking9879/zenthros-oss/operator/pkg/fault"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/systemd"
)

// ErrClassNotKept is a ClassKeeper's word for a job whose class it cannot
// keep: the job loads it itself.
var ErrClassNotKept = errors.New("this machine keeps no class loaded between calls")

const (
	// keptSocket is where a class's process listens, in its directory: once it
	// is there, a job connects to it.
	keptSocket = "s"
	// keptContainer is what a class's container takes from the job's that
	// calls it, in that job's directory (root's).
	keptContainer = "ctr-kept.json"
)

// keptStart bounds the start of a class's process: a container and a Python
// on a busy machine.
var keptStart = time.Minute

// KeptClasses keeps a class loaded on a machine between the jobs that call it,
// each in a unit of its own (systemd.Kept). What it knows of them it reads
// from the units: an agent that restarted finds them, and the calls in them.
type KeptClasses struct {
	// mu is held to start or end one: two calls start one process.
	mu sync.Mutex
	// serving is how the process that took each job's call ended, by the
	// job's unit (servedBy).
	serving sync.Map
}

// KeepClass gives the socket of the process that holds the class the job calls,
// started from command and env unless one runs. gone is the socket of one the
// job found closed or of another version of the class: that one ends first.
func (e SystemdExecutor) KeepClass(ctx context.Context, jobID, gone string, command []string, env map[string]string) (string, error) {
	if e.Kept == nil {
		return "", ErrClassNotKept
	}
	e.Kept.mu.Lock()
	defer e.Kept.mu.Unlock()
	call, err := e.callOf(ctx, func(unit string) bool { return systemd.JobOfUnit(unit) == jobID })
	if err != nil {
		return "", err
	}
	if call.Unit == "" || len(command) == 0 {
		return "", backend.Classified(backend.ErrInvalid, fmt.Errorf("job %s runs here no call to a class", jobID))
	}
	running, err := e.Manager.KeptClasses(ctx)
	if err != nil {
		return "", err
	}
	for _, k := range running {
		if k.Class != call.Class {
			continue
		}
		if socket := filepath.Join(k.Dir(call.Workspace), keptSocket); socket != gone {
			e.Kept.servedBy(e.Manager, call.Unit, k)
			return socket, nil
		}
		if err := e.Manager.StopKept(ctx, k); err != nil {
			return "", err
		}
	}
	start := systemd.KeptStart{Kept: systemd.NewKept(call.Class), Workspace: call.Workspace, Command: command, Env: systemd.KeptEnvFile(env)}
	if call.Container {
		if err := e.inContainer(ctx, &start, call, env); err != nil {
			return "", err
		}
	}
	if err := e.Manager.StartKept(ctx, start); err != nil {
		return "", err
	}
	e.Kept.servedBy(e.Manager, call.Unit, start.Kept)
	return e.listening(ctx, start)
}

// inContainer has the class's process run in a container of its own, as the
// job's that calls it but for what is that job's alone: it sees every job's
// directory of its Workspace, where each call runs.
func (e SystemdExecutor) inContainer(ctx context.Context, start *systemd.KeptStart, call systemd.KeptCall, env map[string]string) error {
	cfg := e.Manager.Config()
	raw, err := e.Manager.Runner().Run(ctx, fmt.Sprintf(`cat "%s/%s" 2>/dev/null || true`,
		systemd.IsolatedJobDir(call.Workspace, systemd.JobIDFromUnit(call.Unit), cfg), keptContainer))
	if err == nil && raw == "" {
		return ErrClassNotKept
	}
	var opts ctd.RunOpts
	if err == nil {
		err = json.Unmarshal([]byte(raw), &opts)
	}
	if err != nil {
		return fmt.Errorf("read the job's container: %w", err)
	}
	dir, jobs := start.Dir(call.Workspace), systemd.JobsDir(call.Workspace, cfg)
	opts.Container, opts.EnvFile, opts.Cwd = start.ID(), start.EnvFile(), dir
	opts.TmpDir, opts.RunDir, opts.WorkDir, opts.OutputDir = dir+"/tmp", dir+"/run", "", ""
	opts.InnerWrapper, opts.PythonPath, opts.Remove = "", "", true
	if opts.NetNS != "" {
		opts.NetNS, opts.ResolvConf = ctd.JobNetName(start.ID()), start.RootDir()+"/resolv.conf"
	}
	opts.ExtraMounts = append(opts.ExtraMounts, ctd.BindMount{Source: jobs, Dest: jobs}, ctd.BindMount{Source: dir, Dest: dir})
	start.Script, start.Env = ctd.RenderRunScript(opts), ctd.FormatEnvFile(env)
	return nil
}

// callsClass prepares a container job that calls a class: it sees where its
// Workspace's classes listen, and leaves what a class's container takes of its
// own. One whose working directory is its own alone is not kept.
func (e SystemdExecutor) callsClass(ctx context.Context, spec jobspec.JobSpec, env map[string]string, opts *ctd.RunOpts) error {
	if e.Kept == nil || systemd.ClassOf(spec.Workspace, env) == "" || opts.CwdSource != "" {
		return nil
	}
	kept := *opts
	kept.Env = nil // its environment is a secret: it comes with the call
	raw, err := json.Marshal(kept)
	if err != nil {
		return err
	}
	dir := systemd.KeptDir(spec.Workspace)
	opts.ExtraMounts = append(slices.Clone(opts.ExtraMounts), ctd.BindMount{Source: dir, Dest: dir, ReadOnly: true})
	_, err = e.Manager.Runner().Run(ctx, fmt.Sprintf(`mkdir -p "%s" && printf '%%s' '%s' | base64 -d > "%s"`, dir,
		base64.StdEncoding.EncodeToString(raw), filepath.Join(systemd.IsolatedJobDir(spec.Workspace, spec.ID, e.Manager.Config()), keptContainer)))
	return err
}

// listening waits for the socket of a class's process.
func (e SystemdExecutor) listening(ctx context.Context, start systemd.KeptStart) (string, error) {
	socket := filepath.Join(start.Dir(start.Workspace), keptSocket)
	ctx, cancel := context.WithTimeout(ctx, keptStart)
	defer cancel()
	for asked := time.Now(); ; {
		if _, err := e.Manager.Runner().Run(ctx, fmt.Sprintf(`test -S "%s"`, socket)); err == nil {
			return socket, nil
		}
		if time.Since(asked) > 500*time.Millisecond {
			if active, err := e.Manager.UnitActive(ctx, start.Unit); err == nil && !active {
				_, said, _ := e.Manager.KeptEnd(ctx, start.Kept)
				return "", backend.Classified(backend.ErrInvalid, errors.New("the process that keeps the class ended as it started: "+said))
			}
			asked = time.Now()
		}
		select {
		case <-ctx.Done():
			clean, cancel := fault.Cleanup(ctx)
			defer cancel()
			return "", errors.Join(fmt.Errorf("the process that keeps the class did not listen: %w", ctx.Err()), e.Manager.StopKept(clean, start.Kept))
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// EndClasses ends the classes kept here that no running job calls.
func (e SystemdExecutor) EndClasses(ctx context.Context) error { return e.makeRoom(ctx, "") }

// makeRoom ends the classes kept here but class, the one the job about to
// start calls ("" for none): the job finds the machine's memory and its GPU's
// free.
func (e SystemdExecutor) makeRoom(ctx context.Context, class string) error {
	return e.endIdle(ctx, func(kept string) bool { return kept != class })
}

// callOf is the call to a class of the running job unit that is asked for;
// zero for none.
func (e SystemdExecutor) callOf(ctx context.Context, is func(unit string) bool) (systemd.KeptCall, error) {
	if e.Kept == nil {
		return systemd.KeptCall{}, nil
	}
	calls, err := e.Manager.KeptCalls(ctx)
	for _, c := range calls {
		if is(c.Unit) {
			return c, err
		}
	}
	return systemd.KeptCall{}, err
}

// endIdle ends the kept classes that match, but for those a running job calls.
func (e SystemdExecutor) endIdle(ctx context.Context, match func(class string) bool) error {
	if e.Kept == nil {
		return nil
	}
	e.Kept.mu.Lock()
	defer e.Kept.mu.Unlock()
	running, err := e.Manager.KeptClasses(ctx)
	if err != nil || len(running) == 0 {
		return err
	}
	calls, err := e.Manager.KeptCalls(ctx)
	if err != nil {
		return err
	}
	used := map[string]bool{}
	for _, c := range calls {
		used[c.Class] = true
	}
	for _, k := range running {
		if used[k.Class] || !match(k.Class) {
			continue
		}
		if err := e.Manager.StopKept(ctx, k); err != nil {
			return err
		}
	}
	return nil
}

// servedBy notes that k took the call of unit's job.
func (c *KeptClasses) servedBy(m *systemd.Manager, unit string, k systemd.Kept) {
	c.serving.Store(unit, sync.OnceValue(func() (killed systemd.Recorded) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		// Both ended at once: k's unit may still be writing how.
		for ctx.Err() == nil {
			if result, _, ok := m.KeptEnd(ctx, k); ok {
				return systemd.Recorded{Result: result, Code: "killed", Status: "KILL"}
			}
			time.Sleep(50 * time.Millisecond)
		}
		return killed
	}))
}

// ranOut is the state of a call that was killed, with what the unit that held
// its class says: the kernel kills for memory the process that loaded it. The
// job's own unit has only the runner, which ends as that process did.
func (e SystemdExecutor) ranOut(unit string, state backend.JobState) backend.JobState {
	if e.Kept == nil || state.ExitCode != nil {
		return state
	}
	if ended, ok := e.Kept.serving.Load(unit); ok {
		if killed := ended.(func() systemd.Recorded)(); systemd.ReasonOf(killed.Result) == v1.ReasonOOMKilled {
			said := killed.State()
			state.Message, state.Reasons = said.Message, said.Reasons
		}
	}
	return state
}
