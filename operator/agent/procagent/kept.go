// SPDX-License-Identifier: Apache-2.0

package procagent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// A job that calls a class (the SDK's @zenthros.cloud on one) names it in its
// environment (jobspec.EnvKept), and its runner asks for a process that
// outlives the job, where the class stays loaded for the next one. Nothing a
// job starts outlives it (killLeft), so the agent starts that process and ends
// it: when the class changed, when a job of anything else needs the room, and
// with the agent. It ends itself when no call comes. What it starts carries
// its directory as a job's does (envJobDir), and ends with it.

const (
	keptDirName = "kept"
	// keptSocket is where the process listens, in its directory: once it is
	// there, a job connects to it.
	keptSocket = "s"
	// keptStart bounds a kept process's start: a Python on a busy machine.
	keptStart = time.Minute
)

// classOf is the class a job calls, "" for none: its Workspace's, so a job of
// another that names the same one is not given what this one's loaded.
func classOf(spec jobspec.JobSpec, env map[string]string) string {
	if env[jobspec.EnvKept] == "" {
		return ""
	}
	return spec.Namespace + "/" + env[jobspec.EnvKept]
}

// kept is the process that holds one class.
type kept struct {
	dir  string
	done chan struct{} // closed once it and all it started ended
	// said is the end of its own output, set before done closes: why one
	// that never listened did not.
	said string
}

func (k *kept) ended() bool {
	select {
	case <-k.done:
		return true
	default:
		return false
	}
}

// KeepClass gives the socket of the process that holds the class the job calls,
// started from command and env unless one runs. gone is the socket of one the
// job found closed or of another version of the class: that one ends first.
func (e *Executor) KeepClass(ctx context.Context, jobID, gone string, command []string, env map[string]string) (string, error) {
	e.keeping.Lock()
	defer e.keeping.Unlock()
	e.mu.Lock()
	class := ""
	for _, slot := range e.starting {
		if slot.jobID == jobID {
			class = slot.class
		}
	}
	for _, j := range e.jobs {
		if j.jobID == jobID && !finished(j) {
			class = j.class
		}
	}
	k := e.kept[class]
	e.mu.Unlock()
	if class == "" || len(command) == 0 {
		return "", backend.Classified(backend.ErrInvalid, fmt.Errorf("job %s runs here no call to a class", jobID))
	}
	if k != nil && !k.ended() {
		if socket := filepath.Join(k.dir, keptSocket); socket != gone {
			return socket, nil
		}
		if err := e.endKept(ctx, k); err != nil {
			return "", err
		}
	}
	return e.startKept(ctx, class, command, env)
}

func (e *Executor) startKept(ctx context.Context, class string, command []string, env map[string]string) (string, error) {
	e.keptSeq++
	k := &kept{dir: filepath.Join(e.cfg.StateDir, keptDirName, strconv.Itoa(e.keptSeq)), done: make(chan struct{})}
	if err := os.MkdirAll(k.dir, 0o700); err != nil {
		return "", fmt.Errorf("create the kept class's directory: %w", err)
	}
	// A call's output goes to its own job's log; here goes what the process
	// says outside any call.
	out, err := os.OpenFile(filepath.Join(k.dir, logFile), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return "", fmt.Errorf("open the kept class's log: %w", err)
	}
	defer out.Close()
	cmd := exec.Command(command[0], command[1:]...)
	cmd.Dir = k.dir
	for name, value := range env {
		if name != envJobDir {
			cmd.Env = append(cmd.Env, name+"="+value)
		}
	}
	cmd.Env = append(cmd.Env, envJobDir+"="+k.dir)
	cmd.Stdout, cmd.Stderr = out, out
	// Its own session, so it can end all it started by its group; and it
	// ends with the agent, as a job does (start).
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Pdeathsig: syscall.SIGKILL}
	runtime.LockOSThread()
	err = cmd.Start()
	runtime.UnlockOSThread()
	if err != nil {
		_ = os.RemoveAll(k.dir)
		return "", startFailed(command[0], err)
	}
	e.mu.Lock()
	e.kept[class] = k
	e.mu.Unlock()
	go e.waitKept(class, k, cmd)
	return e.listening(ctx, k)
}

// waitKept takes a kept process that ended out of the way: what it started,
// its directory and its place.
func (e *Executor) waitKept(class string, k *kept, cmd *exec.Cmd) {
	_ = cmd.Wait()
	killLeft(func(dir string) bool { return dir == k.dir }, e.cfg.Logger)
	raw, _ := os.ReadFile(filepath.Join(k.dir, logFile))
	k.said = strings.TrimSpace(string(raw[max(0, len(raw)-2000):]))
	_ = os.RemoveAll(k.dir)
	e.mu.Lock()
	if e.kept[class] == k {
		delete(e.kept, class)
	}
	e.mu.Unlock()
	close(k.done)
}

// listening waits for k's socket.
func (e *Executor) listening(ctx context.Context, k *kept) (string, error) {
	socket := filepath.Join(k.dir, keptSocket)
	ctx, cancel := context.WithTimeout(ctx, keptStart)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(socket); err == nil {
			return socket, nil
		}
		select {
		case <-k.done:
			return "", backend.Classified(backend.ErrInvalid, errors.New("the process that keeps the class ended as it started: "+k.said))
		case <-ctx.Done():
			return "", fmt.Errorf("the process that keeps the class did not listen: %w", ctx.Err())
		case <-tick.C:
		}
	}
}

// endKept kills k and all it started, and waits: what it held (the GPU's
// memory) is free once it returns.
func (e *Executor) endKept(ctx context.Context, k *kept) error {
	killLeft(func(dir string) bool { return dir == k.dir }, e.cfg.Logger)
	select {
	case <-k.done:
		return nil
	case <-ctx.Done():
		return backend.Classified(backend.ErrBackendBusy, fmt.Errorf("the process that keeps a class did not end: %w", ctx.Err()))
	}
}

// makeRoom ends the classes kept here but class, the one the job about to
// start calls ("" for none): the job finds the machine's memory and its GPU's
// free.
func (e *Executor) makeRoom(ctx context.Context, class string) error {
	return e.endIdle(ctx, func(kept string) bool { return kept != class })
}

// endIdle ends the kept classes that match, but for those a running job calls.
func (e *Executor) endIdle(ctx context.Context, match func(class string) bool) error {
	e.keeping.Lock()
	defer e.keeping.Unlock()
	e.mu.Lock()
	used := map[string]bool{}
	for _, slot := range e.starting {
		used[slot.class] = true
	}
	for _, j := range e.jobs {
		if !finished(j) {
			used[j.class] = true
		}
	}
	var idle []*kept
	for id, k := range e.kept {
		if match(id) && !used[id] {
			idle = append(idle, k)
		}
	}
	e.mu.Unlock()
	for _, k := range idle {
		if err := e.endKept(ctx, k); err != nil {
			return err
		}
	}
	return nil
}

// Keeping is how many classes are loaded for a next call.
func (e *Executor) Keeping() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.kept)
}
