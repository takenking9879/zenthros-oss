// SPDX-License-Identifier: Apache-2.0

package procagent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

const (
	painter = "painter"
	singer  = "singer"
)

// calls is the environment of job id's call to class.
func calls(id, class string) map[string]string {
	return map[string]string{jobspec.EnvJobID: id, jobspec.EnvKept: class}
}

// listens stands for the process that keeps a class: its socket is there, and
// a child of it in a session of its own, as a server the class starts.
var listens = []string{"sh", "-c", "setsid sleep 300 & touch s; sleep 300"}

// loadedBy is the socket of the class job id calls, as its runner asks for it.
func loadedBy(t *testing.T, e *Executor, id, gone string) string {
	t.Helper()
	socket, err := e.KeepClass(context.Background(), id, gone, listens, map[string]string{"PATH": os.Getenv("PATH")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close(context.Background()) })
	waitProcesses(t, filepath.Dir(socket), 3)
	return socket
}

func runJob(t *testing.T, e *Executor, id, script string, env map[string]string) {
	t.Helper()
	h, err := e.Submit(context.Background(), shellJob(id, script), env)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Cancel(context.Background(), h, "") })
}

func alive(socket string) bool { return len(processesOf(filepath.Dir(socket))) > 0 }

// loaded is the socket of the class a job that already ended called.
func loaded(t *testing.T, e *Executor, id, class string) string {
	t.Helper()
	over := filepath.Join(t.TempDir(), "over")
	runJob(t, e, id, "until [ -e "+over+" ]; do sleep 0.01; done", calls(id, class))
	socket := loadedBy(t, e, id, "")
	if err := os.WriteFile(over, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	waitTerminal(t, e, id)
	return socket
}

// The class stays loaded past the job that asked for it and through the next
// call to it: that is all it is for.
func TestAKeptClassOutlivesTheJobsThatCallIt(t *testing.T) {
	e := newTestExecutor(t, "")
	socket := loaded(t, e, "first", painter)
	if !alive(socket) {
		t.Fatal("the class ended with the job that loaded it")
	}
	runJob(t, e, "second", "sleep 300", calls("second", painter))
	if again := loadedBy(t, e, "second", ""); again != socket || !alive(socket) {
		t.Fatalf("a second call got %s, not the one loaded at %s", again, socket)
	}
}

// Order matters: the class is gone, and all it started with it, before the
// other job's process starts, or that job finds the GPU's memory taken. One of
// another Workspace that names the same class is another job: it is never given
// what this one's loaded.
func TestAnotherJobFindsTheKeptClassGone(t *testing.T) {
	for name, other := range map[string]struct {
		env       map[string]string
		namespace string
	}{
		"a function":                        {},
		"another class":                     {env: calls("other", singer)},
		"another Workspace's, of that name": {env: calls("other", painter), namespace: "another"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newTestExecutor(t, "")
			socket := loaded(t, e, "first", painter)
			seen := filepath.Join(t.TempDir(), "seen")
			// The job looks for the class's directory as it starts.
			spec := shellJob("other", "ls "+filepath.Dir(filepath.Dir(socket))+" > "+seen)
			spec.Namespace = other.namespace
			if _, err := e.Submit(context.Background(), spec, other.env); err != nil {
				t.Fatal(err)
			}
			waitTerminal(t, e, "other")
			raw, err := os.ReadFile(seen)
			if err != nil {
				t.Fatal(err)
			}
			if left := strings.TrimSpace(string(raw)); left != "" || alive(socket) || e.Keeping() != 0 {
				t.Fatalf("the job started with the class still here: %q, processes %v", left, processesOf(filepath.Dir(socket)))
			}
		})
	}
}

// Where several jobs run at once (this computer's container), one that starts
// beside a call to the class does not end the class under that call.
func TestAJobBesideACallLeavesItsClass(t *testing.T) {
	e := newTestExecutor(t, "")
	runJob(t, e, "calling", "sleep 300", calls("calling", painter))
	socket := loadedBy(t, e, "calling", "")
	runJob(t, e, "beside", "true", nil)
	waitTerminal(t, e, "beside")
	if !alive(socket) {
		t.Fatal("a job ended the class another was calling")
	}
}

// The process ends itself as the call it runs is cancelled, but not one stuck
// in a library that holds Python: it went on for good, holding the GPU, and
// each call after it waited for an answer. The agent ends it, unless another
// job calls it too: which of them it is running, it does not know.
func TestACancelledCallTakesItsClass(t *testing.T) {
	e := newTestExecutor(t, "")
	for _, id := range []string{"one", "two"} {
		runJob(t, e, id, "sleep 300", calls(id, painter))
	}
	socket := loadedBy(t, e, "one", "")
	if err := e.Cancel(context.Background(), "one", ""); err != nil || !alive(socket) {
		t.Fatalf("%v; the class under another's call is alive: %v, want it left", err, alive(socket))
	}
	if err := e.Cancel(context.Background(), "two", ""); err != nil || alive(socket) {
		t.Fatalf("%v; the class of the call cancelled is alive: %v", err, alive(socket))
	}
}

// One its caller could not use (closing, or another version of the class) has
// ended when the next one starts.
func TestAKeptClassFoundGoneIsReplaced(t *testing.T) {
	e := newTestExecutor(t, "")
	runJob(t, e, "calling", "sleep 300", calls("calling", painter))
	first := loadedBy(t, e, "calling", "")
	second := loadedBy(t, e, "calling", first)
	if second == first || alive(first) || !alive(second) {
		t.Fatalf("after %s was found gone: %s, first alive %v", first, second, alive(first))
	}
}

func TestAKeptClassThatDoesNotStartSaysWhy(t *testing.T) {
	e := newTestExecutor(t, "")
	runJob(t, e, "calling", "sleep 300", calls("calling", painter))
	_, err := e.KeepClass(context.Background(), "calling", "", []string{"sh", "-c", "echo no module named zenthros >&2; exit 1"},
		map[string]string{"PATH": os.Getenv("PATH")})
	if err == nil || !strings.Contains(err.Error(), "no module named zenthros") {
		t.Fatalf("err = %v, want the process's own words", err)
	}
	if e.Keeping() != 0 {
		t.Fatal("a class that did not start counts as kept")
	}
	runJob(t, e, "plain", "sleep 300", map[string]string{jobspec.EnvJobID: "plain"})
	if _, err := e.KeepClass(context.Background(), "plain", "", listens, nil); err == nil || e.Keeping() != 0 {
		t.Fatalf("a job that calls no class was given a process that outlives it (err %v)", err)
	}
}

// A kept class ends with its agent, and one an agent that died left ends
// before the next session takes a job, as a job's processes do.
func TestAKeptClassEndsWithItsAgent(t *testing.T) {
	e := newTestExecutor(t, "")
	closed := loaded(t, e, "first", painter)
	e.Close(context.Background())
	if alive(closed) || e.Keeping() != 0 {
		t.Fatal("the class outlived the agent that closed")
	}
	left := loaded(t, e, "second", painter)
	if _, err := New(e.cfg); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for alive(left) && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if alive(left) {
		t.Fatal("the class outlived the agent that died")
	}
}
