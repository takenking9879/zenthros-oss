// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/go-logr/logr"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	ctd "github.com/takenking9879/zenthros-oss/operator/pkg/containerd"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/liveness"
	"github.com/takenking9879/zenthros-oss/operator/pkg/systemd"
)

const (
	painter = "00000000000000aa"
	singer  = "00000000000000bb"
	unitDir = "/etc/systemd/system/"
)

// keptMachine is a machine whose classes' units start, listen and end.
type keptMachine struct {
	*fakeSystemd
	// did are the units started and stopped, in order.
	did []string
	// end is what the class that ended last left said (systemd.KeptEnd).
	end string
	// wrote are the files the agent wrote, by path.
	wrote map[string]string
}

var anyWrite = regexp.MustCompile(`printf '%s' '([A-Za-z0-9+/=]*)' \| base64 -d > "([^"]+)"`)

func (m *keptMachine) Run(ctx context.Context, cmd string) (string, error) {
	word := func(verb string) string {
		_, rest, _ := strings.Cut(cmd, verb+" ")
		return strings.Fields(strings.ReplaceAll(rest, "--no-reload ", ""))[0]
	}
	switch {
	case strings.Contains(cmd, "ls -1 zenthros-kept-"), strings.Contains(cmd, "list-units"):
		m.mu.Lock()
		defer m.mu.Unlock()
		var out []string
		for path, body := range m.files {
			unit := strings.TrimPrefix(path, unitDir)
			isKept := strings.HasPrefix(unit, "zenthros-kept-")
			if strings.Contains(cmd, "ls -1") && isKept {
				out = append(out, unit)
			}
			if line, _, _ := strings.Cut(body[max(0, strings.Index(body, "# zenthros-kept-call")):], "\n"); strings.Contains(cmd, "list-units") && m.active[unit] && strings.HasPrefix(line, "# zenthros-kept-call") {
				out = append(out, unit+":"+line)
			}
		}
		return strings.Join(out, "\n"), nil
	case strings.Contains(cmd, "systemctl start "):
		m.did = append(m.did, "start "+word("systemctl start"))
		m.setActive(word("systemctl start"), true)
		return "", nil
	case strings.Contains(cmd, "systemctl stop "):
		m.did = append(m.did, "stop "+word("systemctl stop"))
		m.gone(word("systemctl stop"))
		return "", nil
	case strings.Contains(cmd, "test -S "):
		return "", nil
	case strings.Contains(cmd, "/kept.end"):
		return m.end, nil
	case strings.Contains(cmd, "cat ") && strings.Contains(cmd, "ctr-kept.json"):
		for path, text := range m.wrote {
			if strings.Contains(cmd, path) {
				return text, nil
			}
		}
		return "", nil
	}
	if strings.Contains(cmd, "enable --now") {
		m.did = append(m.did, "start "+word("enable --now"))
	}
	if w := anyWrite.FindStringSubmatch(cmd); w != nil {
		body, _ := base64.StdEncoding.DecodeString(w[1])
		m.wrote[w[2]] = string(body)
	}
	return m.fakeSystemd.Run(ctx, cmd)
}

func (m *keptMachine) setActive(unit string, active bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.active[unit] = active
}

// gone is a class's process that ended: its unit took its files.
func (m *keptMachine) gone(unit string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.active, unit)
	delete(m.files, unitDir+unit)
}

func newKeptMachine(t *testing.T) (*keptMachine, SystemdExecutor) {
	t.Helper()
	m := &keptMachine{wrote: map[string]string{},
		fakeSystemd: &fakeSystemd{files: map[string]string{}, active: map[string]bool{}, failed: map[string]string{}}}
	return m, restarted(m)
}

// restarted is the machine's agent, started again: it knows what is there.
func restarted(m *keptMachine) SystemdExecutor {
	return SystemdExecutor{Manager: systemd.NewManager(systemd.Config{Scope: systemd.ScopeSystem}, m, logr.Discard()), Kept: &KeptClasses{}}
}

// call submits job id's call to class, "" for a job that calls none.
func call(t *testing.T, e SystemdExecutor, id, workspace, class string) (handle string) {
	t.Helper()
	env := map[string]string{"TOKEN": "s3cret"}
	if class != "" {
		env[jobspec.EnvKept] = class
	}
	handle, err := e.Submit(context.Background(), jobspec.JobSpec{ID: id, Name: id, Workspace: workspace, Kind: v1.WorkloadKindJob, Command: []string{"python"}}, env)
	if err != nil {
		t.Fatal(err)
	}
	return handle
}

func loadedAt(t *testing.T, e SystemdExecutor, id, gone string) string {
	t.Helper()
	socket, err := e.KeepClass(context.Background(), id, gone, []string{"/usr/bin/python3", "-m", "zenthros.remote", "keep"}, map[string]string{"TOKEN": "s3cret"})
	if err != nil {
		t.Fatal(err)
	}
	return socket
}

func unitOf(socket string) string {
	parts := strings.Split(socket, "/")
	return parts[len(parts)-2] + ".service"
}

// The class stays loaded past the job that asked for it, through the next call
// to it and through a restart of the agent: that is all it is for.
func TestAKeptClassOfAMachineOutlivesItsCalls(t *testing.T) {
	m, e := newKeptMachine(t)
	first := call(t, e, "one", "default", painter)
	socket := loadedAt(t, e, "one", "")
	m.fakeSystemd.end(first)
	e = restarted(e.Manager.Runner().(*keptMachine))
	call(t, e, "two", "default", painter)
	if again := loadedAt(t, e, "two", ""); again != socket {
		t.Fatalf("the next call got %s, not the one loaded at %s", again, socket)
	}
	if other := loadedAt(t, e, "two", socket); other == socket {
		t.Fatal("a call that found it gone was given the same one")
	}
}

// Order matters: the class is gone before the other job starts, or that job
// finds the GPU's memory taken. One of another Workspace that names the same
// class is another job: it is never given what this one's loaded.
func TestAnotherJobFindsAMachinesKeptClassGone(t *testing.T) {
	for name, other := range map[string][2]string{
		"a job that calls none":    {"default", ""},
		"a call to another class":  {"default", singer},
		"another Workspace's call": {"other", painter},
	} {
		t.Run(name, func(t *testing.T) {
			m, e := newKeptMachine(t)
			first := call(t, e, "one", "default", painter)
			kept := unitOf(loadedAt(t, e, "one", ""))
			m.fakeSystemd.end(first)
			next := call(t, e, "two", other[0], other[1])
			stopped, started := slices.Index(m.did, "stop "+kept), slices.Index(m.did, "start "+next)
			if stopped < 0 || stopped > started {
				t.Fatalf("the class had not ended when the other job started: %v", m.did)
			}
		})
	}
}

// A machine that runs several jobs keeps the class of a call under way, also
// for an agent that restarted meanwhile: its process runs that call.
func TestAMachinesKeptClassStaysWhileItIsCalled(t *testing.T) {
	m, e := newKeptMachine(t)
	first := call(t, e, "one", "default", painter)
	kept := unitOf(loadedAt(t, e, "one", ""))
	call(t, restarted(m), "two", "default", "")
	if slices.Contains(m.did, "stop "+kept) {
		t.Fatalf("a job of another ended the class of a call under way: %v", m.did)
	}
	m.fakeSystemd.end(first)
	call(t, e, "three", "default", "")
	if !slices.Contains(m.did, "stop "+kept) {
		t.Fatalf("the class stayed once its call ended: %v", m.did)
	}
}

// One stuck in a library that holds Python does not end itself as its call is
// cancelled: the machine stayed taken for good, and each call after it waited
// for an answer. The agent ends it, unless another job calls it too: which of
// them it is running, it does not know.
func TestACancelledCallTakesItsMachinesClass(t *testing.T) {
	m, e := newKeptMachine(t)
	one, two := call(t, e, "one", "default", painter), call(t, e, "two", "default", painter)
	kept := unitOf(loadedAt(t, e, "one", ""))
	if err := e.Cancel(context.Background(), one, ""); err != nil || slices.Contains(m.did, "stop "+kept) {
		t.Fatalf("%v; a cancel beside another call ended its class: %v", err, m.did)
	}
	if err := e.Cancel(context.Background(), two, ""); err != nil || !slices.Contains(m.did, "stop "+kept) {
		t.Fatalf("%v; the class of the call cancelled stayed: %v", err, m.did)
	}
}

// The hub detached the machine: a class loaded there holds its memory, its
// GPU's and its secrets, in a unit that outlives the agent. It ends with the
// jobs, after them: the call under way has it.
func TestADetachedMachineKeepsNoClassLoaded(t *testing.T) {
	m, e := newKeptMachine(t)
	a := NewWithExecutor(Config{BackendID: "vm-test", BackendType: "vm"}, e, logr.Discard())
	a.tracker.Add("one", call(t, e, "one", "default", painter))
	kept := unitOf(loadedAt(t, e, "one", ""))
	if end := a.detached(context.Background(), liveness.DetachedError("its access was removed")); !errors.Is(end, ErrDetached) {
		t.Fatalf("got %v, want ErrDetached", end)
	}
	if !slices.Contains(m.did, "stop "+kept) {
		t.Fatalf("the class stayed loaded on the detached machine: %v", m.did)
	}
}

// The kernel kills for memory the process that holds the class, not the call's
// own: the call says so, with that unit's evidence, and only with it.
func TestACallWhoseClassRanOutOfMemorySaysSo(t *testing.T) {
	for result, want := range map[string]string{"oom-kill": v1.ReasonOOMKilled, "signal": ""} {
		m, e := newKeptMachine(t)
		job := call(t, e, "one", "default", painter)
		kept := unitOf(loadedAt(t, e, "one", ""))
		m.gone(kept)
		m.end = kept + " " + result + "\n"
		m.fail(job, "signal")
		for range 2 { // asked again, it says the same
			state, err := e.Status(context.Background(), job)
			if err != nil {
				t.Fatal(err)
			}
			said := len(state.Reasons) > 0 && state.Reasons[0].Code == v1.ReasonOOMKilled
			if state.Phase != v1.PhaseFailed || said != (want != "") {
				t.Errorf("a class whose unit ended by %s: %+v", result, state)
			}
		}
	}
}

// The class's container is the job's, but for what is that job's alone: its
// name, its /tmp and its folders, of which it sees every job's. What the agent
// writes for it holds no secret of the job's, whose environment comes with the
// call; and the job sees where its Workspace's classes listen, read-only.
func TestTheContainerOfAMachinesKeptClass(t *testing.T) {
	m, e := newKeptMachine(t)
	ctx := context.Background()
	spec := jobspec.JobSpec{ID: "one", Name: "one", Workspace: "default", Kind: v1.WorkloadKindJob, Command: []string{"python"},
		Runtime: v1.RuntimeContainerd, Image: "img:1", IsolatedNetwork: true, Source: v1.Source{Inline: "x"}}
	opts := ctd.RunOptsFromSpec(spec, e.Manager.Config(), nil, "/run/secrets.sh")
	opts.Env = map[string]string{"TOKEN": "s3cret"}
	if err := e.callsClass(ctx, spec, map[string]string{jobspec.EnvKept: painter}, &opts); err != nil {
		t.Fatal(err)
	}
	jobs := "/var/lib/zenthros/workspaces/default/jobs"
	if script := ctd.RenderRunScript(opts); !strings.Contains(script, "src=/var/lib/zenthros/kept/default,dst=/var/lib/zenthros/kept/default,options=rbind:ro") {
		t.Error("the call does not see where the class listens")
	}
	raw := m.wrote[jobs+"/one/ctr-kept.json"]
	var left ctd.RunOpts
	if err := json.Unmarshal([]byte(raw), &left); err != nil || left.Image != opts.Image || strings.Contains(raw, "s3cret") {
		t.Fatalf("left for the class's container: %v %s", err, raw)
	}
	start := systemd.KeptStart{Kept: systemd.NewKept("aa"), Workspace: "default"}
	env := map[string]string{"TOKEN": "s3cret"}
	if err := e.inContainer(ctx, &start, systemd.KeptCall{Unit: systemd.UnitName("one"), Workspace: "default", Container: true}, env); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"name='" + start.ID() + "'\n", "src=" + jobs + ",dst=" + jobs + ",options=rbind:rw", "src=" + start.Dir("default") + "/tmp,dst=/tmp",
		"zj_ns=" + ctd.JobNetName(start.ID()) + "\n", "--rm"} {
		if !strings.Contains(start.Script, want) {
			t.Errorf("the class's container has no %q", want)
		}
	}
	for _, not := range []string{jobs + "/one", "s3cret", "/run/secrets.sh", ctd.JobNetName("one")} {
		if strings.Contains(start.Script, not) {
			t.Errorf("the class's container has the job's own %q", not)
		}
	}
	if start.Env != "TOKEN=s3cret\n" {
		t.Errorf("its environment = %q", start.Env)
	}
	// One whose working directory is its own alone has nothing left for it.
	err := e.inContainer(ctx, &start, systemd.KeptCall{Unit: systemd.UnitName("two"), Workspace: "default", Container: true}, env)
	if !errors.Is(err, ErrClassNotKept) {
		t.Errorf("a job that left none: %v", err)
	}
}
