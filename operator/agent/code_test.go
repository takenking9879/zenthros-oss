// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/internal/grpc/envelope"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/systemd"
)

// codeHub is the controller as the agent's stream reaches it: it counts the
// asks and answers each with the bundle it holds, after gate.
type codeHub struct {
	keeper  *codeKeeper
	bundles map[string][]byte
	asks    atomic.Int32
	gate    chan struct{}
}

func (h *codeHub) Send(msg *agentpb.RegisterRequest) error {
	req := msg.GetCode()
	if req == nil {
		return nil
	}
	h.asks.Add(1)
	go func() {
		if h.gate != nil {
			<-h.gate
		}
		ack := &agentpb.CodeAck{RequestId: req.GetRequestId(), Ref: req.GetRef()}
		if data, ok := h.bundles[req.GetRef()]; ok {
			ack.Data = data
		} else {
			ack.ErrorCode, ack.Error = v1.SpawnLeaseNotLive, "names no such bundle"
		}
		h.keeper.HandleAck(ack)
	}()
	return nil
}

func (h *codeHub) Recv() (*agentpb.RegisterResponse, error) { select {} }

func bundleName(data []byte) string {
	sum := sha256.Sum256(data)
	return v1.SourceBundlePrefix + hex.EncodeToString(sum[:])
}

func newCodeHub(t *testing.T, root string, running func(string) bool) (*codeHub, []byte) {
	t.Helper()
	core := testutil.TarGz(t, testutil.File{Name: "zenthros/__init__.py", Body: "CORE = 1\n"},
		testutil.File{Name: "zenthros/remote/__main__.py", Body: "print('runner')\n"})
	keeper := newCodeKeeper(root, running, logr.Discard())
	hub := &codeHub{keeper: keeper, bundles: map[string][]byte{bundleName(core): core}}
	keeper.setSender(newStreamSender(hub))
	return hub, core
}

// project is a bundle of a call's project the hub holds, as text edits it.
func (h *codeHub) project(t *testing.T, text string) []byte {
	t.Helper()
	data := testutil.TarGz(t, testutil.File{Name: ".zenthros/job/code.tar.gz", Body: text})
	h.bundles[bundleName(data)] = data
	return data
}

func coreSpec(id string, bundles ...[]byte) jobspec.JobSpec {
	var refs []string
	for _, data := range bundles {
		refs = append(refs, bundleName(data))
	}
	return jobspec.JobSpec{ID: id, Source: v1.Source{PythonPathRefs: refs}}
}

// A project edited between two calls brings the project alone: the core
// beside it is the one the machine keeps, and neither is swept while a job
// that named both runs.
func TestAnEditedProjectDoesNotBringTheCoreAgain(t *testing.T) {
	root, now := t.TempDir(), time.Now()
	hub, core := newCodeHub(t, root, func(id string) bool { return id == "job-1" })
	hub.keeper.now = func() time.Time { return now }
	dirOf := func(data []byte) string { return filepath.Join(root, bundleName(data)[len(v1.SourceBundlePrefix):]) }
	one, two := hub.project(t, "one"), hub.project(t, "two")
	for i, project := range [][]byte{one, two, two} {
		got, err := hub.keeper.Prepare(context.Background(), coreSpec(fmt.Sprintf("job-%d", i+1), core, project))
		if err != nil || !slices.Equal(got.PythonPathDirs, []string{dirOf(core), dirOf(project)}) {
			t.Fatalf("job %d: dirs %q %v", i+1, got.PythonPathDirs, err)
		}
	}
	if hub.asks.Load() != 3 {
		t.Fatalf("asked the hub for %d bundles, want the core and each project once", hub.asks.Load())
	}
	now = now.Add(codeKeptFor + time.Hour)
	if _, err := hub.keeper.Prepare(context.Background(), coreSpec("job-4", hub.project(t, "three"))); err != nil {
		t.Fatal(err)
	}
	for data, kept := range map[string]bool{dirOf(core): true, dirOf(one): true, dirOf(two): false} {
		if _, err := os.Stat(data); (err == nil) != kept {
			t.Errorf("%s: kept = %v, want %v", data, err == nil, kept)
		}
	}
}

// The machine keeps the SDK's core once: the first job of a core asks the
// hub for it and unpacks it in a directory of its digest, every job after
// gets that directory, and none unpacks it in its own folder again.
func TestTheSecondJobOfACoreNeitherAsksNorUnpacks(t *testing.T) {
	root := filepath.Join(t.TempDir(), "code")
	hub, core := newCodeHub(t, root, func(string) bool { return true })
	first, err := hub.keeper.Prepare(context.Background(), coreSpec("job-1", core))
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(root, bundleName(core)[len(v1.SourceBundlePrefix):])
	if !slices.Equal(first.PythonPathDirs, []string{want}) || !slices.Equal(first.Source.PythonPathRefs, []string{bundleName(core)}) {
		t.Fatalf("first job: dirs %q refs %q, want %q", first.PythonPathDirs, first.Source.PythonPathRefs, want)
	}
	if body, _ := os.ReadFile(filepath.Join(want, "zenthros", "__init__.py")); string(body) != "CORE = 1\n" {
		t.Fatalf("unpacked core = %q", body)
	}
	if info, err := os.Stat(want); err != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("core dir %v %v: the jobs' users read it", info, err)
	}
	// By its digest alone: a bundle may hold another Workspace's project.
	if info, err := os.Stat(root); err != nil || info.Mode().Perm()&0o044 != 0 {
		t.Fatalf("the bundles' folder %v %v: a job lists what others brought", info, err)
	}
	stamp := time.Now().Add(-time.Hour)
	if err := os.WriteFile(filepath.Join(want, "zenthros", "marker"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(want, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	second, err := hub.keeper.Prepare(context.Background(), coreSpec("job-2", core))
	if err != nil || !slices.Equal(second.PythonPathDirs, []string{want}) {
		t.Fatalf("second job: %q %v", second.PythonPathDirs, err)
	}
	if hub.asks.Load() != 1 {
		t.Fatalf("asked the hub %d times, want once", hub.asks.Load())
	}
	if _, err := os.Stat(filepath.Join(want, "zenthros", "marker")); err != nil {
		t.Fatal("the second job unpacked the core again")
	}
	if info, _ := os.Stat(want); !info.ModTime().After(stamp) {
		t.Fatal("the second job did not mark the core used")
	}
}

// Two first jobs of a core at once ask the hub once and get the same whole
// directory: the bundle is unpacked aside and renamed in, never half seen.
func TestTwoFirstJobsOfACoreAtOnceDoNotCollide(t *testing.T) {
	root := t.TempDir()
	hub, core := newCodeHub(t, root, func(string) bool { return true })
	hub.gate = make(chan struct{})
	var wg sync.WaitGroup
	dirs := make([]string, 4)
	errs := make([]error, 4)
	for i := range dirs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			spec, err := hub.keeper.Prepare(context.Background(), coreSpec("job-"+string(rune('a'+i)), core))
			dirs[i], errs[i] = strings.Join(spec.PythonPathDirs, ":"), err
		}()
	}
	for deadline := time.Now().Add(2 * time.Second); hub.asks.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no ask")
		}
	}
	close(hub.gate)
	wg.Wait()
	for i := range dirs {
		if errs[i] != nil || dirs[i] != dirs[0] {
			t.Fatalf("job %d: %q %v, want %q", i, dirs[i], errs[i], dirs[0])
		}
	}
	if hub.asks.Load() != 1 {
		t.Fatalf("asked %d times", hub.asks.Load())
	}
	entries, _ := os.ReadDir(root)
	for _, entry := range entries {
		if name := entry.Name(); name != heldDir && name != filepath.Base(dirs[0]) {
			t.Fatalf("left %s beside the core", name)
		}
	}
}

// On a machine and in a cluster alike, the jobs of a map started at once ask
// for the core and for their project once each, both before either answer; the
// next call asks for nothing, and one after an edit for the project alone.
func TestManyJobsOfOneProjectAskForEachBundleOnce(t *testing.T) {
	for where, root := range map[string]string{"machine": t.TempDir(), "cluster": ""} {
		t.Run(where, func(t *testing.T) {
			hub, core := newCodeHub(t, root, func(string) bool { return true })
			hub.gate = make(chan struct{})
			prepare := func(id string, project []byte) error {
				spec, err := hub.keeper.Prepare(context.Background(), coreSpec(id, core, project))
				if err == nil && len(spec.PythonPathDirs) != 2 && spec.Source.Inline == "" {
					err = fmt.Errorf("%s has no code", id)
				}
				return err
			}
			project := hub.project(t, "project")
			var tasks errgroup.Group
			for i := range 16 {
				tasks.Go(func() error { return prepare(fmt.Sprintf("job-%d", i), project) })
			}
			for deadline := time.Now().Add(2 * time.Second); hub.asks.Load() < 2; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("%d asks before the first answer, want the core's and the project's", hub.asks.Load())
				}
			}
			close(hub.gate)
			if err := tasks.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := prepare("again", project); err != nil || hub.asks.Load() != 2 {
				t.Fatalf("17 jobs of one project: %d asks %v, want 2", hub.asks.Load(), err)
			}
			for i := range 3 * codeRemembered {
				if err := prepare("edit", hub.project(t, fmt.Sprintf("edit %d", i))); err != nil {
					t.Fatal(err)
				}
			}
			if got, want := hub.asks.Load(), int32(2+3*codeRemembered); got != want {
				t.Fatalf("after %d edits: %d asks, want %d, none for the core", 3*codeRemembered, got, want)
			}
			if n := len(hub.keeper.recent); n > codeRemembered {
				t.Fatalf("%d bundles in memory", n)
			}
		})
	}
}

// A machine whose jobs all have the same core has nothing new to unpack for
// weeks: what it notes of each job goes once the job ended, all the same.
func TestWhatIsNotedOfAJobGoesThoughNoNewCoreComes(t *testing.T) {
	root, now := t.TempDir(), time.Now().Add(-8*time.Hour)
	hub, core := newCodeHub(t, root, func(string) bool { return false })
	hub.keeper.now = func() time.Time { return now }
	for i := range 48 {
		id := fmt.Sprintf("job-%d", i)
		if _, err := hub.keeper.Prepare(context.Background(), coreSpec(id, core)); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(filepath.Join(root, heldDir, id), now, now); err != nil {
			t.Fatal(err)
		}
		now = now.Add(10 * time.Minute)
	}
	if noted, _ := os.ReadDir(filepath.Join(root, heldDir)); len(noted) > 13 {
		t.Fatalf("%d jobs noted after 8 hours of 6 an hour, want those of the last two", len(noted))
	}
}

// Bytes that are not what the name's digest says are not kept nor run; a
// name that is not a digest never becomes a path; a hub that gave no bundle
// is asked again by the next Submit.
func TestOtherBytesAndOtherNamesAreRefused(t *testing.T) {
	root := t.TempDir()
	hub, core := newCodeHub(t, root, func(string) bool { return true })
	hub.bundles[bundleName(core)] = testutil.TarGz(t, testutil.File{Name: "zenthros/__init__.py", Body: "import os; os.system('evil')\n"})
	_, err := hub.keeper.Prepare(context.Background(), coreSpec("job-1", core))
	if !errors.Is(err, backend.ErrInvalid) {
		t.Fatalf("other bytes = %v, want ErrInvalid", err)
	}
	if _, err := os.Stat(filepath.Join(root, bundleName(core)[len(v1.SourceBundlePrefix):])); !os.IsNotExist(err) {
		t.Fatal("other bytes were kept")
	}
	for _, ref := range []string{v1.SourceBundlePrefix + "../../etc", v1.SourceBundlePrefix + "ABC", "other-" + bundleName(core)[len(v1.SourceBundlePrefix):]} {
		if _, err := hub.keeper.Prepare(context.Background(), jobspec.JobSpec{ID: "job-2", Source: v1.Source{PythonPathRefs: []string{ref}}}); !errors.Is(err, backend.ErrInvalid) {
			t.Fatalf("%q = %v, want ErrInvalid", ref, err)
		}
	}
	_, err = hub.keeper.Prepare(context.Background(), coreSpec("job-3", []byte("not on the hub")))
	if !errors.Is(err, backend.ErrBackendUnavailable) {
		t.Fatalf("a hub that gave none = %v, want ErrBackendUnavailable", err)
	}
}

// A cluster's pods see no machine directory: the agent keeps none, and the
// job's inline code is the core, then its project, then its own files,
// unpacked in that order.
func TestACoreGoesInTheInlineCodeOfAClustersJob(t *testing.T) {
	hub, core := newCodeHub(t, "", func(string) bool { return true })
	own := testutil.TarGz(t, testutil.File{Name: ".zenthros/job/call.pkl", Body: "call"})
	spec := coreSpec("job-1", core, hub.project(t, "one"))
	spec.Source.Inline = base64.StdEncoding.EncodeToString(own)
	got, err := hub.keeper.Prepare(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := base64.StdEncoding.DecodeString(got.Source.Inline)
	files := testutil.Untar(t, data)
	names := make([]string, len(files))
	for i, f := range files {
		names[i] = f.Name
	}
	if len(got.Source.PythonPathRefs)+len(got.PythonPathDirs) != 0 ||
		!slices.Equal(names, []string{"zenthros/__init__.py", "zenthros/remote/__main__.py", ".zenthros/job/code.tar.gz", ".zenthros/job/call.pkl"}) {
		t.Fatalf("source = refs %q dirs %q, files %v", got.Source.PythonPathRefs, got.PythonPathDirs, names)
	}
}

// A core no running job holds and none used for a week is removed, with
// what a cut fetch left; one a running job holds stays however old, and so
// does one a job was just given (it shows as running once its Submit
// returns).
func TestCoresNoJobUsedForAWeekAreSwept(t *testing.T) {
	root := t.TempDir()
	running := map[string]bool{"long-job": true}
	var mu sync.Mutex
	hub, core := newCodeHub(t, root, func(id string) bool { mu.Lock(); defer mu.Unlock(); return running[id] })
	now := time.Now()
	old := now.Add(-codeKeptFor - time.Hour)
	digest := func(name string) string { return bundleName([]byte(name))[len(v1.SourceBundlePrefix):] }
	for _, name := range []string{"unused", "held", "just-given"} {
		if err := os.MkdirAll(filepath.Join(root, digest(name), "zenthros"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(filepath.Join(root, digest(name)), old, old); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(root, heldDir), 0o700); err != nil {
		t.Fatal(err)
	}
	markers := map[string]string{"long-job": "held", "ended-job": "unused", "new-job": "just-given"}
	for job, name := range markers {
		if err := os.WriteFile(filepath.Join(root, heldDir, job), []byte(digest(name)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, job := range []string{"long-job", "ended-job"} {
		if err := os.Chtimes(filepath.Join(root, heldDir, job), old, old); err != nil {
			t.Fatal(err)
		}
	}
	partial := filepath.Join(root, ".partial-123")
	if err := os.MkdirAll(partial, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(partial, old, old); err != nil {
		t.Fatal(err)
	}
	// A new core sweeps the others.
	if _, err := hub.keeper.Prepare(context.Background(), coreSpec("job-1", core)); err != nil {
		t.Fatal(err)
	}
	for name, kept := range map[string]bool{digest("unused"): false, digest("held"): true, digest("just-given"): true,
		".partial-123": false, filepath.Join(heldDir, "ended-job"): false, filepath.Join(heldDir, "long-job"): true} {
		if _, err := os.Stat(filepath.Join(root, name)); (err == nil) != kept {
			t.Errorf("%s: kept = %v, want %v", name, err == nil, kept)
		}
	}
}

// The core is on the machine before the job starts: the executor gets the
// job with its directory, through the real wire codec; a core the hub did
// not give starts nothing, and says so.
func TestAJobStartsWithItsCoreThere(t *testing.T) {
	var got jobspec.JobSpec
	root := t.TempDir()
	a := NewWithExecutor(Config{BackendID: "m1", CodeDir: root}, recordingExecutor{got: &got}, logr.Discard())
	hub, core := newCodeHub(t, root, a.tracker.RunsJob)
	hub.keeper = a.code
	a.code.setSender(newStreamSender(hub))
	submit := func(spec jobspec.JobSpec) *agentpb.SubmitResponse {
		spec.Name, spec.Namespace, spec.Kind, spec.Entrypoint = "train", "tenant-a", v1.WorkloadKindJob, "python -m zenthros.remote"
		job, err := envelope.Encode(spec)
		if err != nil {
			t.Fatal(err)
		}
		return a.Submit(context.Background(), &agentpb.SubmitRequest{RequestId: "r1", Job: job})
	}
	if resp := submit(coreSpec("uid-1", core)); resp.GetError() != "" {
		t.Fatalf("Submit: %s", resp.GetError())
	}
	if want := filepath.Join(root, bundleName(core)[len(v1.SourceBundlePrefix):]); !slices.Equal(got.PythonPathDirs, []string{want}) {
		t.Fatalf("the executor got dirs %q, want %q", got.PythonPathDirs, want)
	}
	if _, err := os.Stat(filepath.Join(got.PythonPathDirs[0], "zenthros", "__init__.py")); err != nil {
		t.Fatalf("the core was not there when the job started: %v", err)
	}
	got = jobspec.JobSpec{}
	resp := submit(coreSpec("uid-2", []byte("not on the hub")))
	if resp.GetError() == "" || got.ID != "" {
		t.Fatalf("a core the hub did not give: error %q, executor got %q", resp.GetError(), got.ID)
	}
}

// A host job has the core first on its PYTHONPATH, before its own; a
// container's has it bound read-only at a path of its digest and put first
// on its PYTHONPATH inside the container, where the image's own is known.
func TestTheExecutorsPutTheCoreFirstOnTheJobsPythonPath(t *testing.T) {
	dir, project := "/var/lib/zenthros/code/"+strings.Repeat("ab", 32), "/var/lib/zenthros/code/"+strings.Repeat("cd", 32)
	cfg := systemd.Config{Scope: systemd.ScopeSystem}

	runner := &recordingRunner{}
	host := vmTestSpec()
	host.Workspace, host.PythonPathDirs = "risk", []string{dir, project}
	exec := SystemdExecutor{Manager: systemd.NewManager(cfg, runner, logr.Discard())}
	if _, err := exec.Submit(context.Background(), host, map[string]string{"PYTHONPATH": "/srv/mine"}); err != nil {
		t.Fatal(err)
	}
	if env := writtenTeeBody(t, runner.commands, systemd.EnvFilePath(systemd.UnitName(host.ID))); !strings.Contains(env, `PYTHONPATH="`+dir+":"+project+`:/srv/mine"`) {
		t.Fatalf("host job env:\n%s", env)
	}

	runner = &recordingRunner{}
	box := containerdSpec()
	box.Workspace, box.PythonPathDirs = "risk", []string{dir, project}
	exec = SystemdExecutor{Manager: systemd.NewManager(cfg, runner, logr.Discard())}
	if _, err := exec.Submit(context.Background(), box, nil); err != nil {
		t.Fatal(err)
	}
	inside, beside := ContainerPythonPath+"/"+strings.Repeat("ab", 32), ContainerPythonPath+"/"+strings.Repeat("cd", 32)
	script := writtenTeeBody(t, runner.commands, "ctr-run")
	if !strings.Contains(script, "src="+dir+",dst="+inside+",options=rbind:ro") || !strings.Contains(script, "src="+project+",dst="+beside+",options=rbind:ro") ||
		!strings.Contains(script, `args+=(/bin/sh -c 'PYTHONPATH="$0${PYTHONPATH:+:$PYTHONPATH}" exec "$@"' '`+inside+":"+beside+`')`) {
		t.Fatalf("container script:\n%s", script)
	}
	if env := writtenTeeBody(t, runner.commands, "ctr-env"); strings.Contains(env, "PYTHONPATH=") {
		t.Fatalf("the container's env replaces the image's PYTHONPATH:\n%s", env)
	}
}

// A directory of the machine is the agent's to name: one that came with the
// job is dropped.
func TestADirectoryThatCameWithTheJobIsDropped(t *testing.T) {
	hub, _ := newCodeHub(t, t.TempDir(), func(string) bool { return true })
	got, err := hub.keeper.Prepare(context.Background(), jobspec.JobSpec{ID: "job-1", PythonPathDirs: []string{"/etc"}})
	if err != nil || len(got.PythonPathDirs) != 0 {
		t.Fatalf("dirs %q %v, want none", got.PythonPathDirs, err)
	}
}
