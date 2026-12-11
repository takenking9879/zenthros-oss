// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/systemd"
)

// siteRunner is a machine whose uv and image pull take a while. With
// overlap, the pull waits until uv has started and uv until the pull ended:
// a submit that ran them one after the other never ends either.
type siteRunner struct {
	mu       sync.Mutex
	commands []string
	overlap  bool
	failUV   bool
	uvRuns   int

	uvStarted, pulled         chan struct{}
	uvStartedOnce, pulledOnce sync.Once
}

// uvInstall is how the preparation's command says it.
const uvInstall = "'pip' 'install'"

func newSiteRunner(overlap bool) *siteRunner {
	return &siteRunner{overlap: overlap, uvStarted: make(chan struct{}), pulled: make(chan struct{})}
}

func (r *siteRunner) note(cmd string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.commands = append(r.commands, cmd)
}

func (r *siteRunner) Run(_ context.Context, cmd string) (string, error) {
	r.note(cmd)
	switch {
	case strings.Contains(cmd, uvInstall):
		r.mu.Lock()
		r.uvRuns++
		r.mu.Unlock()
		r.uvStartedOnce.Do(func() { close(r.uvStarted) })
		if r.overlap {
			select {
			case <-r.pulled:
			case <-time.After(5 * time.Second):
				return "", errors.New("uv waited 5 s for a pull that never ran beside it")
			}
		}
		r.note("uv ended")
		r.mu.Lock()
		fail := r.failUV
		r.mu.Unlock()
		if fail {
			return "", errors.New("uv: no network")
		}
	case strings.Contains(cmd, "images pull"):
		if r.overlap {
			select {
			case <-r.uvStarted:
			case <-time.After(5 * time.Second):
				return "", errors.New("the pull waited 5 s for uv, which never started")
			}
		}
		r.pulledOnce.Do(func() { close(r.pulled) })
	}
	return "", nil
}

func (r *siteRunner) uvCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.uvRuns
}

func (r *siteRunner) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.commands...)
}

func (r *siteRunner) index(t *testing.T, substr string) int {
	t.Helper()
	for i, c := range r.snapshot() {
		if strings.Contains(c, substr) {
			return i
		}
	}
	t.Fatalf("no command with %q in %v", substr, r.snapshot())
	return -1
}

func siteExecutor(runner systemd.Runner, root string) SystemdExecutor {
	return SystemdExecutor{
		Manager: systemd.NewManager(systemd.Config{Scope: systemd.ScopeSystem}, runner, logr.Discard()),
		Sites:   &RunnerSites{UV: HostUV, Root: root, Logger: logr.Discard()},
	}
}

func runnerEnv() map[string]string {
	return map[string]string{jobspec.EnvRunnerPackages: "cloudpickle==3.1.2 backports.zstd==1.8.1 boto3", jobspec.EnvRunnerPython: "3.13"}
}

// A new machine's first container job waited for its image (5.6 s) and then
// its runner installed what it needed (3.2 s): the agent installs it while
// the image comes down, and the job's env and script name it once it is
// there (lab, 2026-12-06).
func TestTheRunnersPackagesArePreparedWhileTheImageComesDown(t *testing.T) {
	runner := newSiteRunner(true)
	root := t.TempDir()
	exec := siteExecutor(runner, root)
	if _, err := exec.Submit(context.Background(), containerdSpec(), runnerEnv()); err != nil {
		t.Fatal(err)
	}
	uv := runner.snapshot()[runner.index(t, uvInstall)]
	for _, want := range []string{"'" + HostUV + "'", "'--target' '" + root + "/py3.13/site.next'", "'--python-version' '3.13'",
		"'cloudpickle'", "'boto3'", "'backports.zstd'", "mv '" + root + "/py3.13/site.next' '" + root + "/py3.13/site'"} {
		if !strings.Contains(uv, want) {
			t.Errorf("the preparation has no %q: %s", want, uv)
		}
	}
	if ended, env := runner.index(t, "uv ended"), runner.index(t, "ctr-env"); env < ended {
		t.Fatalf("the env was written before the runner's packages were there: %v", runner.snapshot())
	}
	if ended, script := runner.index(t, "uv ended"), runner.index(t, "ctr-run"); script < ended {
		t.Fatalf("the script was written before the runner's packages were there: %v", runner.snapshot())
	}
	commands := runner.snapshot()
	if env := writtenTeeBody(t, commands, "ctr-env"); !strings.Contains(env, jobspec.EnvRunnerSite+"="+ContainerRunnerSite) {
		t.Fatalf("the job is not told where they are:\n%s", env)
	}
	if script := writtenTeeBody(t, commands, "ctr-run"); !strings.Contains(script, "src="+root+"/py3.13/site,dst="+ContainerRunnerSite+",options=rbind:ro") {
		t.Fatalf("the folder is not bound read-only:\n%s", script)
	}
}

// One preparation per Python on the machine: the next job and two jobs at
// once share it.
func TestTheRunnersPackagesArePreparedOncePerPython(t *testing.T) {
	runner := newSiteRunner(false)
	exec := siteExecutor(runner, t.TempDir())
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			spec := containerdSpec()
			spec.ID = []string{"uid-a", "uid-b", "uid-c"}[i]
			if _, err := exec.Submit(context.Background(), spec, runnerEnv()); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	spec := containerdSpec()
	spec.ID = "uid-d"
	if _, err := exec.Submit(context.Background(), spec, runnerEnv()); err != nil {
		t.Fatal(err)
	}
	other := runnerEnv()
	other[jobspec.EnvRunnerPython] = "3.12"
	spec.ID = "uid-e"
	if _, err := exec.Submit(context.Background(), spec, other); err != nil {
		t.Fatal(err)
	}
	if runner.uvCount() != 2 {
		t.Fatalf("uv ran %d times for two Pythons: %v", runner.uvRuns, runner.snapshot())
	}
}

// uv downloads from the internet: when it fails, the job runs as it did
// before, its runner installing its own.
func TestAJobRunsWithoutTheRunnersPackagesWhenTheyFail(t *testing.T) {
	runner := newSiteRunner(false)
	runner.failUV = true
	exec := siteExecutor(runner, t.TempDir())
	if _, err := exec.Submit(context.Background(), containerdSpec(), runnerEnv()); err != nil {
		t.Fatalf("a failed preparation failed the job: %v", err)
	}
	commands := runner.snapshot()
	if env := writtenTeeBody(t, commands, "ctr-env"); strings.Contains(env, jobspec.EnvRunnerSite) {
		t.Fatalf("the job is told of a folder that is not there:\n%s", env)
	}
	if script := writtenTeeBody(t, commands, "ctr-run"); strings.Contains(script, ContainerRunnerSite) {
		t.Fatalf("a folder that is not there is bound:\n%s", script)
	}
}

// A failed preparation stands for runnerSiteRetry, so a failure that lasts
// is not waited for by every job; after it a job of that Python prepares
// again, and a network outage that passed no longer costs each job its own
// install.
func TestAFailedRunnerSiteIsPreparedAgainLater(t *testing.T) {
	runner := newSiteRunner(false)
	runner.failUV = true
	sites := &RunnerSites{UV: HostUV, Root: t.TempDir(), Logger: logr.Discard()}
	wait := func() (string, error) { return sites.Start(runner, runnerEnv())(context.Background()) }
	if _, err := wait(); err == nil {
		t.Fatal("a failed uv prepared the folder")
	}
	if _, err := wait(); err == nil || runner.uvCount() != 1 {
		t.Fatalf("a failure of a moment ago was prepared again: uv ran %d times, err %v", runner.uvCount(), err)
	}
	runner.mu.Lock()
	runner.failUV = false
	runner.mu.Unlock()
	sites.mu.Lock()
	sites.sites["3.13"].ended = time.Now().Add(-runnerSiteRetry)
	sites.mu.Unlock()
	dir, err := wait()
	if err != nil || dir == "" || runner.uvCount() != 2 {
		t.Fatalf("a failure %s old was not prepared again: uv ran %d times, dir %q, err %v", runnerSiteRetry, runner.uvCount(), dir, err)
	}
}

// A job that names no Python (a command, a machine of an older SDK) or one
// that is no Python minor gets nothing prepared: nothing of the spec's
// reaches the shell.
func TestOnlyAPythonMinorIsPrepared(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"no python":   {jobspec.EnvRunnerPackages: "boto3"},
		"no packages": {jobspec.EnvRunnerPython: "3.13"},
		"no minor":    {jobspec.EnvRunnerPackages: "boto3", jobspec.EnvRunnerPython: "3.13; reboot"},
		"a path":      {jobspec.EnvRunnerPackages: "boto3", jobspec.EnvRunnerPython: "../../etc"},
	} {
		t.Run(name, func(t *testing.T) {
			runner := newSiteRunner(false)
			exec := siteExecutor(runner, t.TempDir())
			if _, err := exec.Submit(context.Background(), containerdSpec(), env); err != nil {
				t.Fatal(err)
			}
			if runner.uvCount() != 0 {
				t.Fatalf("uv ran: %v", runner.snapshot())
			}
			if env := writtenTeeBody(t, runner.snapshot(), "ctr-env"); strings.Contains(env, jobspec.EnvRunnerSite) {
				t.Fatalf("the job is told of a folder:\n%s", env)
			}
		})
	}
}

// A function's runner finds uv at one path, in a machine's container job and
// in a cluster's pod: first on an image's PATH, where it looks.
func TestUVIsAtOnePathInAContainerAndAPod(t *testing.T) {
	if ContainerUV != k8spod.UVPath {
		t.Fatalf("a container job's uv is at %s, a pod's at %s", ContainerUV, k8spod.UVPath)
	}
}
