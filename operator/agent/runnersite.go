// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/pyenv"
	"github.com/takenking9879/zenthros-oss/operator/pkg/shellword"
	"github.com/takenking9879/zenthros-oss/operator/pkg/systemd"
)

// RunnerSitesRoot holds a machine's runner folders, one per Python minor.
const RunnerSitesRoot = "/var/lib/zenthros/runner"

// ContainerRunnerSite is where a container job sees its Python's runner
// folder, read-only (jobspec.EnvRunnerSite).
const ContainerRunnerSite = "/opt/zenthros/runner-site"

// runnerSiteTimeout bounds one preparation: uv downloads ~35 MB of wheels.
const runnerSiteTimeout = 2 * time.Minute

// runnerSiteRetry is how long a failed preparation stands before a job of
// that Python starts another: a network or index outage passes, and a
// failure that does not is not waited for by every job.
const runnerSiteRetry = 10 * time.Minute

// RunnerSites prepares, once per Python minor on the machine, a folder with
// the runner's packages (pyenv.RunnerPackages): a container job's runner
// adds it to its Python instead of building a venv of its own, 3.2 s after
// a new machine's first image came down (lab, 2026-12-06). uv installs it
// while the image comes down. Every job of the machine shares it.
type RunnerSites struct {
	// UV is the machine's uv (HostUV).
	UV string
	// Root holds the folders (RunnerSitesRoot).
	Root   string
	Logger logr.Logger

	mu    sync.Mutex
	sites map[string]*runnerSite
}

type runnerSite struct {
	done chan struct{}
	dir  string
	err  error
	// ended is when the preparation ended, read once done is closed.
	ended time.Time
}

// Start begins preparing the folder for the Python a container job's
// runner packages are for (jobspec.EnvRunnerPython), unless it is ready or
// under way, and returns the wait for it. A job that names none gets nil.
// One that failed runnerSiteRetry ago or more is started again.
// The preparation is the machine's, not the job's that started it: it goes
// on, on its own deadline, when that job's submit ends, and the next job of
// that Python waits for the same one.
func (s *RunnerSites) Start(run systemd.Runner, env map[string]string) func(context.Context) (string, error) {
	python := env[jobspec.EnvRunnerPython]
	if python == "" || strings.TrimSpace(env[jobspec.EnvRunnerPackages]) == "" {
		return nil
	}
	dir := filepath.Join(s.Root, "py"+python, "site")
	// python comes from the job's spec: nothing is made of one that is no
	// Python minor.
	args, err := pyenv.RunnerSiteArgs(python, runtime.GOARCH, dir+".next")
	if err != nil {
		return func(context.Context) (string, error) { return "", err }
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	site, ok := s.sites[python]
	if !ok || failedLongAgo(site) {
		site = &runnerSite{done: make(chan struct{}), dir: dir}
		if s.sites == nil {
			s.sites = map[string]*runnerSite{}
		}
		s.sites[python] = site
		prepare, cancel := context.WithTimeout(context.Background(), runnerSiteTimeout)
		go func() {
			defer close(site.done)
			defer cancel()
			started := time.Now()
			site.err = s.prepare(prepare, run, python, dir, args)
			site.ended = time.Now()
			if site.err != nil {
				s.Logger.Info("the runner's packages were not prepared; each job's runner installs its own", "python", python, "error", site.err.Error())
				return
			}
			s.Logger.Info("the runner's packages are ready", "python", python, "seconds", time.Since(started).Seconds())
		}()
	}
	return func(ctx context.Context) (string, error) {
		select {
		case <-site.done:
			return site.dir, site.err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

// failedLongAgo reports whether site's preparation ended in a failure
// runnerSiteRetry ago or more.
func failedLongAgo(site *runnerSite) bool {
	select {
	case <-site.done:
		return site.err != nil && time.Since(site.ended) >= runnerSiteRetry
	default:
		return false
	}
}

// prepare installs into dir, through a folder beside it renamed when whole:
// a folder that is there is complete, also after the agent restarts. Until
// a failure is runnerSiteRetry old, each job's runner installs its own, as
// with no folder.
func (s *RunnerSites) prepare(ctx context.Context, run systemd.Runner, python, dir string, args []string) error {
	quoted := make([]string, 0, len(args)+1)
	quoted = append(quoted, shellword.Quote(s.UV))
	for _, a := range args {
		quoted = append(quoted, shellword.Quote(a))
	}
	// umask: a job in a user namespace reads the folder as another user.
	cmd := fmt.Sprintf("test -d %[1]s || { umask 022 && mkdir -p %[2]s && rm -rf %[3]s && %[4]s && mv %[3]s %[1]s; }",
		shellword.Quote(dir), shellword.Quote(filepath.Dir(dir)), shellword.Quote(dir+".next"), strings.Join(quoted, " "))
	if _, err := run.Run(ctx, cmd); err != nil {
		return fmt.Errorf("runner packages for Python %s: %w", python, err)
	}
	return nil
}
