// SPDX-License-Identifier: Apache-2.0

// Command agent is the machine agent: the Zenthros gateway on a VM, its
// jobs systemd units, or in a container, its jobs child processes
// (ZENTHROS_AGENT_MODE vm or container). It dials the controller outbound
// over gRPC + mTLS. A cluster's agent is cmd/agent-k8s, in the image
// zenthros/agent; what both run is agent/daemon, so this one links no
// Kubernetes client.
//
// Enrollment is handled by zenadm (kubeadm equivalent); the agent binary is
// purely the long-running daemon (kubelet equivalent).
//
// All configuration is resolved once at startup (architecture §17, §20).
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/agent/agepayload"
	"github.com/takenking9879/zenthros-oss/operator/agent/daemon"
	"github.com/takenking9879/zenthros-oss/operator/agent/procagent"
	"github.com/takenking9879/zenthros-oss/operator/agent/reportkey"
	infrav1alpha1 "github.com/takenking9879/zenthros-oss/operator/api/infrastructure/v1alpha1"
	"github.com/takenking9879/zenthros-oss/operator/internal/envconf"
	ctd "github.com/takenking9879/zenthros-oss/operator/pkg/containerd"
	"github.com/takenking9879/zenthros-oss/operator/pkg/containerd/imagegc"
	"github.com/takenking9879/zenthros-oss/operator/pkg/containerfacts"
	"github.com/takenking9879/zenthros-oss/operator/pkg/infrastructure/provider/containerhosts"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobcli"
	"github.com/takenking9879/zenthros-oss/operator/pkg/prewarm/cache"
	"github.com/takenking9879/zenthros-oss/operator/pkg/pyenv"
	"github.com/takenking9879/zenthros-oss/operator/pkg/runtimegate"
	"github.com/takenking9879/zenthros-oss/operator/pkg/systemd"
)

func main() {
	// `zenthros-agent job ...` runs inside a job, not as the daemon: the
	// report, checkpoint and notice protocol for programs in any language.
	if len(os.Args) > 1 && os.Args[1] == "job" {
		os.Exit((&jobcli.CLI{}).Run(context.Background(), os.Args[2:]))
	}
	// `zenthros-agent attach` joins a container that is already running:
	// the agent detaches from the shell it was started in, under a
	// supervisor that does what PID 1 does below.
	if len(os.Args) > 1 && os.Args[1] == "attach" {
		self, err := os.Executable()
		if err != nil {
			self = os.Args[0]
		}
		os.Exit(runAttach(append([]string{self}, os.Args[1:]...)))
	}
	// `zenthros-agent local ...` is the client of a local agent's socket
	// (agent/local.go): the SDK runs it through docker exec.
	if len(os.Args) > 1 && os.Args[1] == "local" {
		os.Exit(agent.RunLocalCLI(context.Background(), os.Args[2:], localSocket(), os.Stdin, os.Stdout, os.Stderr))
	}
	// A container whose entrypoint is the agent makes it PID 1: it becomes
	// the container's init and runs the agent proper as its child.
	if os.Getpid() == 1 && os.Getenv(daemon.EnvMode) == daemon.ModeContainer {
		self, err := os.Executable()
		if err != nil {
			self = os.Args[0]
		}
		argv := append([]string{self}, os.Args[1:]...)
		env, secrets, err := scrubInit(argv)
		if err != nil {
			fmt.Fprintf(os.Stderr, "zenthros-agent init: %v\n", err)
		}
		os.Exit(runInit(argv, env, secrets))
	}
	// The agent proper: what init took out of the environment.
	if err := applyHandoff(); err != nil {
		fmt.Fprintf(os.Stderr, "zenthros-agent: %v\n", err)
	}
	log := daemon.NewLog()
	agent.SetHostLog(log.Logger)
	logger := log.WithName("agent-main")
	mode := daemon.ModeOf()
	defaults, err := machineDefaults(mode)
	if err != nil {
		log.Fatal(err, "invalid agent configuration")
	}
	cfg, err := daemon.Config(mode, defaults, os.Args[1:])
	if err != nil {
		log.Fatal(err, "invalid agent configuration")
	}
	// Only a machine the installation created has a power switch for the hub:
	// its cloud account may stop taking the provisioner's terminate.
	if mode == daemon.ModeVM && infrav1alpha1.NormalizeOwnership(cfg.Ownership) == infrav1alpha1.OwnershipManaged {
		cfg.PowerOff = agent.SystemPowerOff()
	}
	if os.Getenv(agent.EnvLocal) != "" {
		// No hub: nothing to enrol with, to reach or to serve a port to.
		// Only in a container of this computer (the SDK's on="local").
		if mode != daemon.ModeContainer {
			log.Fatal(fmt.Errorf("%s is for an agent in a container (%s=%s), not %s", agent.EnvLocal, daemon.EnvMode, daemon.ModeContainer, mode), "invalid agent configuration")
		}
		applyLocalDefaults(&cfg)
		daemon.Exit(log, runAgent(cfg, mode, logger))
		return
	}
	node, err := prepareToConnect(context.Background(), &cfg, daemon.Up, logger)
	if err != nil {
		log.Fatal(err, "the agent cannot reach its controller")
	}
	defer func() { _ = node.Close() }()
	if err := cfg.ValidateForRun(); err != nil {
		log.Fatal(err, "invalid agent configuration")
	}
	daemon.Exit(log, runAgent(cfg, mode, logger))
}

// machineDefaults are mode's places and limits on a machine. A cluster's
// mode is the cluster agent's, another program.
func machineDefaults(mode string) (daemon.Defaults, error) {
	// A local agent has no count: the container's own limits are its budget.
	maxJobs := 1
	if os.Getenv(agent.EnvLocal) != "" {
		maxJobs = 0
	}
	switch mode {
	case daemon.ModeVM:
		return daemon.Defaults{
			MaxJobs:        maxJobs,
			ReportListen:   vmReportSocket,
			ReportEndpoint: "unix://" + vmReportSocket,
			ReportSpool:    "/var/lib/zenthros/reports.sqlite",
			PreemptDir:     agent.DefaultPreemptDir,
			ServiceDir:     "/var/lib/zenthros/services",
			LogQueueDir:    "/var/lib/zenthros/log-queue",
			OutputStateDir: "/var/lib/zenthros/outputs",
			CodeDir:        "/var/lib/zenthros/code",
		}, nil
	case daemon.ModeContainer:
		return daemon.Defaults{
			MaxJobs:        maxJobs,
			ReportListen:   containerPath("run", "reports.sock"),
			ReportEndpoint: "unix://" + containerPath("run", "reports.sock"),
			ReportSpool:    containerPath("reports.sqlite"),
			PreemptDir:     containerPath("run", "preempt"),
			ServiceDir:     containerPath("services"),
			LogQueueDir:    containerPath("log-queue"),
			OutputStateDir: containerPath("outputs"),
			CodeDir:        containerPath("code"),
		}, nil
	case daemon.ModeK8s:
		return daemon.Defaults{}, fmt.Errorf("%s=%s is the cluster agent's, the image zenthros/agent: this agent runs a machine's or a container's jobs", daemon.EnvMode, daemon.ModeK8s)
	default:
		return daemon.Defaults{}, fmt.Errorf("unknown %s %q (want %q or %q)", daemon.EnvMode, mode, daemon.ModeVM, daemon.ModeContainer)
	}
}

func runAgent(cfg agent.Config, mode string, logger logr.Logger) error {
	executor, bundle, err := newExecutor(mode, logger)
	if err != nil {
		return err
	}
	if vm, ok := executor.(agent.SystemdExecutor); ok {
		vm.ReportSocketDir = reportSocketDir(cfg.ReportListen)
		executor = vm
		sweepCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		if removed, err := vm.SweepJobNetworks(sweepCtx); err != nil {
			logger.Error(err, "sweep of job networks no unit runs failed")
		} else if len(removed) > 0 {
			logger.Info("removed job networks no unit runs", "namespaces", removed)
		}
		cancel()
	}
	if cfg.ReportSpoolPath != "" {
		key, err := loadReportKey(mode)
		if err != nil {
			return err
		}
		cfg.ReportTokenKey = key
	}
	a := daemon.New(cfg, mode, executor, bundle, logger)
	proc, inContainer := executor.(*procagent.Executor)
	if !inContainer {
		return a.Run(daemon.SignalContext())
	}
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT)
	signalled := containerSignalContext(sigs, a.Interrupt, func() bool { return proc.Running() == 0 },
		envconf.Duration(containerhosts.EnvPreemptGrace, defaultPreemptGrace), logger)
	ctx, stop := context.WithCancelCause(signalled)
	defer stop(nil)
	_, host := proc.Declare(ctx)
	prepared, err := prepareRuntime(ctx, os.Getenv(pyenv.EnvToolchains), runtimeSteps{
		prepare: preparePython(logger),
		checkGPU: gpuCheck(host.GPUCount > 0, infrav1alpha1.NormalizeOwnership(cfg.Ownership) == infrav1alpha1.OwnershipManaged,
			func(ctx context.Context) containerfacts.CUDA {
				return containerfacts.AskCUDA(ctx, nil, envconf.Or("ZENTHROS_PYTHON", "python3"))
			}, proc.WithoutGPU, logger),
		markPending: runtimegate.MarkPending,
		markReady:   runtimegate.MarkReady,
		markFailed:  markToolchainFailed,
	}, containerToolchain, logger)
	if err != nil {
		return err
	}
	if prepared != nil {
		go func() {
			afterPrepare(<-prepared, os.Getenv(agent.EnvLocal) != "", stop, logger)
		}()
	}
	if os.Getenv(agent.EnvLocal) != "" {
		err = a.RunLocal(ctx, agent.LocalOptions{
			Socket: localSocket(), StateDir: localStateDir(),
			IdleExit: envconf.Duration(envLocalIdleExit, defaultLocalIdleExit),
			Busy:     func() bool { return proc.Running() > 0 },
		})
	} else {
		err = a.Run(ctx)
	}
	// A container's jobs never outlive its agent.
	stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	proc.Close(stopCtx)
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return err
}

// loadReportKey is the key report tokens are derived from: a file of the
// machine's or of the container's state.
func loadReportKey(mode string) ([]byte, error) {
	if mode == daemon.ModeContainer {
		return reportkey.LoadFile(envconf.Or("ZENTHROS_REPORT_KEY", containerPath("report.key")))
	}
	return reportkey.LoadFile(envconf.Or("ZENTHROS_REPORT_KEY", reportkey.DefaultPath))
}

func newExecutor(mode string, logger logr.Logger) (agent.Executor, agepayload.Bundle, error) {
	switch mode {
	case daemon.ModeVM:
		bundle, err := agepayload.LoadDir(envconf.Or("ZENTHROS_AGE_IDENTITY_DIR", "/var/lib/zenthros/age"))
		if err != nil {
			return nil, agepayload.Bundle{}, err
		}
		scope := envconf.Or("ZENTHROS_SYSTEMD_SCOPE", systemd.ScopeSystem)
		manager := systemd.NewManager(systemd.Config{
			Scope:        scope,
			RuntimeImage: strings.TrimSpace(os.Getenv("ZENTHROS_RUNTIME_IMAGE")),
			HostRoots:    systemd.HostRoots(os.Getenv(systemd.HostRootsEnv)),
		}, systemd.LocalRunner{}, logger)
		images, err := newImageGC(manager, logger)
		if err != nil {
			return nil, agepayload.Bundle{}, err
		}
		executor := agent.SystemdExecutor{Manager: manager, Age: agepayload.Config{Bundle: bundle}, Registry: ctd.DefaultRegistryAuth(), Images: images}
		if self, err := os.Executable(); err == nil {
			executor.AgentBin = self
		}
		// The installer puts uv there before the runtime is ready, and
		// restarts the agent when it is.
		if _, err := os.Stat(agent.HostUV); err == nil {
			executor.UV = agent.HostUV
			if scope == systemd.ScopeSystem {
				executor.Sites = &agent.RunnerSites{UV: agent.HostUV, Root: agent.RunnerSitesRoot, Logger: logger.WithName("runner-sites")}
			}
		}
		if scope == systemd.ScopeSystem {
			// Asked at each start: the installer restarts the agent once
			// containerd is there.
			probe, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			can, why := ctd.UserNamespaces(probe, manager.Runner())
			cancel()
			executor.UserNS = can
			if can {
				logger.Info("container jobs run in a user namespace of their Workspace")
			} else {
				logger.Info("container jobs run without a user namespace", "why", why)
			}
		}
		if root := envconf.Or("ZENTHROS_CACHE_DIR", cache.DefaultRoot); root != "off" {
			maxBytes, _ := strconv.ParseInt(os.Getenv("ZENTHROS_CACHE_MAX_BYTES"), 10, 64)
			warm, err := agent.NewVMCache(manager, executor.Registry, root, maxBytes, images)
			if err != nil {
				// Jobs still run; Prewarms are refused with this error.
				logger.Error(err, "warm cache disabled")
			} else {
				executor.Cache = warm
				images.Forget = warm.ForgetImage
			}
		}
		// For the agent's life: a machine's images are swept while it runs.
		go images.Run(context.Background())
		// And its units' logs held to their cap, the ones that ran on while
		// it restarted too.
		if err := executor.KeepLogs(logger.WithName("logs")); err != nil {
			return nil, agepayload.Bundle{}, err
		}
		return executor, bundle, nil
	case daemon.ModeContainer:
		bundle, err := agepayload.LoadDir(envconf.Or("ZENTHROS_AGE_IDENTITY_DIR", containerPath("age")))
		if err != nil {
			return nil, agepayload.Bundle{}, err
		}
		executor, err := newContainerExecutor(logger, containerToolchain)
		if err != nil {
			return nil, agepayload.Bundle{}, err
		}
		executor.SetAge(agepayload.Config{Bundle: bundle})
		return executor, bundle, nil
	default:
		return nil, agepayload.Bundle{}, fmt.Errorf("unknown %s %q (want %q or %q)", daemon.EnvMode, mode, daemon.ModeVM, daemon.ModeContainer)
	}
}

// newImageGC is the machine's image sweeper: its policy from
// ZENTHROS_IMAGE_MAX_AGE and ZENTHROS_IMAGE_MAX_SPACE (a value it cannot read
// stops the agent, saying which), its ledger from the machine. A ledger it
// cannot read starts again, every image counted as used now: nothing is
// removed for an age it no longer knows.
func newImageGC(manager *systemd.Manager, logger logr.Logger) (*agent.ImageGC, error) {
	policy, err := imagegc.ParsePolicy(os.Getenv("ZENTHROS_IMAGE_MAX_AGE"), os.Getenv("ZENTHROS_IMAGE_MAX_SPACE"))
	if err != nil {
		return nil, err
	}
	ledger, err := imagegc.Load(agent.ImagesLedger)
	if err != nil {
		logger.Error(err, "the images' ledger cannot be read; starting a new one")
		ledger = imagegc.New(agent.ImagesLedger)
	}
	return agent.NewImageGC(manager.Runner(), ledger, policy, nil, agent.RunningUnits(manager), logger.WithName("imagegc")), nil
}

// vmReportSocket is in a directory of its own: a container job sees that
// directory read-only, and nothing else of the host's /var/run/zenthros.
const vmReportSocket = "/var/run/zenthros/agent/reports.sock"

// reportSocketDir is the directory a container job binds to reach the
// report socket: the socket's own, "" when the agent listens on TCP.
func reportSocketDir(listen string) string {
	if !strings.HasPrefix(listen, "/") {
		return ""
	}
	return filepath.Dir(listen)
}

// Every executor resolves a job's log credentials for the agent.
var (
	_ agent.LogCredentialer = agent.SystemdExecutor{}
	_ agent.LogCredentialer = (*procagent.Executor)(nil)
)
