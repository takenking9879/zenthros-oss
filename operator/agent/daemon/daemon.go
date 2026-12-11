// SPDX-License-Identifier: Apache-2.0

// Package daemon is what the two agent commands share: the machine agent
// (cmd/agent: a VM's units, a container's processes) and the cluster agent
// (cmd/agent-k8s: a cluster's objects, from a pod). Each command keeps its
// modes and what only they need, so the machine agent links no Kubernetes
// client. This package reads the agent's configuration, writes its log,
// starts its tailnet node, enrolls it and starts and ends it.
package daemon

import (
	"flag"
	"fmt"
	"os"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	infrav1alpha1 "github.com/takenking9879/zenthros-oss/operator/api/infrastructure/v1alpha1"
	"github.com/takenking9879/zenthros-oss/operator/internal/buildinfo"
	"github.com/takenking9879/zenthros-oss/operator/internal/envconf"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/infrastructure/provider/containerhosts"
	"github.com/takenking9879/zenthros-oss/operator/pkg/tlsconfig"
)

// EnvMode says what an agent runs: ModeVM, ModeContainer (the machine
// agent's) or ModeK8s (the cluster agent's).
const (
	EnvMode       = "ZENTHROS_AGENT_MODE"
	ModeVM        = "vm"
	ModeK8s       = "k8s"
	ModeContainer = "container"
)

// ModeOf is the mode the environment names: a VM's when it names none.
func ModeOf() string { return envconf.Or(EnvMode, ModeVM) }

// Defaults are a mode's places and limits, where the environment names
// none. An empty place is a feature the mode does not have.
type Defaults struct {
	// MaxJobs is how many jobs run at once; 0 is no count.
	MaxJobs        int
	ReportListen   string
	ReportEndpoint string
	ReportSpool    string
	PreemptDir     string
	ServiceDir     string
	LogQueueDir    string
	OutputStateDir string
	CodeDir        string
}

// Config is the agent's configuration for mode, from its flags (args) and
// its environment, with d where they name nothing.
func Config(mode string, d Defaults, args []string) (agent.Config, error) {
	flags := flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	maxLogBytesHourly := flags.Int("max-log-bytes-hourly", envconf.Int("ZENTHROS_AGENT_MAX_LOG_BYTES_HOURLY", 0), "Agent-wide StreamLogs hourly budget. 0 uses the 50 MiB default. Past it a read goes on from where the log is when the budget comes back, and says what it skipped.")
	metricsPublic := flags.Bool("metrics-public", envconf.Bool("ZENTHROS_AGENT_METRICS_PUBLIC", false), "Bind metrics on all interfaces. Default rewrites :8080 to 127.0.0.1:8080.")
	_ = flags.Parse(args)
	network, err := EnvNetwork()
	if err != nil {
		return agent.Config{}, err
	}
	cfg := agent.Config{
		ControllerAddr:    os.Getenv("ZENTHROS_CONTROLLER_ADDR"),
		BackendID:         os.Getenv("ZENTHROS_BACKEND_ID"),
		Ownership:         infrav1alpha1.BackendOwnership(envconf.Or("ZENTHROS_BACKEND_OWNERSHIP", string(infrav1alpha1.OwnershipExternal))),
		Version:           envconf.Or("ZENTHROS_AGENT_VERSION", buildinfo.Release),
		HealthAddr:        envconf.Or("ZENTHROS_AGENT_HEALTH_ADDR", ":8081"),
		MetricsAddr:       envconf.Or("ZENTHROS_AGENT_METRICS_ADDR", ":8080"),
		MetricsPublic:     *metricsPublic,
		MaxJobs:           envconf.Int("ZENTHROS_AGENT_MAX_JOBS", d.MaxJobs),
		MaxMessageBytes:   envconf.Int("ZENTHROS_MAX_MESSAGE_BYTES", 0),
		Network:           network,
		MaxLogBytesHourly: *maxLogBytesHourly,
		LogHistoryBytes:   int64(envconf.Int("ZENTHROS_AGENT_LOG_HISTORY_BYTES", 0)),
		ReportListen:      envconf.Or("ZENTHROS_REPORT_LISTEN", d.ReportListen),
		ReportEndpoint:    envconf.Or("ZENTHROS_REPORT_ENDPOINT", d.ReportEndpoint),
		PreemptDir:        envconf.Or("ZENTHROS_PREEMPT_DIR", d.PreemptDir),
		ReportSpoolPath:   envconf.Or("ZENTHROS_REPORT_SPOOL", d.ReportSpool),
		ServiceDir:        envconf.Or("ZENTHROS_SERVICE_DIR", d.ServiceDir),
		LogQueueDir:       envconf.Or("ZENTHROS_LOG_QUEUE_DIR", d.LogQueueDir),
		OutputStateDir:    envconf.Or("ZENTHROS_OUTPUT_STATE_DIR", d.OutputStateDir),
		CodeDir:           d.CodeDir,
		HeartbeatInterval: envconf.Duration("ZENTHROS_HEARTBEAT_INTERVAL", 0),
		JobGrace:          envconf.Duration(containerhosts.EnvJobGrace, 0),
		TLS: tlsconfig.ClientConfig{
			CertFile:           os.Getenv("ZENTHROS_TLS_CERT"),
			KeyFile:            os.Getenv("ZENTHROS_TLS_KEY"),
			CAFile:             os.Getenv("ZENTHROS_TLS_CA"),
			ServerName:         os.Getenv("ZENTHROS_TLS_SERVER_NAME"),
			InsecureSkipVerify: os.Getenv("ZENTHROS_TLS_INSECURE") == "true",
		},
	}
	cfg.BackendType, err = backendTypeFor(mode, os.Getenv("ZENTHROS_BACKEND_TYPE"))
	return cfg, err
}

// backendTypeFor is the backend type the agent advertises: what its mode
// runs. ZENTHROS_BACKEND_TYPE may repeat it but not contradict it; an agent
// that ran jobs on Kubernetes while advertising "vm" would be scheduled as
// a machine.
func backendTypeFor(mode, declared string) (string, error) {
	var derived string
	switch mode {
	case ModeVM, "":
		derived = backend.TypeVM
	case ModeK8s:
		derived = backend.TypeK8s
	case ModeContainer:
		derived = backend.TypeContainer
	default:
		return "", fmt.Errorf("unknown %s %q (want %q, %q or %q)", EnvMode, mode, ModeVM, ModeK8s, ModeContainer)
	}
	if declared != "" && declared != derived {
		return "", fmt.Errorf("ZENTHROS_BACKEND_TYPE=%q contradicts %s=%q, which runs as backend type %q", declared, EnvMode, mode, derived)
	}
	return derived, nil
}

// EnvNetwork reads ZENTHROS_NETWORK. Unset means direct: every launcher
// names the network it set up (zenadm's unit, the agent chart, a join's
// environment), and tailscale, the machine's own Tailscale already up, is
// only a VM of a pool joined to a cluster.
func EnvNetwork() (string, error) {
	switch value := envconf.Or("ZENTHROS_NETWORK", agent.NetworkDirect); value {
	case agent.NetworkTailscale, agent.NetworkDirect, agent.NetworkTailscaleUserspace:
		return value, nil
	default:
		return "", fmt.Errorf("invalid ZENTHROS_NETWORK=%q: want %q, %q or %q", value,
			agent.NetworkTailscale, agent.NetworkDirect, agent.NetworkTailscaleUserspace)
	}
}
