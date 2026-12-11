// SPDX-License-Identifier: Apache-2.0

package daemon

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/takenking9879/zenthros-oss/operator/agent"
)

// The backend type follows from the mode; a configuration that says
// otherwise stops the agent at start rather than misrouting jobs.
func TestAgentRefusesModeTypeMismatch(t *testing.T) {
	for _, tc := range []struct{ mode, declared, want string }{
		{ModeVM, "", "vm"},
		{"", "", "vm"},
		{ModeK8s, "", "k8s"},
		{ModeK8s, "k8s", "k8s"},
		{ModeContainer, "", "container"},
		{ModeContainer, "container", "container"},
	} {
		got, err := backendTypeFor(tc.mode, tc.declared)
		if err != nil || got != tc.want {
			t.Fatalf("backendTypeFor(%q, %q) = %q, %v; want %q", tc.mode, tc.declared, got, err, tc.want)
		}
	}
	for _, tc := range []struct{ mode, declared string }{{ModeK8s, "vm"}, {ModeVM, "k8s"}, {ModeContainer, "vm"}, {ModeVM, "container"}, {"docker", ""}} {
		if _, err := backendTypeFor(tc.mode, tc.declared); err == nil {
			t.Fatalf("backendTypeFor(%q, %q) accepted a contradiction", tc.mode, tc.declared)
		}
	}
}

// The userspace mode is accepted; unset is direct in every mode, since every
// launcher names its network (zenadm's unit, the agent chart, a join's
// environment): no agent waits for a machine's Tailscale it was not told of.
// A network the agent does not know stops it, saying which.
func TestEnvNetworkAcceptsUserspaceTailnet(t *testing.T) {
	t.Setenv("ZENTHROS_NETWORK", agent.NetworkTailscaleUserspace)
	if got, err := EnvNetwork(); err != nil || got != agent.NetworkTailscaleUserspace {
		t.Fatalf("network = %q, %v", got, err)
	}
	t.Setenv("ZENTHROS_NETWORK", "")
	for _, mode := range []string{ModeVM, ModeK8s, ModeContainer} {
		t.Setenv(EnvMode, mode)
		if got, err := EnvNetwork(); err != nil || got != agent.NetworkDirect {
			t.Errorf("%s agent with no network: %q, %v; want direct", mode, got, err)
		}
	}
	t.Setenv("ZENTHROS_NETWORK", "wireguard")
	if _, err := EnvNetwork(); err == nil || !strings.Contains(err.Error(), "wireguard") {
		t.Errorf("an unknown network: %v", err)
	}
}

// Each agent names its mode's places; the environment, then a flag, say
// otherwise.
func TestConfigTakesTheModesDefaultsWhereNothingSaysOtherwise(t *testing.T) {
	for _, name := range []string{"ZENTHROS_REPORT_LISTEN", "ZENTHROS_REPORT_ENDPOINT", "ZENTHROS_PREEMPT_DIR", "ZENTHROS_REPORT_SPOOL",
		"ZENTHROS_SERVICE_DIR", "ZENTHROS_LOG_QUEUE_DIR", "ZENTHROS_OUTPUT_STATE_DIR", "ZENTHROS_AGENT_MAX_JOBS", "ZENTHROS_BACKEND_TYPE",
		"ZENTHROS_AGENT_MAX_LOG_BYTES_HOURLY", "ZENTHROS_NETWORK"} {
		t.Setenv(name, "")
	}
	d := Defaults{MaxJobs: 1, ReportListen: "/run/r.sock", ReportEndpoint: "unix:///run/r.sock", ReportSpool: "/s/r.sqlite",
		PreemptDir: "/run/p", ServiceDir: "/s/svc", LogQueueDir: "/s/q", OutputStateDir: "/s/o", CodeDir: "/s/c"}
	cfg, err := Config(ModeContainer, d, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := Defaults{MaxJobs: cfg.MaxJobs, ReportListen: cfg.ReportListen, ReportEndpoint: cfg.ReportEndpoint, ReportSpool: cfg.ReportSpoolPath,
		PreemptDir: cfg.PreemptDir, ServiceDir: cfg.ServiceDir, LogQueueDir: cfg.LogQueueDir, OutputStateDir: cfg.OutputStateDir, CodeDir: cfg.CodeDir}
	if got != d || cfg.BackendType != "container" || cfg.Network != agent.NetworkDirect {
		t.Fatalf("config = %+v, type %q, network %q; want the defaults %+v", got, cfg.BackendType, cfg.Network, d)
	}
	t.Setenv("ZENTHROS_REPORT_LISTEN", ":9445")
	t.Setenv("ZENTHROS_AGENT_MAX_JOBS", "4")
	cfg, err = Config(ModeContainer, d, []string{"-max-log-bytes-hourly", "1024"})
	if err != nil || cfg.ReportListen != ":9445" || cfg.MaxJobs != 4 || cfg.MaxLogBytesHourly != 1024 {
		t.Fatalf("listen %q, max jobs %d, log budget %d, %v: want the environment's and the flag's", cfg.ReportListen, cfg.MaxJobs, cfg.MaxLogBytesHourly, err)
	}
	t.Setenv("ZENTHROS_BACKEND_TYPE", "vm")
	if _, err := Config(ModeContainer, d, nil); err == nil {
		t.Fatal("a container agent advertised as a VM started")
	}
}

// The agent's log is JSON lines, as controller-runtime's production logger
// wrote them: what reads them reads the agent's own words. The harness
// tells an agent that stopped for a reason of its own from a host that
// stopped it by its last line, "level":"fatal" (test/cluster hostFault).
func TestTheLogIsWhatItsReadersRead(t *testing.T) {
	var out bytes.Buffer
	log := newLog(zapcore.AddSync(&out), zap.WithFatalHook(zapcore.WriteThenPanic))
	log.WithName("agent-main").Info("starting agent", "mode", "vm")
	log.V(1).Info("a detail nobody asked for")
	func() {
		defer func() { _ = recover() }()
		log.Fatal(errors.New("no route"), "the agent cannot reach its controller")
	}()
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines = %q, want the info line and the fatal one", lines)
	}
	var info, fatal map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &info); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &fatal); err != nil {
		t.Fatal(err)
	}
	if info["level"] != "info" || info["logger"] != "agent-main" || info["msg"] != "starting agent" || info["mode"] != "vm" {
		t.Errorf("info line = %v", info)
	}
	if ts, ok := info["ts"].(string); !ok {
		t.Errorf("ts = %v, want RFC 3339 text", info["ts"])
	} else if _, err := time.Parse(time.RFC3339, ts); err != nil {
		t.Errorf("ts = %q: %v", ts, err)
	}
	if _, caller := info["caller"]; caller {
		t.Errorf("info line carries a caller: %v", info)
	}
	if !strings.Contains(lines[1], `"level":"fatal"`) || fatal["msg"] != "the agent cannot reach its controller" || fatal["error"] != "no route" {
		t.Errorf("fatal line = %s", lines[1])
	}
}

// A refusal is final; a controller that does not answer yet is retried.
func TestEnrollRefusalIsFinal(t *testing.T) {
	for code, final := range map[codes.Code]bool{
		codes.Unauthenticated: true, codes.AlreadyExists: true, codes.PermissionDenied: true,
		codes.Unavailable: false, codes.DeadlineExceeded: false,
		// A check the controller could not make, and its rate limit, are
		// asked again (c4-B1); a token the hub does not know is final, as
		// fault.Retryable says for every client.
		codes.Internal: false, codes.ResourceExhausted: false, codes.NotFound: true,
	} {
		if got := enrollRefused(wrap(status.Error(code, "x"))); got != final {
			t.Errorf("%s: refused = %v, want %v", code, got, final)
		}
	}
}

func wrap(err error) error { return &wrapped{err} }

type wrapped struct{ err error }

func (w *wrapped) Error() string { return "enroll: " + w.err.Error() }
func (w *wrapped) Unwrap() error { return w.err }
