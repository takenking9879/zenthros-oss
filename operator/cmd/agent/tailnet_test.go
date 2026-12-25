// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/agent/daemon"
	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap"
	"github.com/takenking9879/zenthros-oss/operator/pkg/tlsconfig"
	"github.com/takenking9879/zenthros-oss/operator/pkg/tsnode"
)

// fakeNode records what goes through it and refuses every connection.
type fakeNode struct {
	mu     sync.Mutex
	events *[]string
	closed bool
}

func (n *fakeNode) Dial(_ context.Context, addr string) (net.Conn, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	*n.events = append(*n.events, "dial "+addr)
	return nil, errors.New("fake tailnet: no route")
}

func (n *fakeNode) Close() error { n.closed = true; return nil }

// A userspace tailnet container joins the tailnet first and enrolls through
// it: the enrollment dial reaches the node with the controller's name as
// written, unresolved, since a MagicDNS name resolves only on the tailnet.
// The node is named after the backend, keeps its state under the container's
// state directory, and takes the auth key out of the environment.
func TestUserspaceTailnetCarriesEnrollment(t *testing.T) {
	state := t.TempDir()
	t.Setenv("ZENTHROS_AGENT_MODE", daemon.ModeContainer)
	t.Setenv("ZENTHROS_STATE_DIR", state)
	t.Setenv("ZENTHROS_TAILSCALE_STATE_DIR", "")
	t.Setenv("ZENTHROS_JOIN_TOKEN", "abcdef.0123456789abcdef")
	t.Setenv("ZENTHROS_CA_CERT_HASH", "sha256:"+strings.Repeat("0", 64))
	t.Setenv("ZENTHROS_ENROLL_TIMEOUT", "1ms")
	t.Setenv(daemon.EnvTailscaleAuthKey, "tskey-auth-x")
	const controller = "zenthros-gw.tail0000.ts.net:9443"
	var events []string
	var got tsnode.Config
	node := &fakeNode{events: &events}
	up := func(_ context.Context, cfg tsnode.Config) (daemon.Node, error) {
		got = cfg
		events = append(events, "up")
		return node, nil
	}
	cfg := agent.Config{ControllerAddr: controller, BackendID: "fake-c-1", BackendType: "container",
		Network: agent.NetworkTailscaleUserspace}
	_, err := prepareToConnect(context.Background(), &cfg, up, logr.Discard())
	if err == nil {
		t.Fatal("enrollment through a node that routes nowhere succeeded")
	}
	if len(events) < 2 || events[0] != "up" || events[1] != "dial "+controller {
		t.Fatalf("events = %v, want the node up, then the enrollment dialing %s through it", events, controller)
	}
	if !node.closed {
		t.Error("a failed enrollment left the node running")
	}
	if got.Hostname != "fake-c-1" || got.AuthKey != "tskey-auth-x" || got.Dir != filepath.Join(state, "tailscale") || got.Peer != controller {
		t.Errorf("node config = %+v", got)
	}
	if _, set := os.LookupEnv(daemon.EnvTailscaleAuthKey); set {
		t.Error("the auth key is still in the agent's environment, for its jobs to inherit")
	}
}

// A container detached and attached again is another backend: what the last
// one left (its certificate, its tailnet node) goes before the new join's
// node comes up, and the agent enrolls. It kept both, and the hub refused it
// ("registered backend does not match client certificate identity") on every
// start, the new token never used. A start with the token its identity came
// from (the supervisor's next one, the container's, the same line pasted
// again) or with none (attach --resume) keeps them: that token and its node's
// key are one-time, spent already.
func TestAContainerAttachedAgainForgetsTheBackendItWas(t *testing.T) {
	const first, second = "aaaaaa.0123456789abcdef", "bbbbbb.0123456789abcdef"
	short := bootstrap.JoinToken(strings.Repeat("0", 64), second)
	for _, tc := range []struct {
		name, recorded, token string
		keeps                 bool
	}{
		{"another join", first, second, false},
		{"another join, short", first, short, false},
		{"the same join again", second, second, true},
		{"the same join again, short", second, short, true},
		{"no join: resumed", first, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := t.TempDir()
			for name, content := range map[string]string{"agent.crt": "old", "agent.key": "old", "ca.crt": "old",
				"tailscale/tailscaled.state": "old", "envs/py312/ok": "ok"} {
				path := filepath.Join(state, name)
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := bootstrap.WriteEnrolledToken(state, tc.recorded); err != nil {
				t.Fatal(err)
			}
			t.Setenv("ZENTHROS_AGENT_MODE", daemon.ModeContainer)
			t.Setenv("ZENTHROS_STATE_DIR", state)
			t.Setenv("ZENTHROS_TAILSCALE_STATE_DIR", "")
			t.Setenv("ZENTHROS_JOIN_TOKEN", tc.token)
			t.Setenv("ZENTHROS_CA_CERT_HASH", "sha256:"+strings.Repeat("0", 64))
			t.Setenv("ZENTHROS_ENROLL_TIMEOUT", "1ms")
			held := func(name string) bool { return exists(filepath.Join(state, name)) }
			var events []string
			up := func(context.Context, tsnode.Config) (daemon.Node, error) {
				for _, name := range []string{"agent.crt", "agent.key", "ca.crt", "tailscale/tailscaled.state"} {
					if held(name) != tc.keeps {
						t.Errorf("the node came up with %s kept %v, want %v", name, held(name), tc.keeps)
					}
				}
				return &fakeNode{events: &events}, nil
			}
			cfg := agent.Config{ControllerAddr: "gw:9443", BackendID: "ct-2", BackendType: "container",
				Network: agent.NetworkTailscaleUserspace}
			_, err := prepareToConnect(context.Background(), &cfg, up, logr.Discard())
			if tc.keeps {
				if err != nil || len(events) != 0 {
					t.Fatalf("err %v, events %v: want its certificate kept and nothing enrolled", err, events)
				}
			} else if err == nil || len(events) == 0 {
				t.Fatalf("err %v, events %v: want it to enroll with the new token", err, events)
			}
			if !held("envs/py312/ok") {
				t.Error("the container's environments went too")
			}
		})
	}
}

// The controller did not answer the new join in time, and the supervisor
// starts the agent again: its node, up already with a one-time key, stays.
func TestAContainerStillEnrollingKeepsItsNode(t *testing.T) {
	state := t.TempDir()
	t.Setenv("ZENTHROS_AGENT_MODE", daemon.ModeContainer)
	t.Setenv("ZENTHROS_STATE_DIR", state)
	t.Setenv("ZENTHROS_TAILSCALE_STATE_DIR", "")
	t.Setenv("ZENTHROS_JOIN_TOKEN", "abcdef.0123456789abcdef")
	t.Setenv("ZENTHROS_CA_CERT_HASH", "sha256:"+strings.Repeat("0", 64))
	t.Setenv("ZENTHROS_ENROLL_TIMEOUT", "1ms")
	var events []string
	starts := 0
	up := func(_ context.Context, node tsnode.Config) (daemon.Node, error) {
		saved := filepath.Join(node.Dir, "tailscaled.state")
		if starts++; starts > 1 && !exists(saved) {
			t.Error("the second start lost the node its one-time key joined")
		}
		if err := os.MkdirAll(node.Dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(saved, []byte("node"), 0o600); err != nil {
			t.Fatal(err)
		}
		return &fakeNode{events: &events}, nil
	}
	for range 2 {
		cfg := agent.Config{ControllerAddr: "gw:9443", BackendID: "ct-2", BackendType: "container",
			Network: agent.NetworkTailscaleUserspace}
		if _, err := prepareToConnect(context.Background(), &cfg, up, logr.Discard()); err == nil {
			t.Fatal("enrolled through a node that routes nowhere")
		}
	}
	if starts != 2 {
		t.Fatalf("%d starts, want 2", starts)
	}
}

// Without the tailnet mode no node starts and nothing is dialed through one.
func TestNoTailnetNodeUnlessAsked(t *testing.T) {
	t.Setenv("ZENTHROS_AGENT_MODE", daemon.ModeVM)
	up := func(context.Context, tsnode.Config) (daemon.Node, error) {
		t.Fatal("a node started for the direct network")
		return nil, nil
	}
	cfg := agent.Config{ControllerAddr: "gw:9443", BackendID: "b", Network: agent.NetworkDirect}
	node, err := prepareToConnect(context.Background(), &cfg, up, logr.Discard())
	if err != nil || node == nil || cfg.Dial != nil {
		t.Fatalf("node %v err %v dial set %v", node, err, cfg.Dial != nil)
	}
}

// The node is named after the backend; without a backend ID there is no
// name to give it, and the agent says so instead of joining as "agent".
func TestUserspaceTailnetNeedsABackendID(t *testing.T) {
	t.Setenv("ZENTHROS_AGENT_MODE", daemon.ModeVM)
	cfg := agent.Config{ControllerAddr: "gw:9443", Network: agent.NetworkTailscaleUserspace}
	_, err := prepareToConnect(context.Background(), &cfg, func(context.Context, tsnode.Config) (daemon.Node, error) {
		t.Fatal("joined without a name")
		return nil, nil
	}, logr.Discard())
	if err == nil || !strings.Contains(err.Error(), "ZENTHROS_BACKEND_ID") {
		t.Fatalf("err = %v", err)
	}
}

// vmPendingAgent is a machine's agent on its own node, with the enrollment
// zenadm join left it in stateDir.
func vmPendingAgent(t *testing.T, stateDir string, p bootstrap.PendingEnrollment) agent.Config {
	t.Helper()
	t.Setenv("ZENTHROS_AGENT_MODE", daemon.ModeVM)
	t.Setenv("ZENTHROS_TAILSCALE_STATE_DIR", filepath.Join(stateDir, "tailscale"))
	t.Setenv(daemon.EnvTailscaleAuthKey, "")
	t.Setenv("ZENTHROS_ENROLL_TIMEOUT", "1ms")
	if err := bootstrap.WritePending(stateDir, p); err != nil {
		t.Fatal(err)
	}
	return agent.Config{ControllerAddr: "zenthros-gw.tail0000.ts.net:9443,10.0.0.9:9443", BackendID: "fake-vm-1", BackendType: "vm",
		Network: agent.NetworkTailscaleUserspace,
		TLS: tlsconfig.ClientConfig{CertFile: filepath.Join(stateDir, "agent.crt"), KeyFile: filepath.Join(stateDir, "agent.key"),
			CAFile: filepath.Join(stateDir, "ca.crt"), ServerName: "zenthros-controller"}}
}

// A machine on its own node takes the node's key from the enrollment zenadm
// join left, brings the node up, then enrolls through it at the first
// address. Once the node is up the key is spent and leaves the file; a
// controller that did not answer in time leaves the rest of it, for the next
// start of the agent.
func TestAMachineEnrollsThroughItsNodeWithWhatZenadmLeft(t *testing.T) {
	state := t.TempDir()
	cfg := vmPendingAgent(t, state, bootstrap.PendingEnrollment{Token: "abcdef.0123456789abcdef",
		CACertHash: "sha256:" + strings.Repeat("0", 64), BackendType: "vm", TailscaleAuthKey: "tskey-auth-vm"})
	var events []string
	var got tsnode.Config
	node := &fakeNode{events: &events}
	up := func(_ context.Context, c tsnode.Config) (daemon.Node, error) {
		got = c
		events = append(events, "up")
		return node, nil
	}
	if _, err := prepareToConnect(context.Background(), &cfg, up, logr.Discard()); err == nil {
		t.Fatal("enrollment through a node that routes nowhere succeeded")
	}
	if len(events) < 2 || events[0] != "up" || events[1] != "dial zenthros-gw.tail0000.ts.net:9443" {
		t.Fatalf("events = %v, want the node up, then the enrollment dialing the first address through it", events)
	}
	if got.AuthKey != "tskey-auth-vm" || got.Hostname != "fake-vm-1" || got.Dir != filepath.Join(state, "tailscale") {
		t.Errorf("node config = %+v", got)
	}
	if !node.closed {
		t.Error("a failed enrollment left the node running")
	}
	left, ok, err := bootstrap.ReadPending(state)
	if err != nil || !ok {
		t.Fatalf("the enrollment is gone after a controller that did not answer (%v): the next start cannot enroll", err)
	}
	if left.TailscaleAuthKey != "" || left.Token == "" {
		t.Errorf("after the node came up the file holds key %q and token %q, want no key and the token", left.TailscaleAuthKey, left.Token)
	}
	if info, err := os.Stat(filepath.Join(state, bootstrap.PendingEnrollmentFile)); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("the enrollment's mode is %v (%v), want 0600", info.Mode().Perm(), err)
	}
}

// A machine already enrolled (its agent stopped before it deleted the
// enrollment) enrolls no second time: the leftover goes, nothing is dialed.
func TestAnEnrolledMachineDropsItsLeftoverEnrollment(t *testing.T) {
	state := t.TempDir()
	cfg := vmPendingAgent(t, state, bootstrap.PendingEnrollment{Token: "abcdef.0123456789abcdef", BackendType: "vm"})
	for _, name := range []string{"agent.crt", "agent.key", "ca.crt"} {
		if err := os.WriteFile(filepath.Join(state, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var events []string
	up := func(context.Context, tsnode.Config) (daemon.Node, error) {
		events = append(events, "up")
		return &fakeNode{events: &events}, nil
	}
	if _, err := prepareToConnect(context.Background(), &cfg, up, logr.Discard()); err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Errorf("events = %v, want only the node up", events)
	}
	if _, ok, _ := bootstrap.ReadPending(state); ok {
		t.Error("the leftover enrollment is still there")
	}
}

// A machine's node is where zenadm join forgets a previous backend's
// (bootstrap.ForgetIdentity): beside its credentials. A container keeps it
// in its state directory, and the environment may say otherwise.
func TestTheNodeKeepsItsStateBesideTheMachinesCredentials(t *testing.T) {
	cfg := &agent.Config{}
	cfg.TLS.CertFile = "/srv/zenthros/agent.crt"
	t.Setenv("ZENTHROS_AGENT_MODE", daemon.ModeVM)
	if got, want := tailnetStateDir(cfg), bootstrap.NodeStateDir("/srv/zenthros"); got != want {
		t.Errorf("a machine's node in %s, want %s", got, want)
	}
	t.Setenv("ZENTHROS_AGENT_MODE", daemon.ModeContainer)
	if got := tailnetStateDir(cfg); got != containerPath("tailscale") {
		t.Errorf("a container's node in %s, want %s", got, containerPath("tailscale"))
	}
	t.Setenv("ZENTHROS_TAILSCALE_STATE_DIR", "/elsewhere")
	if got := tailnetStateDir(cfg); got != "/elsewhere" {
		t.Errorf("with ZENTHROS_TAILSCALE_STATE_DIR the node in %s, want /elsewhere", got)
	}
}
