// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	"tailscale.com/ipn"
	"tailscale.com/ipn/store/mem"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/agent/daemon"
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

// A cluster agent keeps its node in the Secret the chart names
// (ZENTHROS_TAILSCALE_STATE_SECRET), not in the pod's disk: a pod restarted
// or moved to another node comes back as the same node, with no new key.
func TestAClusterAgentKeepsItsNodeInTheSecretItIsGiven(t *testing.T) {
	t.Setenv("ZENTHROS_TAILSCALE_STATE_DIR", t.TempDir())
	t.Setenv(daemon.EnvTailscaleAuthKey, "tskey-auth-agent")
	t.Setenv(EnvTailscaleStateSecret, "zenthros-agent-tailscale")
	want := new(mem.Store)
	var named string
	restore := newSecretStore
	newSecretStore = func(_ func(string, ...any), name string) (ipn.StateStore, error) {
		named = name
		return want, nil
	}
	t.Cleanup(func() { newSecretStore = restore })
	var got tsnode.Config
	up := func(_ context.Context, cfg tsnode.Config) (daemon.Node, error) {
		got = cfg
		return &fakeNode{events: new([]string)}, nil
	}
	cfg := agent.Config{ControllerAddr: "zenthros-gw.tail0000.ts.net:9443", BackendID: "k8s-1a2b3c4d", BackendType: "k8s",
		Network: agent.NetworkTailscaleUserspace}
	if _, err := joinTailnet(context.Background(), &cfg, up, logr.Discard()); err != nil {
		t.Fatal(err)
	}
	if named != "zenthros-agent-tailscale" || got.Store != want || got.AuthKey != "tskey-auth-agent" {
		t.Errorf("the node's store is %v from Secret %q, want the Secret store of zenthros-agent-tailscale", got.Store, named)
	}
	if cfg.Dial == nil {
		t.Error("the controller is not reached through the node")
	}
}

// A cluster that reaches the hub directly starts no node.
func TestADirectClusterAgentStartsNoNode(t *testing.T) {
	up := func(context.Context, tsnode.Config) (daemon.Node, error) {
		t.Fatal("a node started for the direct network")
		return nil, nil
	}
	cfg := agent.Config{ControllerAddr: "gw:9443", BackendID: "k8s-1", Network: agent.NetworkDirect}
	if node, err := joinTailnet(context.Background(), &cfg, up, logr.Discard()); err != nil || node == nil || cfg.Dial != nil {
		t.Fatalf("node %v err %v dial set %v", node, err, cfg.Dial != nil)
	}
}
