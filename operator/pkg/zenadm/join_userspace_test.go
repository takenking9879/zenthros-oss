// SPDX-License-Identifier: Apache-2.0

package zenadm

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap"
)

// A machine whose agent reaches the hub through its own tailnet node: zenadm
// enrolls nothing and runs no Tailscale of the machine. It leaves the agent
// the token, the pin and the node's key in a file only root reads, then
// starts the agent and waits until it is connected; the unit tells the agent
// to use its own node.
func TestAJoinThroughTheAgentsNodeLeavesTheEnrollmentToTheAgent(t *testing.T) {
	j := newShortJoin(t, 1)
	j.p.Token, j.p.CACertHash, j.p.BackendID = "abcdef.0123456789abcdef", shortPin, "vm-userspace-1"
	j.p.Network, j.p.TSAuthKey = NetworkTailscaleUserspace, "tskey-auth-1"
	deploy := deployUnit
	deployUnit = func(p JoinParams) error {
		pending, ok, err := bootstrap.ReadPending(p.StateDir)
		if err != nil || !ok {
			t.Errorf("the agent started before its enrollment was written (%v)", err)
		}
		if pending.Token != "abcdef.0123456789abcdef" || pending.CACertHash != shortPin || pending.TailscaleAuthKey != "tskey-auth-1" || pending.BackendType != "vm" {
			t.Errorf("enrollment left = %+v", pending)
		}
		if info, err := os.Stat(filepath.Join(p.StateDir, bootstrap.PendingEnrollmentFile)); err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("the enrollment's mode is %v (%v), want 0600", info.Mode().Perm(), err)
		}
		j.step("deploy")
		j.deployed = p
		return nil
	}
	t.Cleanup(func() { deployUnit = deploy })
	// The machine's Tailscale is never run: a tailscale, or a sudo, on PATH
	// notes any call.
	bin := t.TempDir()
	ran := filepath.Join(bin, "ran")
	for _, name := range []string{"tailscale", "sudo"} {
		if err := testutil.WriteExecutable(filepath.Join(bin, name), []byte("#!/bin/sh\necho \"$0 $*\" >> '"+ran+"'\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err := Join(context.Background(), j.p, logr.Discard()); err != nil {
		t.Fatalf("Join: %v", err)
	}
	if calls, err := os.ReadFile(ran); err == nil {
		t.Errorf("the join ran the machine's commands:\n%s", calls)
	}
	if got := strings.Join(j.steps, " → "); got != "deploy → connected" {
		t.Fatalf("steps %s, want deploy → connected: zenadm enrolls nothing itself", got)
	}
	unit := renderAgentUnit(j.deployed, "/usr/local/bin/zenthros-agent")
	if !strings.Contains(unit, "Environment=ZENTHROS_NETWORK="+NetworkTailscaleUserspace+"\n") {
		t.Errorf("the unit does not put the agent on its own node:\n%s", unit)
	}
	if strings.Contains(unit, "tskey-") {
		t.Errorf("the unit holds the node's key:\n%s", unit)
	}
}

// Its node is named after the backend: without a backend or the node's key,
// it says so first.
func TestAJoinThroughTheAgentsNodeNeedsItsName(t *testing.T) {
	base := JoinParams{ControllerAddr: "gw.tail0000.ts.net:9443", Token: "abcdef.0123456789abcdef", CACertHash: shortPin,
		BackendID: "vm-1", Network: NetworkTailscaleUserspace, TSAuthKey: "tskey-auth-1"}
	if err := base.Validate(); err != nil {
		t.Fatalf("a complete join: %v", err)
	}
	for name, change := range map[string]func(*JoinParams){
		"no backend": func(p *JoinParams) { p.BackendID = "" },
	} {
		p := base
		change(&p)
		if err := p.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	p := base
	p.TSAuthKey, p.StateDir = "", t.TempDir()
	if err := Join(context.Background(), p, logr.Discard()); err == nil || !strings.Contains(err.Error(), "--ts-authkey") {
		t.Errorf("no key on a machine not enrolled: %v", err)
	}
}

// TestANewLineOfTheSameHubIsANewMachine, through the agent's node. Its agent
// enrolls only a machine with no credentials, so a new line forgets the old
// backend, its credentials and its node, before it leaves the enrollment: a
// VM detached and attached again kept the detached backend and was refused
// (found by the plan's review). The same line again, pasted or run by a
// machine's start script at each boot (GCP's runs again), keeps both and only
// starts the agent: its token and key are spent.
func TestAJoinThroughTheAgentsNodeIsTheLinesMachine(t *testing.T) {
	ca := certFor(t, "hub-ca")
	pin, err := bootstrap.CAPinFromPEM(ca)
	if err != nil {
		t.Fatal(err)
	}
	type seen struct{ credentials, node, pending bool }
	for _, c := range []struct {
		name, token, backend string
		short                bool
		want                 seen
	}{
		{"a new line", "ghijkl.0123456789abcdef", "vm-new", true, seen{pending: true}},
		{"the same line pasted again", "abcdef.0123456789abcdef", "vm-old", true, seen{credentials: true, node: true}},
		{"the start script at boot", "abcdef.0123456789abcdef", "vm-old", false, seen{credentials: true, node: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			j := newShortJoin(t, 0)
			dir := j.p.StateDir
			// The machine an earlier line of this hub enrolled, its node beside it.
			cred := &bootstrap.Credential{ClientCertPEM: certFor(t, "vm-old"), ClientKeyPEM: []byte("key"), CACertPEM: ca}
			if err := cred.Write(dir); err != nil {
				t.Fatal(err)
			}
			if err := bootstrap.WriteEnrolledToken(dir, "abcdef.0123456789abcdef"); err != nil {
				t.Fatal(err)
			}
			node := bootstrap.NodeStateDir(dir)
			if err := os.MkdirAll(node, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(node, "tailscaled.state"), []byte("{}"), 0o600); err != nil {
				t.Fatal(err)
			}
			j.p.Network, j.p.BackendID, j.p.TSAuthKey = NetworkTailscaleUserspace, c.backend, "tskey-auth-1"
			if c.short {
				j.p.Token = bootstrap.JoinToken(pin, c.token)
			} else {
				j.p.Token, j.p.CACertHash = c.token, pin
			}
			var got seen
			deployUnit = func(p JoinParams) error {
				_, err := os.Stat(filepath.Join(dir, "agent.crt"))
				got.credentials = err == nil
				_, err = os.Stat(node)
				got.node = err == nil
				pending, ok, err := bootstrap.ReadPending(dir)
				got.pending = ok && err == nil && pending.Token == c.token && pending.TailscaleAuthKey == "tskey-auth-1"
				j.step("deploy")
				return nil
			}
			if err := Join(context.Background(), j.p, logr.Discard()); err != nil {
				t.Fatalf("Join: %v", err)
			}
			if got != c.want {
				t.Fatalf("when the agent started: %+v, want %+v (steps %v)", got, c.want, j.steps)
			}
		})
	}
}

// The same line run again while the agent still enrolls with it (pasted
// again, or the start script run again by a reboot) keeps the agent's node
// and its pending enrollment: the line's key is spent, and a node forgotten
// then could never join again.
func TestAJoinAgainWhileTheAgentEnrollsKeepsItsNode(t *testing.T) {
	ca := certFor(t, "hub-ca")
	pin, err := bootstrap.CAPinFromPEM(ca)
	if err != nil {
		t.Fatal(err)
	}
	const token = "abcdef.0123456789abcdef"
	for _, short := range []bool{true, false} {
		j := newShortJoin(t, 0)
		dir := j.p.StateDir
		node := bootstrap.NodeStateDir(dir)
		if err := os.MkdirAll(node, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(node, "tailscaled.state"), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		// The node is up, its key dropped; the enrollment waits for the hub.
		if err := bootstrap.WritePending(dir, bootstrap.PendingEnrollment{Token: token, CACertHash: pin, BackendType: "vm"}); err != nil {
			t.Fatal(err)
		}
		j.p.Network, j.p.BackendID, j.p.TSAuthKey = NetworkTailscaleUserspace, "vm-1", "tskey-auth-1"
		if short {
			j.p.Token = bootstrap.JoinToken(pin, token)
		} else {
			j.p.Token, j.p.CACertHash = token, pin
		}
		var nodeKept, pendingKept bool
		deployUnit = func(p JoinParams) error {
			_, err := os.Stat(filepath.Join(node, "tailscaled.state"))
			nodeKept = err == nil
			pending, ok, err := bootstrap.ReadPending(dir)
			pendingKept = ok && err == nil && pending.Token == token && pending.TailscaleAuthKey == ""
			return nil
		}
		if err := Join(context.Background(), j.p, logr.Discard()); err != nil {
			t.Fatalf("short %v: Join: %v", short, err)
		}
		if !nodeKept || !pendingKept {
			t.Fatalf("short %v: when the agent started, node kept %v, pending enrollment kept %v; want both", short, nodeKept, pendingKept)
		}
	}
}
