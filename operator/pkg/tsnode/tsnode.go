// SPDX-License-Identifier: Apache-2.0

// Package tsnode puts a process on a tailnet without a TUN device, root or
// tailscaled: a userspace Tailscale node (tsnet) inside the process itself.
// It is how an agent in an unprivileged container reaches a controller that
// is only on the tailnet (ZENTHROS_NETWORK=tailscale-userspace,
// docs/design/container-agent.md). The node only dials out: nothing listens
// on it, so a job in the same container gains no tailnet address to reach.
package tsnode

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/net/dns/dnsmessage"
	"tailscale.com/ipn"
	"tailscale.com/ipn/ipnstate"
	"tailscale.com/logtail"
	"tailscale.com/tailcfg"
	"tailscale.com/tsnet"
	"tailscale.com/types/dnstype"
)

// Config is the node's identity and where it keeps its state.
type Config struct {
	// Dir holds the node's key and state. A restarted process with the same
	// Dir is the same node and needs no auth key. Required.
	Dir string
	// Store, when set, holds the node's key and state instead of Dir, which
	// keeps only what the node can lose: a pod's node keeps them in a
	// Kubernetes Secret, so a pod restarted or moved to another node is the
	// same node with no new key.
	Store ipn.StateStore
	// Hostname is the device name on the tailnet: the backend ID, so the
	// controller can find the device by name to remove it. Required.
	Hostname string
	// AuthKey joins a node that Dir does not hold yet. A one-time key is
	// enough: it is spent on the first join, and later starts use Dir.
	AuthKey string
	// ControlURL is the coordination server; empty is Tailscale's.
	ControlURL string
	// Logf receives the node's status lines (it is up, it needs a key).
	// Nil drops them.
	Logf func(format string, args ...any)
	// Peer is the address the process dials first (host or host:port, a
	// MagicDNS name or a tailnet IP): Up returns once the path to it works.
	// Empty skips that wait.
	Peer string
	// Ephemeral is for a node that lives one run, as a one-shot enrollment
	// does: it logs out when it stops and the tailnet deletes it. A
	// machine's agent is not: an ephemeral node stopped gracefully (a
	// systemctl restart, a reboot) could not come back without a new key.
	// The hub deletes a machine's device when it retires the machine.
	Ephemeral bool
}

// Node is a running userspace Tailscale node.
type Node struct {
	srv *tsnet.Server
}

// Up starts the node and waits until it is on the tailnet, and, with
// cfg.Peer and a saved state to start from, until the tunnel to that peer
// works.
func Up(ctx context.Context, cfg Config) (*Node, error) {
	if cfg.Dir == "" || cfg.Hostname == "" {
		return nil, errors.New("tsnode: a state directory and a hostname are required")
	}
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, fmt.Errorf("tsnode: state directory: %w", err)
	}
	if cfg.AuthKey == "" && !HasState(cfg.Dir) {
		return nil, fmt.Errorf("tsnode: %s holds no node and no auth key was given", cfg.Dir)
	}
	// The node's own logs stay here; nothing is uploaded to Tailscale.
	logtail.Disable()
	logf := cfg.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	// Read before the node writes its state: whether it starts from one.
	saved := savedState(cfg)
	srv := server(cfg, logf)
	if _, err := srv.Up(ctx); err != nil {
		_ = srv.Close()
		return nil, fmt.Errorf("tsnode: join the tailnet as %s: %w", cfg.Hostname, err)
	}
	if cfg.Peer != "" && saved {
		lc, err := srv.LocalClient()
		if err != nil {
			_ = srv.Close()
			return nil, fmt.Errorf("tsnode: %w", err)
		}
		reachPeer(ctx, lc, cfg.Peer, peerPingWait, peerDiscoWindow, peerReachLimit, logf)
	}
	return &Node{srv: srv}, nil
}

// savedState is whether the node starts from the state an earlier run left,
// in its Store or in Dir. Only such a node waits for its peer (reachPeer):
// its peer still answers the dead process's address. A new one has none,
// and its first dial goes out at once.
func savedState(cfg Config) bool {
	if cfg.Store != nil {
		_, err := cfg.Store.ReadState(ipn.CurrentProfileStateKey)
		return err == nil
	}
	return HasState(cfg.Dir)
}

// server is the tsnet node cfg describes.
func server(cfg Config, logf func(string, ...any)) *tsnet.Server {
	return &tsnet.Server{
		Dir:        cfg.Dir,
		Hostname:   cfg.Hostname,
		AuthKey:    cfg.AuthKey,
		ControlURL: cfg.ControlURL,
		Ephemeral:  cfg.Ephemeral,
		Store:      cfg.Store,
		UserLogf:   logf,
	}
}

const (
	// peerPingWait is how long one ping waits for its pong.
	peerPingWait = 500 * time.Millisecond
	// peerDiscoWindow is how long discovery pings go alone before the
	// tunnel's: a restarted node's peer answered them within about 2 s,
	// and a new node's in a pod may not answer them at all.
	peerDiscoWindow = 3 * time.Second
	// peerReachLimit bounds the pings: past it the first dial goes anyway,
	// and the caller's own retries carry it.
	peerReachLimit = 15 * time.Second
)

// localClient is what reachPeer uses of the node's LocalAPI.
type localClient interface {
	Status(ctx context.Context) (*ipnstate.Status, error)
	Ping(ctx context.Context, ip netip.Addr, pingtype tailcfg.PingType) (*ipnstate.PingResult, error)
	QueryDNS(ctx context.Context, name string, queryType string) ([]byte, []*dnstype.Resolver, error)
}

// reachPeer waits until the WireGuard path to peer carries a packet both
// ways, or limit: discovery pings until one is answered, or discoWindow
// passes, then pings through the tunnel (TSMP) until one is answered. A
// node is Running before the path works. Started from its saved state, the
// peer still answers the dead process's UDP address: a WireGuard handshake
// sent then is lost, WireGuard tries again only after 5 s, and an agent's
// first dial failed for 20 s (gRPC's connect timeout). The discovery pong
// says the peer has the node's new address, so the tunnel's first
// handshake, which its first ping starts, goes there; the tunnel's pong is
// the proof. A new node does not come here (savedState): its peer answered
// discovery at once, the tunnel's first ping then lost its handshake every
// time, 5 s, while the agent's own first dial went through (TS lab,
// 2026-12-09).
func reachPeer(ctx context.Context, lc localClient, peer string, wait, discoWindow, limit time.Duration, logf func(string, ...any)) {
	start := time.Now()
	deadline := start.Add(limit)
	kind := tailcfg.PingDisco
	// Where a slow start goes: when the discovery ping was answered, if it
	// was, and when the tunnel's.
	disco := "no discovery pong"
	for time.Now().Before(deadline) && ctx.Err() == nil {
		round := time.Now()
		if kind == tailcfg.PingDisco && round.Sub(start) >= discoWindow {
			kind = tailcfg.PingTSMP
		}
		ip, ok := peerIP(ctx, lc, peer)
		var err error
		if ok {
			pingCtx, cancel := context.WithTimeout(ctx, wait)
			_, err = lc.Ping(pingCtx, ip, kind)
			cancel()
		}
		switch {
		case ok && err == nil && kind == tailcfg.PingTSMP:
			logf("tsnode: %s answered through the tunnel after %s (%s)", peer, since(start), disco)
			return
		case ok && err == nil:
			disco = "discovery pong after " + since(start)
			kind = tailcfg.PingTSMP
			continue
		}
		// Not in the network map yet, or no pong: the round lasts wait.
		select {
		case <-ctx.Done():
		case <-time.After(time.Until(round.Add(wait))):
		}
	}
	logf("tsnode: %s did not answer through the tunnel within %s (%s); dialing it anyway", peer, limit, disco)
}

// since is how long ago start was, to the hundredth of a second.
func since(start time.Time) string { return time.Since(start).Round(10 * time.Millisecond).String() }

// peerIP is the tailnet address to ping for peer: peer itself when it is an
// IP, else the address of the peer whose MagicDNS name it is (names are
// case-insensitive), else, for a Tailscale Service, the address of the peer
// that carries it. A Service (a hub's Gateway, svc:zenthros-agent-gateway)
// is no peer: its name resolves to a virtual address in one of its hosts'
// AllowedIPs, and the dial's WireGuard tunnel is to that host.
func peerIP(ctx context.Context, lc localClient, peer string) (netip.Addr, bool) {
	host := peer
	if h, _, err := net.SplitHostPort(peer); err == nil {
		host = h
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip, true
	}
	st, err := lc.Status(ctx)
	if err != nil {
		return netip.Addr{}, false
	}
	host = strings.TrimSuffix(host, ".")
	for _, p := range st.Peer {
		if strings.EqualFold(strings.TrimSuffix(p.DNSName, "."), host) && len(p.TailscaleIPs) > 0 {
			return p.TailscaleIPs[0], true
		}
	}
	vip, ok := resolveA(ctx, lc, host)
	if !ok {
		return netip.Addr{}, false
	}
	for _, p := range st.Peer {
		if p.AllowedIPs != nil && len(p.TailscaleIPs) > 0 && slices.ContainsFunc(p.AllowedIPs.AsSlice(), func(prefix netip.Prefix) bool { return prefix.Contains(vip) }) {
			return p.TailscaleIPs[0], true
		}
	}
	return netip.Addr{}, false
}

// resolveA is host's first IPv4 address by the node's own resolver
// (MagicDNS, a Service's name included).
func resolveA(ctx context.Context, lc localClient, host string) (netip.Addr, bool) {
	raw, _, err := lc.QueryDNS(ctx, host, "A")
	if err != nil {
		return netip.Addr{}, false
	}
	var msg dnsmessage.Parser
	if _, err := msg.Start(raw); err != nil || msg.SkipAllQuestions() != nil {
		return netip.Addr{}, false
	}
	for {
		header, err := msg.AnswerHeader()
		if err != nil {
			return netip.Addr{}, false
		}
		if header.Type != dnsmessage.TypeA {
			if msg.SkipAnswer() != nil {
				return netip.Addr{}, false
			}
			continue
		}
		a, err := msg.AResource()
		if err != nil {
			return netip.Addr{}, false
		}
		return netip.AddrFrom4(a.A), true
	}
}

// HasState reports whether dir already holds a node, so a restart needs no
// auth key.
func HasState(dir string) bool {
	info, err := os.Stat(stateFile(dir))
	return err == nil && info.Size() > 0
}

// stateFile is where tsnet keeps the node (its FileStore).
func stateFile(dir string) string {
	return filepath.Join(dir, "tailscaled.state")
}

// Dial opens a TCP connection through the tailnet. addr may be a tailnet IP
// or a MagicDNS name.
func (n *Node) Dial(ctx context.Context, addr string) (net.Conn, error) {
	return n.srv.Dial(ctx, "tcp", addr)
}

// IPv4 is the node's tailnet address, or "".
func (n *Node) IPv4() string {
	ip4, _ := n.srv.TailscaleIPs()
	if !ip4.IsValid() {
		return ""
	}
	return ip4.String()
}

// Close stops the node. It does not log out: a restarted process with the
// same state directory is the same device, with no new key needed.
func (n *Node) Close() error {
	return n.srv.Close()
}
