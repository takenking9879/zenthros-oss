// SPDX-License-Identifier: Apache-2.0

package tsnode

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"
	"tailscale.com/ipn"
	"tailscale.com/ipn/ipnstate"
	"tailscale.com/ipn/store/mem"
	"tailscale.com/tailcfg"
	"tailscale.com/types/dnstype"
	"tailscale.com/types/key"
	"tailscale.com/types/views"
)

// fakeLocal is a LocalAPI whose peer answers each kind of ping after some
// lost ones; its resolver knows the names in dns.
type fakeLocal struct {
	peers []*ipnstate.PeerStatus
	lost  map[tailcfg.PingType]int
	pings []string
	dns   map[string]netip.Addr
}

func (f *fakeLocal) QueryDNS(_ context.Context, name, queryType string) ([]byte, []*dnstype.Resolver, error) {
	ip, ok := f.dns[name]
	if !ok || queryType != "A" {
		return nil, nil, errors.New("NXDOMAIN")
	}
	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{Response: true})
	q := dnsmessage.MustNewName(name + ".")
	_ = b.StartQuestions()
	_ = b.Question(dnsmessage.Question{Name: q, Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET})
	_ = b.StartAnswers()
	_ = b.AResource(dnsmessage.ResourceHeader{Name: q, Class: dnsmessage.ClassINET}, dnsmessage.AResource{A: ip.As4()})
	raw, err := b.Finish()
	return raw, nil, err
}

func (f *fakeLocal) Status(context.Context) (*ipnstate.Status, error) {
	st := &ipnstate.Status{Peer: map[key.NodePublic]*ipnstate.PeerStatus{}}
	for _, p := range f.peers {
		st.Peer[key.NewNode().Public()] = p
	}
	return st, nil
}

func (f *fakeLocal) Ping(_ context.Context, ip netip.Addr, typ tailcfg.PingType) (*ipnstate.PingResult, error) {
	f.pings = append(f.pings, string(typ)+" "+ip.String())
	if f.lost[typ] > 0 {
		f.lost[typ]--
		return nil, errors.New("timeout")
	}
	return &ipnstate.PingResult{}, nil
}

var gateway = &ipnstate.PeerStatus{DNSName: "gw.tail0000.ts.net.", TailscaleIPs: []netip.Addr{netip.MustParseAddr("100.64.0.7")}}

// A node pings the peer it dials first, by its MagicDNS name and port:
// discovery pings until the peer answers one (it has the node's new
// address), then pings through the tunnel until one is answered. No tunnel
// ping goes before: its WireGuard handshake would go to the dead process's
// address, and WireGuard tries again only after 5 s.
func TestANodeTunnelsOnlyOnceThePeerHasItsAddress(t *testing.T) {
	lc := &fakeLocal{peers: []*ipnstate.PeerStatus{gateway}, lost: map[tailcfg.PingType]int{tailcfg.PingDisco: 2, tailcfg.PingTSMP: 1}}
	reachPeer(context.Background(), lc, "gw.tail0000.ts.net:9443", time.Millisecond, time.Minute, time.Minute, t.Logf)
	want := "disco 100.64.0.7, disco 100.64.0.7, disco 100.64.0.7, TSMP 100.64.0.7, TSMP 100.64.0.7"
	if got := strings.Join(lc.pings, ", "); got != want {
		t.Fatalf("pings = %s, want %s", got, want)
	}
}

// A discovery pong is no proof: a new node's peer answers it and still drops
// the node's first WireGuard handshake. The wait ends only on the tunnel's.
func TestADiscoveryPongAloneDoesNotEndTheWait(t *testing.T) {
	lc := &fakeLocal{peers: []*ipnstate.PeerStatus{gateway}, lost: map[tailcfg.PingType]int{tailcfg.PingTSMP: 3}}
	reachPeer(context.Background(), lc, "gw.tail0000.ts.net:9443", time.Millisecond, time.Minute, time.Minute, t.Logf)
	want := "disco 100.64.0.7, TSMP 100.64.0.7, TSMP 100.64.0.7, TSMP 100.64.0.7, TSMP 100.64.0.7"
	if got := strings.Join(lc.pings, ", "); got != want {
		t.Fatalf("pings = %s, want %s", got, want)
	}
}

// A peer that answers no discovery ping (a new node in a pod) gets the
// tunnel's after the window, and then only the tunnel's.
func TestAPeerSilentToDiscoveryIsTunneledAfterTheWindow(t *testing.T) {
	lc := &fakeLocal{peers: []*ipnstate.PeerStatus{gateway}, lost: map[tailcfg.PingType]int{tailcfg.PingDisco: 1 << 30, tailcfg.PingTSMP: 1}}
	reachPeer(context.Background(), lc, "gw.tail0000.ts.net:9443", time.Millisecond, 20*time.Millisecond, time.Minute, t.Logf)
	first := slices.Index(lc.pings, "TSMP 100.64.0.7")
	if first < 1 || len(lc.pings) != first+2 || slices.Contains(lc.pings[first:], "disco 100.64.0.7") {
		t.Fatalf("pings = %v, want discovery ones for the window, then two through the tunnel", lc.pings)
	}
}

// A hub's Gateway is a Tailscale Service: no peer has its name, which
// resolves to a virtual address one host carries. The pings go to that
// host, as the dial's tunnel does; with no host carrying it, none go.
func TestANodePingsTheHostOfAService(t *testing.T) {
	allowed := views.SliceOf([]netip.Prefix{netip.MustParsePrefix("100.64.0.8/32"), netip.MustParsePrefix("100.100.0.5/32")})
	host := &ipnstate.PeerStatus{DNSName: "hub-gw-0.tail0000.ts.net.", TailscaleIPs: []netip.Addr{netip.MustParseAddr("100.64.0.8")}, AllowedIPs: &allowed}
	lc := &fakeLocal{peers: []*ipnstate.PeerStatus{gateway, host}, dns: map[string]netip.Addr{"zenthros-agent-gateway.tail0000.ts.net": netip.MustParseAddr("100.100.0.5")}}
	reachPeer(context.Background(), lc, "zenthros-agent-gateway.tail0000.ts.net:443", time.Millisecond, time.Minute, time.Minute, t.Logf)
	if got := strings.Join(lc.pings, ", "); got != "disco 100.64.0.8, TSMP 100.64.0.8" {
		t.Fatalf("pings = %s, want one of each to the Service's host 100.64.0.8", got)
	}

	lc = &fakeLocal{peers: []*ipnstate.PeerStatus{gateway}, dns: map[string]netip.Addr{"zenthros-agent-gateway.tail0000.ts.net": netip.MustParseAddr("100.100.0.5")}}
	reachPeer(context.Background(), lc, "zenthros-agent-gateway.tail0000.ts.net:443", time.Millisecond, time.Millisecond, 10*time.Millisecond, t.Logf)
	if len(lc.pings) != 0 {
		t.Fatalf("pinged %v with no host of the Service in the map", lc.pings)
	}
}

// A MagicDNS name matches whatever its case.
func TestAPeerNameMatchesInAnyCase(t *testing.T) {
	lc := &fakeLocal{peers: []*ipnstate.PeerStatus{gateway}}
	reachPeer(context.Background(), lc, "GW.Tail0000.ts.net:9443", time.Millisecond, time.Minute, time.Minute, t.Logf)
	if got := strings.Join(lc.pings, ", "); got != "disco 100.64.0.7, TSMP 100.64.0.7" {
		t.Fatalf("pings = %s, want one of each to 100.64.0.7", got)
	}
}

// A peer given by its tailnet IP is pinged without a lookup.
func TestANodePingsAPeerGivenByIP(t *testing.T) {
	lc := &fakeLocal{}
	reachPeer(context.Background(), lc, "100.64.0.9:9443", time.Millisecond, time.Minute, time.Minute, t.Logf)
	if got := strings.Join(lc.pings, ", "); got != "disco 100.64.0.9, TSMP 100.64.0.9" {
		t.Fatalf("pings = %s, want one of each to 100.64.0.9", got)
	}
}

// A peer that never answers, or is not in the map, stops the pings at the
// limit: the first dial goes anyway, with the caller's own retries.
func TestANodeStopsPingingAtTheLimit(t *testing.T) {
	for name, lc := range map[string]*fakeLocal{
		"silent":     {peers: []*ipnstate.PeerStatus{gateway}, lost: map[tailcfg.PingType]int{tailcfg.PingDisco: 1 << 30, tailcfg.PingTSMP: 1 << 30}},
		"not in map": {},
	} {
		start := time.Now()
		reachPeer(context.Background(), lc, "gw.tail0000.ts.net:9443", time.Millisecond, 10*time.Millisecond, 50*time.Millisecond, t.Logf)
		if took := time.Since(start); took > 5*time.Second {
			t.Errorf("%s: reachPeer took %s, want it to stop near its 50ms limit", name, took)
		}
		if name == "not in map" && len(lc.pings) != 0 {
			t.Errorf("%s: pinged %v", name, lc.pings)
		}
	}
}

// A node given a store keeps its state there, not in its directory.
func TestANodeKeepsItsStateInTheStoreItIsGiven(t *testing.T) {
	store := new(mem.Store)
	if got := server(Config{Dir: t.TempDir(), Hostname: "k8s-1", Store: store}, t.Logf).Store; got != store {
		t.Fatalf("the node's store is %v, want the one given", got)
	}
}

// A machine's node outlives a graceful stop: only a node asked to be
// ephemeral is one (an ephemeral node logs out when it stops, and the
// tailnet deletes it).
func TestANodeIsEphemeralOnlyWhenAsked(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), Hostname: "vm-1"}
	if server(cfg, t.Logf).Ephemeral {
		t.Error("a machine's node is ephemeral: a systemctl restart would leave it off the tailnet")
	}
	cfg.Ephemeral = true
	if !server(cfg, t.Logf).Ephemeral {
		t.Error("a one-shot node asked to be ephemeral is not")
	}
}

// Only a node that starts from an earlier run's state waits for its peer
// before it returns: that peer still answers the dead process's address,
// and the first dial hung 20 s. A new node has no stale address to fix, and
// the wait cost every first start the 5 s WireGuard takes to send a lost
// first handshake again (TS lab, 2026-12-09). The state is the node's
// wherever it keeps it: its directory, or the Store it is given.
func TestOnlyANodeFromSavedStateWaitsForItsPeer(t *testing.T) {
	dir := t.TempDir()
	if savedState(Config{Dir: dir}) {
		t.Fatal("a new node's empty directory reads as saved state")
	}
	if err := os.WriteFile(filepath.Join(dir, "tailscaled.state"), []byte(`{"_current-profile":"cHJvZmlsZQ=="}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if !savedState(Config{Dir: dir}) {
		t.Fatal("a node whose directory holds its state does not read as restarted")
	}
	store := new(mem.Store)
	if savedState(Config{Dir: dir, Store: store}) {
		t.Fatal("a node with an empty Store reads as saved state (its directory is not where its state is)")
	}
	if err := store.WriteState(ipn.CurrentProfileStateKey, []byte("profile")); err != nil {
		t.Fatal(err)
	}
	if !savedState(Config{Dir: t.TempDir(), Store: store}) {
		t.Fatal("a node whose Store holds its state does not read as restarted")
	}
}
