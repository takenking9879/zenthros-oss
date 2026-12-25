// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
)

const (
	hubAddr     = "hub.test:9443"
	replicaAddr = "100.64.0.7:9443"
)

// replicaGateway is one Gateway replica: it says the own address it was
// given, admits every agent, and counts the sessions and LogChannels that
// reached it.
type replicaGateway struct {
	agentpb.UnimplementedAgentServer
	own string

	mu       sync.Mutex
	asked    int
	sessions int
	logs     int
}

func (g *replicaGateway) count(n *int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	*n++
}

func (g *replicaGateway) seen() (asked, sessions, logs int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.asked, g.sessions, g.logs
}

func (g *replicaGateway) Replica(context.Context, *agentpb.ReplicaRequest) (*agentpb.ReplicaResponse, error) {
	g.count(&g.asked)
	return &agentpb.ReplicaResponse{Addr: g.own}, nil
}

func (g *replicaGateway) Register(stream agentpb.Agent_RegisterServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	g.count(&g.sessions)
	if err := stream.Send(&agentpb.RegisterResponse{Accepted: true}); err != nil {
		return err
	}
	for {
		if _, err := stream.Recv(); err != nil {
			return err
		}
	}
}

func (g *replicaGateway) LogChannel(stream agentpb.Agent_LogChannelServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	g.count(&g.logs)
	<-stream.Context().Done()
	return nil
}

// replicaHub is a hub of two replicas, each on its own listener, and the
// agent's network: hubAddr reaches the entry, replicaAddr the other replica
// (unless cut). Both answer with the hub's certificate, which names the
// hub's address alone.
type replicaHub struct {
	entry, replica *replicaGateway
	tls            *tls.Config

	mu     sync.Mutex
	dialed []string
	cut    bool
}

func newReplicaHub(t *testing.T, entryOwn string) *replicaHub {
	t.Helper()
	ca := testutil.NewCA(t, "hub-ca")
	leaf := ca.Issue(t, testutil.Leaf{CommonName: "hub", DNSNames: []string{"hub.test"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
	h := &replicaHub{
		entry:   &replicaGateway{own: entryOwn},
		replica: &replicaGateway{own: replicaAddr},
		tls:     &tls.Config{RootCAs: ca.Pool(), MinVersion: tls.VersionTLS13},
	}
	h.serve(t, h.entry, leaf.TLS(), hubAddr)
	h.serve(t, h.replica, leaf.TLS(), replicaAddr)
	return h
}

var replicaListeners sync.Map // the hub's address in a test -> its listener's

func (h *replicaHub) serve(t *testing.T, g *replicaGateway, cert tls.Certificate, addr string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})))
	agentpb.RegisterAgentServer(gs, g)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	replicaListeners.Store(t.Name()+" "+addr, lis.Addr().String())
	t.Cleanup(func() { replicaListeners.Delete(t.Name() + " " + addr) })
}

func (h *replicaHub) dialer(t *testing.T) func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, addr string) (net.Conn, error) {
		h.mu.Lock()
		h.dialed = append(h.dialed, addr)
		cut := h.cut && addr == replicaAddr
		h.mu.Unlock()
		real, ok := replicaListeners.Load(t.Name() + " " + addr)
		if !ok || cut {
			return nil, fmt.Errorf("no route to %s", addr)
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", real.(string))
	}
}

// agent is on the tailnet by a node of its own, as Dial says: with the network
// unset it waits 30 s for a kernel tailnet interface, and these tests passed
// only on a computer that has one.
func (h *replicaHub) agent(t *testing.T) *Agent {
	return NewWithExecutor(Config{BackendID: "vm-1", BackendType: "vm", Network: NetworkTailscaleUserspace, ControllerAddr: hubAddr, Dial: h.dialer(t)},
		&scriptedLogExecutor{}, logr.Discard())
}

// The hub's address only lets an agent in: it asks there which replica
// answers, and its session and its LogChannel go to that replica's own
// address. On a tailnet the hub's address is a Service that one replica's
// sidecar hosts, and every session passed through it: all of them ended when
// that replica restarted (MS-A2 hub, 2026-12-11), and the LogChannel, a
// second connection, was refused by the other replica half the times. The
// replica answers with the hub's certificate, so the agent checks the hub's
// name there, not the replica's address.
func TestTheSessionGoesToTheReplicasOwnAddress(t *testing.T) {
	hub := newReplicaHub(t, replicaAddr)
	a := hub.agent(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- a.serveOnce(ctx, hub.tls) }()

	eventually(t, "the session on the replica", func() bool { _, sessions, _ := hub.replica.seen(); return sessions == 1 })
	go func() { _ = a.serveLogChannelOnce(ctx, hub.tls) }()
	eventually(t, "the LogChannel on the replica", func() bool { _, _, logs := hub.replica.seen(); return logs == 1 })

	if asked, sessions, logs := hub.entry.seen(); asked != 1 || sessions != 0 || logs != 0 {
		t.Fatalf("the hub's address was asked %d times and held %d sessions and %d LogChannels; want only the one ask", asked, sessions, logs)
	}
	if asked, _, _ := hub.replica.seen(); asked != 0 {
		t.Fatalf("the replica was asked for its address %d times at its own address", asked)
	}
	cancel()
	<-served
}

// A replica with no address of its own (a hub behind a load balancer) keeps
// the session where the agent asked, on the connection it asked on.
func TestTheSessionStaysOnTheHubsAddressWithoutAReplicaAddress(t *testing.T) {
	hub := newReplicaHub(t, "")
	a := hub.agent(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- a.serveOnce(ctx, hub.tls) }()

	eventually(t, "the session on the hub's address", func() bool { _, sessions, _ := hub.entry.seen(); return sessions == 1 })
	hub.mu.Lock()
	dialed := append([]string(nil), hub.dialed...)
	hub.mu.Unlock()
	if len(dialed) != 1 || dialed[0] != hubAddr {
		t.Fatalf("connections dialed %v, want the one to %s the ask and the session share", dialed, hubAddr)
	}
	go func() { _ = a.serveLogChannelOnce(ctx, hub.tls) }()
	eventually(t, "the LogChannel on the hub's address", func() bool { _, _, logs := hub.entry.seen(); return logs == 1 })
	if _, sessions, logs := hub.replica.seen(); sessions != 0 || logs != 0 {
		t.Fatalf("the other replica held %d sessions and %d LogChannels", sessions, logs)
	}
	cancel()
	<-served
}

// A machine that reaches the hub's address and not its replica says which
// replica and what its network lacks, and its next connection asks the hub
// again: the answer is of one connection, never kept.
func TestAReplicaOutOfReachIsNamedAndAskedForAgain(t *testing.T) {
	hub := newReplicaHub(t, replicaAddr)
	hub.cut = true
	a := hub.agent(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	err := a.serveOnce(ctx, hub.tls)
	if err == nil || !strings.Contains(err.Error(), "on the hub's replica "+replicaAddr) || !strings.Contains(err.Error(), "must reach every replica") {
		t.Fatalf("serveOnce = %v, want the replica named and what the network must allow", err)
	}

	hub.mu.Lock()
	hub.cut = false
	hub.mu.Unlock()
	served := make(chan error, 1)
	go func() { served <- a.serveOnce(ctx, hub.tls) }()
	eventually(t, "the session on the replica once it is in reach", func() bool { _, sessions, _ := hub.replica.seen(); return sessions == 1 })
	if asked, _, _ := hub.entry.seen(); asked != 2 {
		t.Fatalf("the hub's address was asked %d times over two connections, want 2", asked)
	}
	cancel()
	<-served
}
