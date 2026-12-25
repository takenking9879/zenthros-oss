// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/agent/daemon"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap"
	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap/agentsecret"
	"github.com/takenking9879/zenthros-oss/operator/pkg/tsnode"
)

// clusterEnrollEnv is what the agent chart's enrollment Job sets on a
// cluster that reaches the hub over its tailnet.
func clusterEnrollEnv(t *testing.T) client.ObjectKey {
	t.Helper()
	t.Setenv("ZENTHROS_BACKEND_ID", "k8s-1a2b3c4d")
	t.Setenv("ZENTHROS_CONTROLLER_ADDR", "zenthros-gw.tail0000.ts.net:9443,10.0.0.9:9443")
	t.Setenv("ZENTHROS_JOIN_TOKEN", "abcdef.0123456789abcdef")
	t.Setenv("ZENTHROS_CA_CERT_HASH", "sha256:"+strings.Repeat("0", 64))
	t.Setenv("ZENTHROS_ENROLL_TIMEOUT", "1ms")
	t.Setenv("ZENTHROS_PROVIDER_IDENTITY", "")
	t.Setenv("ZENTHROS_NETWORK", agent.NetworkTailscaleUserspace)
	t.Setenv(daemon.EnvTailscaleAuthKey, "tskey-auth-enroll")
	t.Setenv(agentsecret.EnvNamespace, "zenthros-k8s-1a2b3c4d")
	t.Setenv(agentsecret.EnvTLSSecret, "zenthros-agent-tls")
	return client.ObjectKey{Namespace: "zenthros-k8s-1a2b3c4d", Name: "zenthros-agent-tls"}
}

// The enrollment Job joins the tailnet with a node of its own: ephemeral,
// named <backend>-enroll beside the agent's <backend>, on the Job's own key,
// which leaves the environment. It enrolls through that node at the first
// address, and the node stops when the Job ends. An enrollment that did not
// go through writes no Secret: the agent's Deployment keeps waiting, and the
// Job's next try enrolls.
func TestAClusterEnrollsThroughANodeOfItsOwn(t *testing.T) {
	secret := clusterEnrollEnv(t)
	c := fake.NewClientBuilder().WithScheme(testutil.Scheme(t, clientgoscheme.AddToScheme)).Build()
	var events []string
	var got tsnode.Config
	node := &fakeNode{events: &events}
	up := func(_ context.Context, cfg tsnode.Config) (daemon.Node, error) {
		got = cfg
		events = append(events, "up")
		return node, nil
	}
	if err := enrollCluster(context.Background(), up, c, logr.Discard()); err == nil {
		t.Fatal("enrollment through a node that routes nowhere succeeded")
	}
	if len(events) < 2 || events[0] != "up" || events[1] != "dial zenthros-gw.tail0000.ts.net:9443" {
		t.Fatalf("events = %v, want the node up, then the enrollment dialing the first address through it", events)
	}
	if !got.Ephemeral || got.Hostname != "k8s-1a2b3c4d-enroll" || got.AuthKey != "tskey-auth-enroll" || got.Peer != "zenthros-gw.tail0000.ts.net:9443" {
		t.Errorf("node config = %+v, want ephemeral, k8s-1a2b3c4d-enroll, the Job's key, the first address as its peer", got)
	}
	if !node.closed {
		t.Error("the Job's node is still running after the Job's enrollment ended")
	}
	if _, set := os.LookupEnv(daemon.EnvTailscaleAuthKey); set {
		t.Error("the Job's key is still in its environment")
	}
	if err := c.Get(context.Background(), secret, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Errorf("a failed enrollment wrote the agent's TLS Secret (%v)", err)
	}
}

// A cluster whose agent Secret holds live credentials is enrolled: the Job
// run again (a Helm upgrade) joins no node, so it spends no key.
func TestAnEnrolledClusterJoinsNoNode(t *testing.T) {
	key := clusterEnrollEnv(t)
	cert := testutil.NewCA(t, "zenthros-ca").Issue(t, testutil.Leaf{CommonName: "k8s-1a2b3c4d", NotAfter: time.Now().Add(time.Hour)}).CertPEM
	c := fake.NewClientBuilder().WithScheme(testutil.Scheme(t, clientgoscheme.AddToScheme)).WithObjects(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
		Data:       map[string][]byte{"agent.crt": cert, "agent.key": []byte("key"), "ca.crt": []byte("ca")},
	}).Build()
	up := func(context.Context, tsnode.Config) (daemon.Node, error) {
		t.Fatal("an enrolled cluster joined a node")
		return nil, nil
	}
	if err := enrollCluster(context.Background(), up, c, logr.Discard()); err != nil {
		t.Fatal(err)
	}
}

// enrollHub answers Enroll as the hub's Gateway does: a certificate the
// test CA signed for the backend, and the CA.
type enrollHub struct {
	agentpb.UnimplementedAgentServer
	ca      *testutil.CA
	t       *testing.T
	backend chan string
}

func (h *enrollHub) Enroll(_ context.Context, req *agentpb.EnrollRequest) (*agentpb.EnrollResponse, error) {
	h.backend <- req.GetBackendId() + " " + req.GetBackendType() + " " + req.GetToken()
	leaf := h.ca.Issue(h.t, testutil.Leaf{CommonName: req.GetBackendId(), NotAfter: time.Now().Add(time.Hour)})
	return &agentpb.EnrollResponse{ClientCert: leaf.CertPEM, CaCert: h.ca.CertPEM}, nil
}

// serveEnrollHub serves Enroll over TLS on 127.0.0.1, with a leaf of ca and
// ca after it, as the Gateway presents them.
func serveEnrollHub(t *testing.T, ca *testutil.CA) (string, *enrollHub) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	leaf := ca.Issue(t, testutil.Leaf{CommonName: "zenthros-controller", DNSNames: []string{"zenthros-controller"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
	hub := &enrollHub{ca: ca, t: t, backend: make(chan string, 1)}
	g := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{leaf.Cert.Raw, ca.Cert.Raw}, PrivateKey: leaf.Key}}})))
	agentpb.RegisterAgentServer(g, hub)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	return lis.Addr().String(), hub
}

// closedAddr is an address on this host nothing listens on.
func closedAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

// A cluster that reaches the hub directly enrolls with the same Job, the
// cluster agent's, as one on the tailnet, and with no node: zenadm no longer
// enrolls clusters. It keeps what zenadm did: the hub's address list tried
// in order, so a network that lets only 443 out enrolls at the second
// address. Then the agent's TLS Secret holds what the hub signed.
func TestADirectClusterEnrollsAtTheFirstAddressThatAnswers(t *testing.T) {
	key := clusterEnrollEnv(t)
	ca := testutil.NewCA(t, "zenthros-ca")
	pin, err := bootstrap.CAPinFromPEM(ca.CertPEM)
	if err != nil {
		t.Fatal(err)
	}
	addr, hub := serveEnrollHub(t, ca)
	t.Setenv("ZENTHROS_NETWORK", agent.NetworkDirect)
	t.Setenv(daemon.EnvTailscaleAuthKey, "")
	t.Setenv("ZENTHROS_CONTROLLER_ADDR", closedAddr(t)+","+addr)
	t.Setenv("ZENTHROS_TLS_SERVER_NAME", "zenthros-controller")
	t.Setenv("ZENTHROS_CA_CERT_HASH", pin)
	t.Setenv("ZENTHROS_ENROLL_TIMEOUT", "20s")
	c := fake.NewClientBuilder().WithScheme(testutil.Scheme(t, clientgoscheme.AddToScheme)).Build()
	up := func(context.Context, tsnode.Config) (daemon.Node, error) {
		t.Fatal("a direct cluster joined a tailnet node")
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := enrollCluster(ctx, up, c, logr.Discard()); err != nil {
		t.Fatal(err)
	}
	if got := <-hub.backend; got != "k8s-1a2b3c4d k8s abcdef.0123456789abcdef" {
		t.Errorf("the hub enrolled %q, want backend k8s-1a2b3c4d of type k8s with the Job's token", got)
	}
	ready, err := agentsecret.Ready(ctx, c)
	if err != nil || !ready {
		var secret corev1.Secret
		_ = c.Get(ctx, key, &secret)
		t.Fatalf("the agent's TLS Secret is not ready after the enrollment (%v): %v", err, secret.Data)
	}
}
