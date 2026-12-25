// SPDX-License-Identifier: Apache-2.0

package daemon

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"

	"github.com/go-logr/logr"
	"tailscale.com/ipn"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/internal/envconf"
	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap"
	"github.com/takenking9879/zenthros-oss/operator/pkg/tsnode"
)

// EnvTailscaleAuthKey joins a userspace tailnet node the first time; the
// agent drops it from its environment once read, so no job inherits it.
const EnvTailscaleAuthKey = "ZENTHROS_TAILSCALE_AUTHKEY"

// Node is what the agent uses of a running tailnet node.
type Node interface {
	Dial(ctx context.Context, addr string) (net.Conn, error)
	io.Closer
}

// UpFunc starts a node: Up in production.
type UpFunc func(context.Context, tsnode.Config) (Node, error)

// Up starts a node (tsnode.Up).
func Up(ctx context.Context, cfg tsnode.Config) (Node, error) {
	return tsnode.Up(ctx, cfg)
}

// NoNode is the closer of an agent with no tailnet node.
type NoNode struct{}

func (NoNode) Close() error { return nil }

// TailnetDir is where a node keeps its state: ZENTHROS_TAILSCALE_STATE_DIR,
// else the agent's own place for it.
func TailnetDir(own string) string {
	return envconf.Or("ZENTHROS_TAILSCALE_STATE_DIR", own)
}

// Tailnet is how JoinTailnet starts the agent's node.
type Tailnet struct {
	Up UpFunc
	// Dir keeps the node's state (TailnetDir).
	Dir string
	// Store keeps it instead, when set: a cluster agent's Secret.
	Store ipn.StateStore
	// PendingKey joins the node when the environment holds no key: the
	// one zenadm join left a machine.
	PendingKey string
}

// JoinTailnet puts the agent on the tailnet as its backend ID and sends
// every connection to the controller (enrollment included) through the
// node. It returns once the node is up, so what follows can dial.
func JoinTailnet(ctx context.Context, cfg *agent.Config, t Tailnet, logger logr.Logger) (Node, error) {
	if cfg.BackendID == "" {
		return nil, fmt.Errorf("ZENTHROS_NETWORK=%s needs ZENTHROS_BACKEND_ID: it is the node's name on the tailnet", agent.NetworkTailscaleUserspace)
	}
	authKey := os.Getenv(EnvTailscaleAuthKey)
	_ = os.Unsetenv(EnvTailscaleAuthKey)
	if authKey == "" {
		authKey = t.PendingKey
	}
	ctx, cancel := context.WithTimeout(ctx, EnrollTimeout())
	defer cancel()
	log := logger.WithName("tailnet")
	node, err := t.Up(ctx, tsnode.Config{
		Dir:        filepath.Clean(t.Dir),
		Store:      t.Store,
		Hostname:   cfg.BackendID,
		AuthKey:    authKey,
		ControlURL: os.Getenv("ZENTHROS_TAILSCALE_CONTROL_URL"),
		Logf:       Logf(log),
		// The controller is dialed first: the node is up once the path to it
		// works, also after a restart from its saved state.
		Peer: bootstrap.FirstAddress(cfg.ControllerAddr),
	})
	if err != nil {
		return nil, err
	}
	cfg.Dial = node.Dial
	logger.Info("on the tailnet (userspace); the controller is reached through it", "hostname", cfg.BackendID, "controllerAddr", cfg.ControllerAddr)
	return node, nil
}

// Logf is logger as Tailscale's printf-style log.
func Logf(logger logr.Logger) func(format string, args ...any) {
	return func(format string, args ...any) { logger.Info(fmt.Sprintf(format, args...)) }
}
