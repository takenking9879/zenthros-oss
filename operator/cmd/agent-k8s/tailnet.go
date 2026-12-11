// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/go-logr/logr"
	"tailscale.com/ipn"
	"tailscale.com/ipn/store/kubestore"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/agent/daemon"
	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap"
)

// EnvTailscaleStateSecret names the Kubernetes Secret a cluster agent's node
// keeps its key and state in (the agent chart's tailscale.stateSecret): a pod
// restarted, or moved to another node, is the same node with no new key.
const EnvTailscaleStateSecret = "ZENTHROS_TAILSCALE_STATE_SECRET"

// newSecretStore is a node's state in the Kubernetes Secret name;
// kubestore's in production.
var newSecretStore = func(logf func(string, ...any), name string) (ipn.StateStore, error) {
	return kubestore.New(logf, name)
}

// joinTailnet puts the agent on its tailnet when the chart says so
// (ZENTHROS_NETWORK tailscale-userspace), its node kept in the Secret the
// chart names. Enrolled already (the enrollment Job's), it only connects.
// The returned closer stops the node; without one it does nothing.
func joinTailnet(ctx context.Context, cfg *agent.Config, up daemon.UpFunc, logger logr.Logger) (io.Closer, error) {
	if cfg.Network != agent.NetworkTailscaleUserspace {
		return daemon.NoNode{}, nil
	}
	tailnet := daemon.Tailnet{Up: up, Dir: daemon.TailnetDir(bootstrap.NodeStateDir(filepath.Dir(cfg.TLS.CertFile)))}
	if name := os.Getenv(EnvTailscaleStateSecret); name != "" {
		store, err := newSecretStore(daemon.Logf(logger.WithName("tailnet")), name)
		if err != nil {
			return nil, fmt.Errorf("the node's state in Secret %s: %w", name, err)
		}
		tailnet.Store = store
	}
	node, err := daemon.JoinTailnet(ctx, cfg, tailnet, logger)
	if err != nil {
		return nil, fmt.Errorf("join the tailnet: %w", err)
	}
	return node, nil
}
