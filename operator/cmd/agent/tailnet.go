// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/agent/daemon"
	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap"
)

// tailnetStateDir keeps the node beside the agent's other state: a container's
// state directory, a machine's credentials' directory (where zenadm join
// forgets a previous backend's node, bootstrap.NodeStateDir), or
// ZENTHROS_TAILSCALE_STATE_DIR.
func tailnetStateDir(cfg *agent.Config) string {
	if daemon.ModeOf() == daemon.ModeContainer {
		return daemon.TailnetDir(containerPath("tailscale"))
	}
	return daemon.TailnetDir(bootstrap.NodeStateDir(filepath.Dir(cfg.TLS.CertFile)))
}

// prepareToConnect readies what the agent connects with, in this order: a
// container's state paths, rid of the backend another join made it, the
// tailnet (a userspace node), then the enrollment, which goes through that
// node: a container's from its environment, a machine's from the enrollment
// zenadm join left it. The returned closer stops the node; without one it does
// nothing.
func prepareToConnect(ctx context.Context, cfg *agent.Config, up daemon.UpFunc, logger logr.Logger) (io.Closer, error) {
	container := daemon.ModeOf() == daemon.ModeContainer
	if container {
		applyContainerDefaults(cfg)
		if token := os.Getenv("ZENTHROS_JOIN_TOKEN"); token != "" {
			if err := bootstrap.JoinAs(containerStateDir(), token); err != nil {
				return nil, err
			}
		}
	}
	// A machine on the tailnet through its own node enrolls through it:
	// zenadm join, which has no node, left what the enrollment needs.
	var pending bootstrap.PendingEnrollment
	var hasPending bool
	stateDir := filepath.Dir(cfg.TLS.CertFile)
	if !container && cfg.Network == agent.NetworkTailscaleUserspace {
		var err error
		if pending, hasPending, err = bootstrap.ReadPending(stateDir); err != nil {
			return nil, err
		}
	}
	var node io.Closer = daemon.NoNode{}
	if cfg.Network == agent.NetworkTailscaleUserspace {
		joined, err := daemon.JoinTailnet(ctx, cfg, daemon.Tailnet{Up: up, Dir: tailnetStateDir(cfg), PendingKey: pending.TailscaleAuthKey}, logger)
		if err != nil {
			return nil, fmt.Errorf("join the tailnet: %w", err)
		}
		node = joined
		if pending.TailscaleAuthKey != "" {
			// The node is up: its one-time key is spent, and stays nowhere.
			pending.TailscaleAuthKey = ""
			if err := bootstrap.WritePending(stateDir, pending); err != nil {
				_ = node.Close()
				return nil, err
			}
		}
	}
	if hasPending {
		if err := enrollPending(ctx, *cfg, stateDir, pending, logger); err != nil {
			_ = node.Close()
			return nil, err
		}
	}
	if container {
		if err := enrollIfNeeded(ctx, *cfg, logger); err != nil {
			_ = node.Close()
			return nil, err
		}
		if cfg.BackendID == "" {
			// A short join names no backend: the hub enrolled the token's
			// own, and the certificate says which. So it does after every
			// restart, with no variable to keep.
			pemBytes, err := os.ReadFile(cfg.TLS.CertFile)
			if err == nil {
				cfg.BackendID, err = bootstrap.CertCommonName(pemBytes)
			}
			if err != nil {
				_ = node.Close()
				return nil, fmt.Errorf("the backend this container is: %w", err)
			}
		}
	}
	return node, nil
}

// enrollPending enrolls a machine with the enrollment zenadm join left in
// stateDir, through the node, then records the token its credentials came
// from (the same join line pasted again is this machine) and deletes the
// enrollment. A refusal deletes it too: no retry can use it. A controller
// that did not answer in time leaves it, for the next start of the agent.
func enrollPending(ctx context.Context, cfg agent.Config, stateDir string, p bootstrap.PendingEnrollment, logger logr.Logger) error {
	if !exists(cfg.TLS.CertFile) || !exists(cfg.TLS.KeyFile) || !exists(cfg.TLS.CAFile) {
		refused, err := daemon.Enroll(ctx, bootstrap.JoinParams{
			ControllerAddr:    bootstrap.FirstAddress(cfg.ControllerAddr),
			TLSServerName:     cfg.TLS.ServerName,
			Token:             p.Token,
			CACertHash:        p.CACertHash,
			CACertPEM:         p.CACertPEM,
			BackendID:         cfg.BackendID,
			BackendType:       p.BackendType,
			IdentityDocument:  p.IdentityDocument,
			IdentitySignature: p.IdentitySignature,
			Dial:              cfg.Dial,
		}, stateDir, logger)
		if err != nil {
			if refused {
				_ = bootstrap.RemovePending(stateDir)
			}
			return err
		}
		if err := bootstrap.WriteEnrolledToken(stateDir, p.Token); err != nil {
			return err
		}
	}
	return bootstrap.RemovePending(stateDir)
}
