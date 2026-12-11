// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/agent/daemon"
	"github.com/takenking9879/zenthros-oss/operator/internal/envconf"
	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap"
	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap/agentsecret"
	"github.com/takenking9879/zenthros-oss/operator/pkg/cloudmeta"
	"github.com/takenking9879/zenthros-oss/operator/pkg/tsnode"
)

// enrollCluster is `zenthros-agent enroll`, the agent chart's enrollment Job:
// the one way a cluster enrolls, on either network. It enrolls as a
// container and a machine do (daemon.Enroll), then writes the agent's TLS
// Secret, which the agent's Deployment waits for. A run on a cluster already
// enrolled does nothing.
//
// Directly (ZENTHROS_NETWORK direct), it dials the hub's whole address list,
// each address in order (bootstrap.DialTarget: the Gateway's port, then 443
// for a network that lets only 443 out). Over the hub's tailnet
// (tailscale-userspace), it joins with a node of its own and its own key,
// ephemeral: it leaves the tailnet when the run ends, and the agent's
// Deployment runs its own. It enrolls through it at the first address.
func enrollCluster(ctx context.Context, up daemon.UpFunc, c client.Client, logger logr.Logger) error {
	ready, err := agentsecret.Ready(ctx, c)
	if err != nil {
		return err
	}
	if ready {
		logger.Info("the agent's TLS Secret holds live credentials: nothing to enroll")
		return nil
	}
	backendID, controller := os.Getenv("ZENTHROS_BACKEND_ID"), os.Getenv("ZENTHROS_CONTROLLER_ADDR")
	if backendID == "" || controller == "" {
		return fmt.Errorf("enroll: ZENTHROS_BACKEND_ID and ZENTHROS_CONTROLLER_ADDR are required")
	}
	network, err := daemon.EnvNetwork()
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "zenthros-enroll-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	params := bootstrap.JoinParams{
		ControllerAddr: controller,
		TLSServerName:  os.Getenv("ZENTHROS_TLS_SERVER_NAME"),
		Token:          os.Getenv("ZENTHROS_JOIN_TOKEN"),
		CACertHash:     os.Getenv("ZENTHROS_CA_CERT_HASH"),
		BackendID:      backendID,
		BackendType:    envconf.Or("ZENTHROS_BACKEND_TYPE", "k8s"),
	}
	if network == agent.NetworkTailscaleUserspace {
		authKey := os.Getenv(daemon.EnvTailscaleAuthKey)
		_ = os.Unsetenv(daemon.EnvTailscaleAuthKey)
		upCtx, cancel := context.WithTimeout(ctx, daemon.EnrollTimeout())
		defer cancel()
		node, err := up(upCtx, tsnode.Config{
			Dir:        filepath.Join(dir, "tailscale"),
			Hostname:   backendID + "-enroll",
			AuthKey:    authKey,
			Ephemeral:  true,
			ControlURL: os.Getenv("ZENTHROS_TAILSCALE_CONTROL_URL"),
			Peer:       bootstrap.FirstAddress(controller),
			Logf:       daemon.Logf(logger.WithName("tailnet")),
		})
		if err != nil {
			return fmt.Errorf("join the tailnet: %w", err)
		}
		defer func() { _ = node.Close() }()
		params.ControllerAddr, params.Dial = bootstrap.FirstAddress(controller), node.Dial
	}
	if identity := os.Getenv("ZENTHROS_PROVIDER_IDENTITY"); identity != "" {
		if params.IdentityDocument, params.IdentitySignature, err = cloudmeta.IdentityEvidence(ctx, identity); err != nil {
			return err
		}
	}
	if _, err := daemon.Enroll(ctx, params, dir, logger); err != nil {
		return err
	}
	if err := agentsecret.Write(ctx, c, dir); err != nil {
		return fmt.Errorf("write the agent's TLS Secret: %w", err)
	}
	logger.Info("enrolled; the agent's TLS Secret is written", "backendID", backendID, "network", network)
	return nil
}
