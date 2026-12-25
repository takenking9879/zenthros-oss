// SPDX-License-Identifier: Apache-2.0

package daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/agent/agepayload"
	infrav1alpha1 "github.com/takenking9879/zenthros-oss/operator/api/infrastructure/v1alpha1"
	"github.com/takenking9879/zenthros-oss/operator/internal/envconf"
	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap"
	"github.com/takenking9879/zenthros-oss/operator/pkg/fault"
)

// New is the agent for executor, opening its payloads with bundle, its
// start logged.
func New(cfg agent.Config, mode string, executor agent.Executor, bundle agepayload.Bundle, logger logr.Logger) *agent.Agent {
	cfg.AgeRecipients = bundle.Recipients()
	cfg.Age = bundle
	logger.Info("starting agent",
		"mode", mode,
		"controllerAddr", cfg.ControllerAddr,
		"backendID", cfg.BackendID,
		"backendType", cfg.BackendType,
		"ownership", infrav1alpha1.NormalizeOwnership(cfg.Ownership),
		"ageRecipients", len(cfg.AgeRecipients),
		"maxLogBytesHourly", cfg.MaxLogBytesHourly,
	)
	return agent.NewWithExecutor(cfg, executor, logger)
}

// SignalContext ends at the first SIGTERM or SIGINT; a second one ends the
// agent at once.
func SignalContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-signals
		cancel()
		<-signals
		os.Exit(1)
	}()
	return ctx
}

// Exit ends the agent with err, what it ran with returned: nothing more for
// none or a context that ended, ExitDetached for a machine the hub
// detached, a fatal line otherwise.
func Exit(log Log, err error) {
	switch {
	case err == nil || errors.Is(err, context.Canceled):
	case errors.Is(err, agent.ErrDetached):
		log.WithName("agent-main").Info("this machine was detached from the hub; the agent stops for good", "reason", err.Error())
		os.Exit(agent.ExitDetached)
	default:
		log.Fatal(err, "agent exited with error")
	}
}

// EnrollTimeout bounds how long a starting agent asks again a controller it
// cannot reach yet: ZENTHROS_ENROLL_TIMEOUT, 5 minutes when unset.
func EnrollTimeout() time.Duration {
	return envconf.Duration("ZENTHROS_ENROLL_TIMEOUT", 5*time.Minute)
}

// Enroll enrolls with params, asking again while the controller does not
// answer or asks to (fault.Retryable) until EnrollTimeout, and writes the
// credentials to dir. refused reports the controller saying no (a used,
// expired or wrong token), which no retry changes.
func Enroll(ctx context.Context, params bootstrap.JoinParams, dir string, logger logr.Logger) (refused bool, err error) {
	deadline := time.Now().Add(EnrollTimeout())
	backoff := time.Second
	for {
		cred, err := bootstrap.Join(ctx, params)
		if err == nil {
			if err := cred.Write(dir); err != nil {
				return false, err
			}
			logger.Info("enrolled", "backendID", params.BackendID, "stateDir", dir)
			return false, nil
		}
		if enrollRefused(err) || time.Now().After(deadline) {
			return enrollRefused(err), fmt.Errorf("enroll backend %s: %w", params.BackendID, err)
		}
		logger.Info("controller not reachable yet; retrying enrollment", "error", err.Error(), "backoff", backoff)
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 15*time.Second {
			backoff *= 2
		}
	}
}

// enrollRefused is the controller saying no (a used, expired or wrong
// token), which a retry cannot change, as opposed to not answering or a
// check it could not make (fault.Retryable).
func enrollRefused(err error) bool {
	return !fault.Retryable(err)
}
