// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/go-logr/logr"
)

// healthState tracks whether the agent currently holds a registered control stream
// to the controller. It is written by the reconnect loop (serveOnce) and read by the
// probe handlers, so it must be safe for concurrent use.
type healthState struct {
	mu        sync.Mutex
	connected bool
	// changed is closed, and replaced, when connected changes: a /readyz
	// that waits wakes then.
	changed chan struct{}
}

func (h *healthState) setConnected(connected bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.connected == connected {
		return
	}
	h.connected = connected
	if h.changed != nil {
		close(h.changed)
	}
	h.changed = make(chan struct{})
}

func (h *healthState) isConnected() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.connected
}

// awaitConnected is whether the agent is connected, waiting for it until
// ctx ends.
func (h *healthState) awaitConnected(ctx context.Context) bool {
	for {
		h.mu.Lock()
		if h.connected {
			h.mu.Unlock()
			return true
		}
		if h.changed == nil {
			h.changed = make(chan struct{})
		}
		changed := h.changed
		h.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return false
		}
	}
}

// readyWaitMax bounds how long one /readyz?wait= waits for the agent to
// connect: zenadm join asks again after it (awaitAgent).
const readyWaitMax = 15 * time.Second

// healthServer serves the kubelet probes for the agent pod. /healthz (liveness)
// always succeeds while the process is up: a disconnect from the controller is a
// transient condition the reconnect loop handles, not a reason to restart the
// container. /readyz (readiness) reflects the control stream, so `kubectl get pods`
// shows the agent NotReady exactly when it cannot receive new jobs. Plain HTTP on
// purpose: the kubelet probes locally over the pod network, no TLS material needed.
type healthServer struct {
	state  *healthState
	logger logr.Logger
	// maxWait is readyWaitMax; tests shorten it.
	maxWait time.Duration
}

func newHealthServer(state *healthState, logger logr.Logger) *healthServer {
	return &healthServer{state: state, logger: logger.WithName("health"), maxWait: readyWaitMax}
}

// serve listens on addr and blocks until ctx is cancelled, then shuts down
// gracefully. It never returns a non-nil error once the listener is up.
func (s *healthServer) serve(ctx context.Context, addr string) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("health server listen %s: %w", addr, err)
	}
	return s.serveListener(ctx, listener)
}

// serveListener serves probes on an already-bound listener. Split out from serve so
// tests can bind 127.0.0.1:0 and learn the chosen port.
func (s *healthServer) serveListener(ctx context.Context, listener net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})
	// /readyz?wait=15s answers once the agent connects, or at the end of
	// the wait (at most maxWait): zenadm join learns it at once instead of
	// at its next ask (lab, 2026-12-06: ~0.4 s of a join). Without wait it
	// answers now, as the kubelet's probes need.
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if raw := r.URL.Query().Get("wait"); raw != "" {
			wait, err := time.ParseDuration(raw)
			if err != nil {
				http.Error(w, "wait: "+err.Error(), http.StatusBadRequest)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), min(wait, s.maxWait))
			s.state.awaitConnected(ctx)
			cancel()
		}
		if s.state.isConnected() {
			w.WriteHeader(http.StatusOK)
			fmt.Fprintln(w, "ok")
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprintln(w, "not connected to controller")
	})

	server := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	s.logger.Info("health server listening", "addr", listener.Addr().String())

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("health server serve: %w", err)
	}
	return nil
}
