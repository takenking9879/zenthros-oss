// SPDX-License-Identifier: Apache-2.0

package zenadm

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"time"
)

const tailscaleDialInterval = 200 * time.Millisecond

// waitForHost dials the --controller host:port. It does not assume 9443.
func waitForHost(ctx context.Context, addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("controller address %q must be host:port: %w", addr, err)
	}
	dialAddr := net.JoinHostPort(host, port)
	for {
		conn, err := net.DialTimeout("tcp", dialAddr, tailscaleDialInterval)
		if err == nil {
			conn.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out reaching %s", dialAddr)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(tailscaleDialInterval):
		}
	}
}

func runCmd(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return fmt.Errorf("%s %v: exit %d", name, args, exitErr.ExitCode())
		}
		return err
	}
	return nil
}
