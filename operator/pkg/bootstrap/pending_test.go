// SPDX-License-Identifier: Apache-2.0

package bootstrap

import (
	"os"
	"path/filepath"
	"testing"
)

// A machine that becomes another backend forgets the one it was: its
// credentials, the token they came from and its tailnet node, and nothing
// else of the machine's (its job environments stay).
func TestForgetIdentityForgetsOnlyTheBackend(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"agent.crt", "agent.key", "ca.crt", EnrolledTokenFile, "tailscale/tailscaled.state", "envs/py312/ok"} {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := ForgetIdentity(dir); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"agent.crt", "agent.key", "ca.crt", EnrolledTokenFile, "tailscale"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s is still there (%v)", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "envs/py312/ok")); err != nil {
		t.Errorf("the machine's environments went too: %v", err)
	}
	if err := ForgetIdentity(dir); err != nil {
		t.Errorf("a machine with no backend to forget: %v", err)
	}
}
