// SPDX-License-Identifier: Apache-2.0

package reportkey

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// The key is created once, private to root, and read back unchanged: every
// later start of the agent derives the same tokens.
func TestLoadFileCreatesOnceAndKeeps(t *testing.T) {
	path := filepath.Join(t.TempDir(), "zenthros", "report.key")
	first, err := LoadFile(path)
	if err != nil || len(first) != Size {
		t.Fatalf("first load: %d bytes, %v", len(first), err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("key file mode %v, %v", info.Mode().Perm(), err)
	}
	again, err := LoadFile(path)
	if err != nil || !bytes.Equal(first, again) {
		t.Fatalf("second load changed the key: %v", err)
	}
	if err := os.WriteFile(path, []byte("short"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFile(path); err == nil {
		t.Fatal("a truncated key was accepted")
	}
}
