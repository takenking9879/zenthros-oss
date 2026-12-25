// SPDX-License-Identifier: Apache-2.0

package testutil

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// WriteExecutable rests on Go's promise that a fork waits for every holder
// of syscall.ForkLock's read lock: while a file is open for writing under it,
// no process is started that could inherit the descriptor.
func TestAProcessStartWaitsForAWriteInProgress(t *testing.T) {
	syscall.ForkLock.RLock()
	started := make(chan error, 1)
	go func() { started <- exec.Command("true").Run() }()
	select {
	case err := <-started:
		syscall.ForkLock.RUnlock()
		t.Fatalf("a process started while a write held the fork lock (%v)", err)
	case <-time.After(200 * time.Millisecond):
	}
	syscall.ForkLock.RUnlock()
	if err := <-started; err != nil {
		t.Fatal(err)
	}
}

func TestWriteExecutableWritesARunnableFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fake")
	if err := WriteExecutable(path, []byte("#!/bin/sh\necho ran\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(path).Output(); err != nil || string(out) != "ran\n" {
		t.Fatalf("the written file said %q, %v", out, err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("mode %v, %v; want 0755", info.Mode().Perm(), err)
	}
}
