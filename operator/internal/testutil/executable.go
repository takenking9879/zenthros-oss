// SPDX-License-Identifier: Apache-2.0

package testutil

import (
	"os"
	"syscall"
)

// WriteExecutable is os.WriteFile for a file a test then runs (a fake
// gcloud, kubectl or helm on PATH). It holds off every fork of the test
// binary while the file is open for writing: a process another test starts
// meanwhile inherits that descriptor until it execs, and running the file
// then fails with "Text file busy" (golang/go#22315). A script that hid the
// error read its fake gcloud's project as empty (sshvm's test on the MS-A2,
// 2026-12-11). operator/test/lint TestTestsWriteExecutablesThroughTheHelper
// fails on a test that writes one with os.WriteFile.
func WriteExecutable(name string, data []byte, perm os.FileMode) error {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	return os.WriteFile(name, data, perm)
}
