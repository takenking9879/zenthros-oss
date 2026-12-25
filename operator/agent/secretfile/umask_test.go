//go:build unix

// SPDX-License-Identifier: Apache-2.0

package secretfile

import (
	"os"
	"syscall"
	"testing"
)

// The tests run under the umask the agent runs under (systemd's 022), not
// the shell's: t.TempDir makes its directories 0777 less the umask, and
// under Ubuntu 26.04's 002 a secret root from it is group-writable, which
// the agent refuses (secretfile.private), as it should.
func TestMain(m *testing.M) {
	syscall.Umask(0o022)
	os.Exit(m.Run())
}
