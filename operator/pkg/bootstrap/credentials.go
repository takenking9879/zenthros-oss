// SPDX-License-Identifier: Apache-2.0

package bootstrap

import (
	"crypto/x509"
	"encoding/pem"
	"time"
)

// CredentialFiles are what an enrollment leaves in its directory and a
// cluster agent's TLS Secret holds, under the same names.
var CredentialFiles = []string{"agent.crt", "agent.key", "ca.crt"}

// Unexpired reports whether certPEM is a certificate still valid now. An
// expired one is no credential to reuse: a join enrolls over it. A machine
// or cluster away longer than its certificate's life cannot renew it (the
// renewal needs a connection the certificate opens), and skipping the
// enrollment left it cut off for good.
func Unexpired(certPEM []byte) bool {
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return false
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	return err == nil && time.Now().Before(cert.NotAfter)
}
