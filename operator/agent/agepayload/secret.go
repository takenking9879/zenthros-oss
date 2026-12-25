// SPDX-License-Identifier: Apache-2.0

package agepayload

const (
	secretIdentityKey         = "identity"
	secretPreviousIdentityKey = "identity.previous"
	// DefaultSecretName is the Secret an agent on Kubernetes keeps its
	// bundle in. The hub never reads it.
	DefaultSecretName = "zenthros-agent-age"
)

// SecretData is b as a Secret keeps it: one entry per identity, the names
// an operator rotates by (identity moved to identity.previous).
func (b Bundle) SecretData() map[string][]byte {
	data := map[string][]byte{}
	if b.current != nil {
		data[secretIdentityKey] = []byte(b.current.String() + "\n")
	}
	if b.previous != nil {
		data[secretPreviousIdentityKey] = []byte(b.previous.String() + "\n")
	}
	return data
}

// FromSecretData reads what SecretData wrote. A rotated Secret reads with
// no current identity: Completed makes one.
func FromSecretData(data map[string][]byte) (Bundle, error) {
	var bundle Bundle
	if raw, ok := data[secretIdentityKey]; ok && len(raw) > 0 {
		identity, err := parseIdentityBytes(raw)
		if err != nil {
			return Bundle{}, err
		}
		bundle.current = identity
	}
	if raw, ok := data[secretPreviousIdentityKey]; ok && len(raw) > 0 {
		identity, err := parseIdentityBytes(raw)
		if err != nil {
			return Bundle{}, err
		}
		bundle.previous = identity
	}
	return bundle, nil
}

// Completed is b with a current identity: b when it has one, else a new
// one beside b's previous, so a payload sealed before the rotation still
// opens. made says the current one is new and must be kept.
func (b Bundle) Completed() (completed Bundle, made bool, err error) {
	if b.current != nil {
		return b, false, nil
	}
	generated, err := Generate()
	if err != nil {
		return Bundle{}, false, err
	}
	generated.previous = b.previous
	return generated, true, nil
}
