// SPDX-License-Identifier: Apache-2.0

package secretsource

import (
	"fmt"
	"slices"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/agepayload"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
)

// StoreEnvs are the variables a zenthros-store source lands at, one each.
var StoreEnvs = []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"}

func validateStoreRef(ref v1.SecretSourceRef) error {
	if ref.Namespace != "" || ref.Name != "" || ref.Key != "" || ref.AWSSecretsManager != nil || ref.EncryptedPayload != nil {
		return fmt.Errorf("zenthros-store takes no coordinates")
	}
	if ref.Materialization.Mode != v1.SecretMaterializationEnv || !slices.Contains(StoreEnvs, ref.Materialization.EnvName) {
		return fmt.Errorf("zenthros-store is env AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY or AWS_SESSION_TOKEN")
	}
	return nil
}

// HasStore says whether refs name the hub's store credentials.
func HasStore(refs []v1.SecretSourceRef) bool {
	return slices.ContainsFunc(refs, func(ref v1.SecretSourceRef) bool { return ref.Type == v1.SecretSourceTypeStore })
}

// ResolveStore returns refs with each zenthros-store sealed, as an
// encrypted-payload marked Store, to recipients: the age keys of the
// machine the job goes to. The values land where the job asked. refs is not
// changed: the job's spec keeps the reference, never the value.
func ResolveStore(refs []v1.SecretSourceRef, keys backend.StoreKeys, recipients []string) ([]v1.SecretSourceRef, error) {
	if !HasStore(refs) {
		return refs, nil
	}
	if len(recipients) == 0 {
		return nil, backend.NewSecretSourceError(v1.ReasonUnsupportedSecretSource,
			"the store's credentials: the machine advertises no age key to seal them to")
	}
	out := slices.Clone(refs)
	for index, ref := range refs {
		if ref.Type != v1.SecretSourceTypeStore {
			continue
		}
		ciphertext, err := agepayload.Encrypt([]byte(keys.Value(ref.Materialization.EnvName)), recipients)
		if err != nil {
			return nil, fmt.Errorf("secretSources[%d]: seal the store's %s: %w", index, ref.Materialization.EnvName, err)
		}
		out[index] = v1.SecretSourceRef{
			Type: v1.SecretSourceTypeEncryptedPayload,
			EncryptedPayload: &v1.EncryptedPayloadRef{Ciphertext: ciphertext, Recipients: slices.Clone(recipients),
				KeyID: agepayload.KeyID(recipients[0]), Store: true},
			Materialization: ref.Materialization,
		}
	}
	return out, nil
}
