// SPDX-License-Identifier: Apache-2.0

package traits

import (
	"slices"
	"testing"
	"time"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
)

// AWS's Secrets Manager is AWS's alone; only Vast.ai's hosts are a third
// party's; the EKS blueprint builds in AWS.
func TestProvidersDeclareTheirStoresAndBlueprints(t *testing.T) {
	if got := SecretStores("aws"); !slices.Equal(got, []string{v1.SecretSourceTypeAWSSecretsManager}) {
		t.Errorf("aws VMs resolve %v", got)
	}
	for _, p := range []string{"gcp", "runpod", "vastai", "fake", ""} {
		if got := SecretStores(p); len(got) > 0 {
			t.Errorf("%q VMs resolve %v", p, got)
		}
	}
	for p, untrusted := range map[string]bool{"vastai": true, "runpod": false, "aws": false, "gcp": false, "fake": false, "": false} {
		if UntrustedHost(p) != untrusted {
			t.Errorf("%q hosts untrusted: %v, want %v", p, !untrusted, untrusted)
		}
	}
	if got := ClusterProvider("aws-eks-aiml/v1"); got != "aws" {
		t.Errorf("the EKS blueprint builds in %q", got)
	}
	SecretStores("aws")[0] = "changed"
	if SecretStores("aws")[0] != v1.SecretSourceTypeAWSSecretsManager {
		t.Error("a caller changed the table")
	}
}

// An account's ID is held to its cloud's own shape before anything is made
// of it: it goes in a command its owner pastes in a shell.
func TestARoleAccountsIDHasItsCloudsShape(t *testing.T) {
	for id, provider := range map[string]string{"111122223333": "aws", "my-project-42": "gcp"} {
		for name, account := range RoleAccounts() {
			if got := account.Pattern.MatchString(id); got != (name == provider) {
				t.Errorf("%s takes %q: %v", name, id, got)
			}
		}
	}
	for name, account := range RoleAccounts() {
		for _, id := range []string{"", "1", "my project", "x;rm -rf ~", "$(id)", "111122223333\n", "My-Project-42", "-project-42"} {
			if account.Pattern.MatchString(id) {
				t.Errorf("%s takes %q", name, id)
			}
		}
	}
}

// Each cloud's notice drains for the notice less 10 s; a source no cloud
// declares has no cap here.
func TestCloudsDeclareTheirDrainCaps(t *testing.T) {
	for source, want := range map[string]time.Duration{NoticeAWSIMDS: 110 * time.Second, NoticeGCPMetadata: 110 * time.Second} {
		if got, ok := DrainCap(source); !ok || got != want {
			t.Errorf("%s drains for %v (declared %v), want %v", source, got, ok, want)
		}
	}
	if _, ok := DrainCap("container-sigterm"); ok {
		t.Error("a container's SIGTERM is a cloud's notice")
	}
}
