// SPDX-License-Identifier: Apache-2.0

package podsecurity

import "testing"

// An adopted namespace that already enforces a stricter level keeps it.
func TestPodSecurityStricterExistingLevelWins(t *testing.T) {
	if got := Labels("baseline", map[string]string{psaEnforce: "restricted"})[psaEnforce]; got != "restricted" {
		t.Fatalf("enforce = %s, want restricted kept", got)
	}
	if got := Labels("baseline", map[string]string{psaEnforce: "privileged"})[psaEnforce]; got != "baseline" {
		t.Fatalf("enforce = %s, want baseline over privileged", got)
	}
	if got := Labels("bogus", nil)[psaEnforce]; got != Default {
		t.Fatalf("unknown level = %s, want default", got)
	}
	if got := Labels("privileged", nil)[psaEnforce]; got != "privileged" {
		t.Fatalf("configured privileged = %s", got)
	}
}

// The controller and a cluster agent refuse the same namespaces: the
// cluster's own, the default one, and the one the caller runs in.
func TestProtectedNamespaces(t *testing.T) {
	for _, tc := range []struct {
		name, own string
		want      bool
	}{
		{"default", "zenthros-system", true},
		{"kube-system", "zenthros-system", true},
		{"kube-public", "", true},
		{"zenthros-system", "zenthros-system", true},
		{"team-a", "zenthros-system", false},
		{"team-a", "", false},
		{"", "", false},
	} {
		if got := Protected(tc.name, tc.own); got != tc.want {
			t.Errorf("Protected(%q, %q) = %v, want %v", tc.name, tc.own, got, tc.want)
		}
	}
}
