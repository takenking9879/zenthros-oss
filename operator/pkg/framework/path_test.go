// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"fmt"
	"testing"
)

// A path reaches every item of a list with [*], one with [N], and a map's
// key that holds dots or slashes with [key].
func TestPathReachesListsAndKeys(t *testing.T) {
	obj := map[string]any{"spec": map[string]any{
		"workerGroupSpecs": []any{
			map[string]any{"template": map[string]any{"name": "a"}},
			map[string]any{"template": map[string]any{"name": "b"}},
		},
		"clusterSelector": map[string]any{"ray.io/cluster": "shared"},
		"replicas":        int64(3),
	}}
	for path, want := range map[string]string{
		"spec.workerGroupSpecs[*].template.name": "[a b]",
		"spec.workerGroupSpecs[1].template.name": "[b]",
		"spec.workerGroupSpecs[2].template.name": "[]",
		"spec.clusterSelector[ray.io/cluster]":   "[shared]",
		"spec.missing.field":                     "[]",
		"spec.replicas":                          "[3]",
	} {
		if got := fmt.Sprint(MustPath(path).Values(obj)); got != want {
			t.Errorf("%s = %s, want %s", path, got, want)
		}
	}
	if got := MustPath("spec.replicas").Text(obj); got != "3" {
		t.Errorf("a number as text = %q", got)
	}
	if got := len(MustPath("spec.workerGroupSpecs[*].template").Maps(obj)); got != 2 {
		t.Errorf("templates = %d, want 2", got)
	}
	for _, bad := range []string{"", "spec.", ".spec", "spec..x", "spec[", "spec[]", "spec[*]x"} {
		if _, err := ParsePath(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}
