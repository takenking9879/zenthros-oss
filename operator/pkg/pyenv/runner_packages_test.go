// SPDX-License-Identifier: Apache-2.0

package pyenv

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// What a machine's runner needs is one table with the SDK
// (../jobcli/testdata/wire.json runner_packages, which
// sdk/python/tests/test_python_place.py reads too): a machine short of one of
// them started every call twice (wave 7, 0.2 s a call on a 3.13 This computer).
// The VM's toolchain, a container's and the folder the agent prepares for a
// container job all install this list.
func TestRunnerPackagesAreTheSDKsTable(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "jobcli", "testdata", "wire.json"))
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		RunnerPackages map[string]json.RawMessage `json:"runner_packages"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	minors := 0
	for minor, value := range wire.RunnerPackages {
		if minor == "_about" {
			continue
		}
		var want []string
		if err := json.Unmarshal(value, &want); err != nil {
			t.Fatalf("%s: %v", minor, err)
		}
		if got := RunnerPackages(minor); !slices.Equal(got, want) {
			t.Errorf("RunnerPackages(%s) = %v, the table says %v", minor, got, want)
		}
		minors++
	}
	if minors == 0 {
		t.Fatal("wire.json has no runner_packages")
	}
}
