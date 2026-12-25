// SPDX-License-Identifier: Apache-2.0

package all

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/frameworktest"
)

// Every profile the chart installs loads with the adapters the agent links,
// and its framework's package (the file's name up to its first dot) runs
// frameworktest.Contract on it: a profile added without its cases fails
// here.
func TestEveryProfileRunsTheContract(t *testing.T) {
	dir := frameworktest.Dir(t)
	if _, err := framework.Load(dir, Adapters()); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no profiles in %s (%v)", dir, err)
	}
	for _, file := range files {
		name := filepath.Base(file)
		pkg, _, _ := strings.Cut(name, ".")
		tests, err := filepath.Glob(filepath.Join("..", pkg, "*_test.go"))
		if err != nil {
			t.Fatal(err)
		}
		runs := false
		for _, test := range tests {
			raw, err := os.ReadFile(test)
			if err != nil {
				t.Fatal(err)
			}
			runs = runs || bytes.Contains(raw, []byte(`frameworktest.Contract(t, "`+name+`"`))
		}
		if !runs {
			t.Errorf("profile %s: pkg/framework/%s runs no frameworktest.Contract on it", name, pkg)
		}
	}
}
