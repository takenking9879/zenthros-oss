// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"testing"

	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/all"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/frameworktest"
)

// testFrameworks are the profiles the agent's chart installs.
func testFrameworks(t testing.TB) *framework.Registry {
	t.Helper()
	registry, err := framework.Load(frameworktest.Dir(t), all.Adapters())
	if err != nil {
		t.Fatal(err)
	}
	return registry
}
