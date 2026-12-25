// SPDX-License-Identifier: Apache-2.0

// Package all links every framework's adapters: only cmd/agent-k8s imports it.
package all

import (
	"fmt"
	"maps"
	"os"

	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/batch"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/kubeflow"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/kuberay"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/spark"
)

// frameworks are every framework's adapters.
var frameworks = []func() framework.Adapters{batch.Adapters, kubeflow.Adapters, kuberay.Adapters, spark.Adapters}

// Adapters are every framework's code a profile may name.
func Adapters() framework.Adapters {
	all := framework.Adapters{Status: map[string]framework.StatusAdapter{}, Logs: map[string]framework.LogSource{}}
	for _, of := range frameworks {
		a := of()
		maps.Copy(all.Status, a.Status)
		maps.Copy(all.Logs, a.Logs)
	}
	return all
}

// Load reads the profiles the chart mounted at framework.EnvDir.
func Load() (*framework.Registry, error) {
	dir := os.Getenv(framework.EnvDir)
	if dir == "" {
		return nil, fmt.Errorf("%s is not set: the agent's chart mounts the profiles there", framework.EnvDir)
	}
	return framework.Load(dir, Adapters())
}
