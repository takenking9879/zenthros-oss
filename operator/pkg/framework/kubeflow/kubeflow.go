// SPDX-License-Identifier: Apache-2.0

// Package kubeflow is Kubeflow's training jobs' framework (PyTorchJob,
// TrainJob): their profiles are data (kubeflow.*.yaml in the agent's chart),
// and this package runs their contract.
package kubeflow

import "github.com/takenking9879/zenthros-oss/operator/pkg/framework"

// Adapters are the code its profiles name: none, they are data alone.
func Adapters() framework.Adapters { return framework.Adapters{} }
