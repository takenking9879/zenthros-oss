// SPDX-License-Identifier: Apache-2.0

// Package kuberay is what Zenthros knows of KubeRay's RayJob and RayCluster
// beyond their profiles (kuberay.*.yaml in the agent chart's frameworks/):
// where a RayJob's driver log is. Nothing here reads KubeRay's Go types: a
// RayJob is the object its user wrote, read by its paths.
package kuberay

import (
	"net/http"
	"time"

	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
)

// The log sources this package adds.
const (
	JobsAPISource   = "ray-jobs-api"
	SubmitterSource = "ray-submitter"
)

// Adapters are the log sources of a RayJob.
func Adapters() framework.Adapters {
	return framework.Adapters{Logs: map[string]framework.LogSource{
		JobsAPISource:   jobsAPI{client: &http.Client{Timeout: time.Minute}, retry: time.Second, patience: time.Minute},
		SubmitterSource: submitter{},
	}}
}
