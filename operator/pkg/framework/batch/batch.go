// SPDX-License-Identifier: Apache-2.0

// Package batch is the batch/v1 Job's framework: its profile is data
// (batch.job.yaml in the agent's chart), and this package runs its contract
// and adds its log source.
package batch

import (
	"context"
	"fmt"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
)

// NewestPodSource is the log source this package adds.
const NewestPodSource = "batch-newest-pod"

// Adapters are the code its profile names: its log source.
func Adapters() framework.Adapters {
	return framework.Adapters{Logs: map[string]framework.LogSource{NewestPodSource: newestPod{}}}
}

// newestPod is the log source batch-newest-pod: the log of the Job's newest
// pod, its workload container's as the program wrote it, as on any machine.
// A Job tried again runs in a new pod: the newest is the one that runs.
type newestPod struct{}

func (newestPod) Logs(ctx context.Context, in framework.LogInput, req backend.LogRequest) (<-chan backend.LogChunk, error) {
	pods, err := in.Pods(ctx)
	if err != nil {
		return nil, err
	}
	if len(pods) == 0 {
		return nil, fmt.Errorf("%s %s/%s has no pods yet", in.Object.GetKind(), in.Object.GetNamespace(), in.Object.GetName())
	}
	return in.PodLogs(ctx, &pods[0], pods[0].Spec.Containers[0].Name, req)
}
