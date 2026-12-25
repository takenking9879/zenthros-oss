// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
)

// objectLogs is the object's log, from the source its profile names or its
// pods (framework.Registry.Logs).
func (e *Executor) objectLogs(ctx context.Context, r ref, req backend.LogRequest) (<-chan backend.LogChunk, error) {
	obj := objectFor(r)
	if err := (recordingAPIClient{Client: e.client}).Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		return nil, fmt.Errorf("get %s: %w", r, err)
	}
	return e.frameworks.Logs(ctx, framework.LogInput{
		Object:  obj,
		Pods:    func(ctx context.Context) ([]corev1.Pod, error) { return e.pods(ctx, e.statusReads(), obj) },
		PodLogs: e.podLogs,
		Reader:  recordingAPIClient{Client: e.client},
		Logger:  e.logger,
	}, req)
}
