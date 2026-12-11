// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"io"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8serr"
)

// containerStartGrace bounds how long a log open waits for a container to
// start. A workload can report Running while its pod's container is still
// ContainerCreating, and GetLogs on a waiting container fails immediately; log
// readers (kubectl logs -f) wait for the container instead of erroring, so a
// watcher attaching at the Running edge must not be refused.
const containerStartGrace = 60 * time.Second

// Logs streams the user-facing log of the object behind h, as its kind's
// profile reads it.
func (e *Executor) Logs(ctx context.Context, h string, req backend.LogRequest) (<-chan backend.LogChunk, error) {
	r, err := parseHandle(h)
	if err != nil {
		return nil, err
	}
	chunks, err := e.objectLogs(ctx, r, req)
	return chunks, k8serr.Classify(err)
}

// openLogStream opens the pod log stream, retrying while the container is still
// starting (GetLogs on a ContainerCreating container fails immediately). It waits
// up to containerStartGrace for the container to become loggable, matching how
// kubectl logs -f blocks until the container starts. Any other error, or the grace
// window elapsing, surfaces to the caller.
func (e *Executor) openLogStream(ctx context.Context, namespace, podName string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
	deadline := time.Now().Add(containerStartGrace)
	for {
		stream, err := e.clientset.CoreV1().Pods(namespace).GetLogs(podName, opts).Stream(ctx)
		if err == nil {
			return stream, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !k8serr.ContainerStarting(err) || time.Now().After(deadline) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func pipeToChannel(ctx context.Context, r io.Reader, ch chan<- backend.LogChunk) {
	scanner := backend.LogLines(r)
	for scanner.Scan() {
		chunk := backend.LogChunk{
			Stream:    "stdout",
			Data:      []byte(scanner.Text() + "\n"),
			Timestamp: time.Now(),
		}
		select {
		case ch <- chunk:
		case <-ctx.Done():
			return
		}
	}
}
