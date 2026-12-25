// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"errors"
	"testing"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8serr"
)

// TestIsContainerStarting locks in which log-open errors the retry loop treats as
// the transient "container still starting" condition (Phase M task 100): a
// workload can report Running while its container is ContainerCreating, and a
// log watcher attaching at that edge must wait, not fail. Anything else (missing
// pod/container, terminated, generic API errors) must surface immediately so a
// real problem is not masked by retries.
func TestIsContainerStarting(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "container creating",
			err:  errors.New(`container "ray-job-submitter" in pod "j-abc" is waiting to start: ContainerCreating`),
			want: true,
		},
		{
			name: "waiting to start",
			err:  errors.New(`container "main" in pod "j-abc" is waiting to start: PodInitializing`),
			want: true,
		},
		{
			name: "pod initializing",
			err:  errors.New("pod j-abc container main PodInitializing"),
			want: true,
		},
		{
			name: "container not found",
			err:  errors.New(`container "main" in pod "j-abc" is not valid`),
			want: false,
		},
		{
			name: "pod not found",
			err:  errors.New(`pods "j-abc" not found`),
			want: false,
		},
		{
			name: "terminated container",
			err:  errors.New("container main is terminated"),
			want: false,
		},
		{
			name: "generic api error",
			err:  errors.New("the server rejected our request for an unknown reason"),
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := k8serr.ContainerStarting(tc.err); got != tc.want {
				t.Errorf("ContainerStarting(%q) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// A log read that the cluster refused crosses the wire classified, as a
// Submit, Status or Cancel does: a missing Job is ErrNotFound, not an
// unclassified string the hub retries (c2-F1#11); a handle of no kind the
// agent makes is invalid, never read as gone.
func TestALogErrorIsClassified(t *testing.T) {
	e := newTestExecutor(t)
	_, err := e.Logs(context.Background(), handleFor(batchJob, "tenant-default", "gone"), backend.LogRequest{TailLines: -1})
	if !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("Logs of a missing Job = %v, want ErrNotFound", err)
	}
	if _, err := e.Logs(context.Background(), "tenant-default/gone", backend.LogRequest{TailLines: -1}); !errors.Is(err, backend.ErrInvalid) {
		t.Fatalf("Logs of a handle of no kind = %v, want ErrInvalid", err)
	}
}
