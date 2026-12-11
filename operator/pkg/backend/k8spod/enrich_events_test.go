// SPDX-License-Identifier: Apache-2.0

package k8spod

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
)

// warningOn is a Warning event about the object named object.
func warningOn(object, reason, message string) *corev1.Event {
	return &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Namespace: "ns", Name: object + "." + reason},
		InvolvedObject: corev1.ObjectReference{Name: object},
		Type:           corev1.EventTypeWarning,
		Reason:         reason,
		Message:        message,
	}
}

// A quota a request is over fails the workload (QUOTA_EXCEEDED): it never
// fits. One that is only full now leaves it waiting, with why. Either is read
// from the events of an object that speaks for the workload (a pod's maker).
func TestEnrichTellsAQuotaFullNowFromARequestOverIt(t *testing.T) {
	for name, c := range map[string]struct {
		message string
		phase   v1.Phase
	}{
		"over its limit": {`pods "w" is forbidden: exceeded quota: tenant-default-quota, requested: requests.cpu=40, used: requests.cpu=0, limited: requests.cpu=32`, v1.PhaseFailed},
		"full now":       {`pods "w" is forbidden: exceeded quota: zenthros-workspace-quota, requested: pods=1, used: pods=30, limited: pods=30`, v1.PhaseSubmitted},
	} {
		t.Run(name, func(t *testing.T) {
			cl := fake.NewClientBuilder().WithObjects(warningOn("w-maker", "FailedCreate", c.message)).Build()
			state := Enrich(context.Background(), cl, Observed{Namespace: "ns", Objects: []string{"w", "w-maker"},
				State: backend.JobState{Phase: v1.PhaseSubmitted}})
			if state.Phase != c.phase || !strings.Contains(state.Message, "exceeded quota") {
				t.Fatalf("got %s %q, want %s and why", state.Phase, state.Message, c.phase)
			}
			if c.phase == v1.PhaseFailed && (len(state.Reasons) == 0 || state.Reasons[0].Code != v1.ReasonQuotaExceeded) {
				t.Fatalf("reasons = %+v, want QUOTA_EXCEEDED", state.Reasons)
			}
		})
	}
}

// A pod no node has room for makes the workload Unschedulable, with the
// resource it lacks.
func TestEnrichMarksSchedulingUnschedulable(t *testing.T) {
	cl := fake.NewClientBuilder().WithObjects(warningOn("w", "FailedScheduling", "0/1 nodes are available: 1 Insufficient cpu")).Build()
	state := Enrich(context.Background(), cl, Observed{Namespace: "ns", Objects: []string{"w"}, State: backend.JobState{Phase: v1.PhaseSubmitted}})
	if state.Phase != v1.PhaseUnschedulable || len(state.Reasons) == 0 || state.Reasons[0].Code != v1.ReasonInsufficientCPU {
		t.Fatalf("got %s %+v, want Unschedulable INSUFFICIENT_CPU", state.Phase, state.Reasons)
	}
}
