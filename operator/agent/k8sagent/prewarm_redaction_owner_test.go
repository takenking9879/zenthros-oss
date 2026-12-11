// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/pkg/urlredact"
)

// A URL without what makes it a credential has one owner, pkg/urlredact
// (AGENTS.md R5), which the VM side of a Prewarm uses (pkg/prewarm/cache).
// The cluster side wrote its own (redactURI, redactIn): the same rule, so a
// fix to the owner missed it, and they parted on a URL that does not parse,
// which the artifact Job prints and a failed Job's message quotes. Both name
// it as the owner does.
func TestAClusterPrewarmRedactsAURLAsItsOwnerDoes(t *testing.T) {
	e := newTestExecutor(t)
	e.Namespace = agentNS
	ctx := context.Background()
	// A user and password, an escape that does not parse, a presigned query.
	raw := "https://user:secret@host/a%zz/model.bin?X-Amz-Signature=abc"
	artifact := &agentpb.PrepareItem{Ref: "artifact:m", ArtifactUri: raw, ArtifactSha256: strings.Repeat("b", 64), ArtifactPath: "models/m.bin"}
	k := &agentpb.PrepareKubernetes{PvcName: "model-cache"}
	if got, _ := e.Prepare(ctx, prewarmRequest("m/1", k, artifact)); got[0].GetPhase() != "Running" {
		t.Fatalf("created: %+v", got[0])
	}
	var jobs batchv1.JobList
	if err := e.client.List(ctx, &jobs, client.InNamespace(agentNS), client.MatchingLabels{LabelPrewarm: "m"}); err != nil || len(jobs.Items) != 1 {
		t.Fatalf("jobs %d %v", len(jobs.Items), err)
	}
	job := &jobs.Items[0]
	shown := ""
	for _, env := range job.Spec.Template.Spec.Containers[0].Env {
		if env.Name == "SHOWN" {
			shown = env.Value
		}
	}
	if shown != urlredact.URL(raw) {
		t.Fatalf("the Job prints the URL as %q, its owner as %q", shown, urlredact.URL(raw))
	}

	said := "wget: can't open " + raw
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-x", Namespace: agentNS, Labels: map[string]string{"job-name": job.Name, batchv1.ControllerUidLabel: string(job.UID)}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "fetch",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Message: said + "\n"}}}}}}
	if err := e.client.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "BackoffLimitExceeded"}}
	if err := e.client.Status().Update(ctx, job); err != nil {
		t.Fatal(err)
	}
	got, _ := e.Prepare(ctx, prewarmRequest("m/1", k, artifact))
	if msg := got[0].GetMessage(); got[0].GetPhase() != "Failed" || msg != urlredact.In(said, raw) || strings.Contains(msg, "Signature") || strings.Contains(msg, "secret") {
		t.Fatalf("failed job said %q, want %q", msg, urlredact.In(said, raw))
	}
}
