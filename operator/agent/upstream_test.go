// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/pkg/executionreport"
	"github.com/takenking9879/zenthros-oss/operator/pkg/reportspool"
)

// upstreamHub answers each ask for an upstream's result with what it holds.
type upstreamHub struct {
	answer func(*agentpb.UpstreamResultAck)
	asked  []*agentpb.UpstreamResultRequest
}

func (h *upstreamHub) Send(msg *agentpb.RegisterRequest) error {
	req := msg.GetUpstreamResult()
	if req == nil {
		return nil
	}
	h.asked = append(h.asked, req)
	go h.answer(&agentpb.UpstreamResultAck{RequestId: req.GetRequestId(), Data: []byte("prep's value")})
	return nil
}

func (h *upstreamHub) Recv() (*agentpb.RegisterResponse, error) { select {} }

// A job's ask for an upstream's result goes to the controller over the
// control stream, for the job, the upstream and the URI it named, and its
// answer comes back to it; with the stream down it fails at once.
func TestAnUpstreamsResultIsAskedOfTheController(t *testing.T) {
	a := &Agent{upstreams: newAsker[*agentpb.UpstreamResultAck](upstreamAskTimeout)}
	if _, err := a.UpstreamResult(context.Background(), "uid-train", "prep", "s3://b/prep/result.pkl"); err == nil {
		t.Fatal("asked with the stream down")
	}
	hub := &upstreamHub{answer: a.upstreams.answer}
	a.upstreams.setSender(newStreamSender(hub))
	ack, err := a.UpstreamResult(context.Background(), "uid-train", "prep", "s3://b/prep/result.pkl")
	if err != nil || string(ack.GetData()) != "prep's value" {
		t.Fatalf("ack = %+v err = %v", ack, err)
	}
	if got := hub.asked[0]; got.GetJobId() != "uid-train" || got.GetUpstream() != "prep" || got.GetUri() != "s3://b/prep/result.pkl" {
		t.Fatalf("asked %+v", got)
	}
}

// A job reads an upstream's result through its agent with its own token: the
// bytes as they are (200), NOT_CARRIED when it is in the store (404, the
// runner reads it there), refused for good (409) or asked again (503).
func TestAJobGetsItsUpstreamsResultFromItsAgent(t *testing.T) {
	spool, err := reportspool.Open(context.Background(), reportspool.Config{Path: filepath.Join(t.TempDir(), "reports.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	token, err := spool.IssueToken(context.Background(), "uid-train")
	if err != nil {
		t.Fatal(err)
	}
	other, _ := spool.IssueToken(context.Background(), "uid-other")
	server := newReportServer(spool, logr.Discard(), nil)
	var answer *agentpb.UpstreamResultAck
	var failure error
	var asked []string
	server.upstream = func(_ context.Context, jobID, upstream, uri string) (*agentpb.UpstreamResultAck, error) {
		asked = append(asked, jobID+" "+upstream+" "+uri)
		return answer, failure
	}
	ask := func(bearer string) *captureResponse {
		req, _ := http.NewRequest(http.MethodPost, "http://localhost/v1/upstream-result",
			strings.NewReader(`{"job_id":"uid-train","upstream":"prep","uri":"s3://b/prep/result.pkl"}`))
		req.Header.Set("Authorization", "Bearer "+bearer)
		rec := &captureResponse{}
		server.handleUpstreamResult(rec, req)
		return rec
	}
	if rec := ask(other); rec.status != http.StatusUnauthorized || len(asked) != 0 {
		t.Fatalf("another job's token = %d %s, asked %v", rec.status, rec.buf.String(), asked)
	}
	answer = &agentpb.UpstreamResultAck{Data: []byte("prep's value")}
	if rec := ask(token); rec.status != http.StatusOK || rec.buf.String() != "prep's value" || asked[0] != "uid-train prep s3://b/prep/result.pkl" {
		t.Fatalf("its own token = %d %q, asked %v", rec.status, rec.buf.String(), asked)
	}
	for code, status := range map[string]int{
		executionreport.CodeNotCarried:       http.StatusNotFound,
		v1.SpawnLeaseNotLive:                 http.StatusConflict,
		executionreport.CodeStoreUnavailable: http.StatusServiceUnavailable,
	} {
		answer = &agentpb.UpstreamResultAck{ErrorCode: code, Error: "why"}
		if rec := ask(token); rec.status != status || !strings.Contains(rec.buf.String(), code) {
			t.Fatalf("%s = %d %s, want %d", code, rec.status, rec.buf.String(), status)
		}
	}
	answer, failure = nil, errors.New("no answer from the controller in 45s")
	if rec := ask(token); rec.status != http.StatusServiceUnavailable {
		t.Fatalf("the hub away = %d %s", rec.status, rec.buf.String())
	}
}
