// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/checkpoint"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/objectput"
	"github.com/takenking9879/zenthros-oss/operator/pkg/reportspool"
)

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// waiting is how many waits longer than a renewal's own timeout are
// pending: the renewer's loops parked until their next renewal.
func (c *fakeClock) waiting() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, waiter := range c.waiters {
		if waiter.at.Sub(c.now) > storeRenewalTimeout {
			n++
		}
	}
	return n
}

// renewalHub is the controller as the agent's stream reaches it: each
// renewal is recorded, and answered with credentials that last an hour from
// the clock's now (sealed: their JSON, opened as it is), or with refusal.
type renewalHub struct {
	clock    *fakeClock
	renewer  *storeRenewer
	asked    chan *agentpb.StoreCredentialsRequest
	issued   atomic.Int32
	mu       sync.Mutex
	refusal  string
	lifetime time.Duration
}

func (h *renewalHub) Send(msg *agentpb.RegisterRequest) error {
	req := msg.GetStoreCredentials()
	if req == nil {
		return nil
	}
	h.asked <- req
	h.mu.Lock()
	refusal := h.refusal
	h.mu.Unlock()
	ack := &agentpb.StoreCredentialsAck{RequestId: req.GetRequestId(), JobId: req.GetJobId()}
	if refusal != "" {
		ack.ErrorCode, ack.Error = refusal, "the job's lease here is gone"
	} else {
		n := h.issued.Add(1)
		raw, _ := json.Marshal(backend.StoreKeys{AccessKeyID: "ASIA-" + strconv.Itoa(int(n)), SecretAccessKey: "secret", SessionToken: "token"})
		ack.Sealed, ack.ExpiresUnix = string(raw), h.clock.Now().Add(h.lifetime).Unix()
	}
	h.renewer.HandleAck(ack)
	return nil
}

func (h *renewalHub) Recv() (*agentpb.RegisterResponse, error) { select {} }

func newRenewalHub(t *testing.T, running func(string) bool) (*renewalHub, *fakeClock) {
	t.Helper()
	clock := newFakeClock()
	renewer := newStoreRenewer(func(sealed string) ([]byte, error) { return []byte(sealed), nil }, running, logr.Discard())
	renewer.now, renewer.after = clock.Now, clock.After
	hub := &renewalHub{clock: clock, renewer: renewer, asked: make(chan *agentpb.StoreCredentialsRequest, 8), lifetime: time.Hour}
	renewer.setSender(newStreamSender(hub))
	return hub, clock
}

// parked waits until the renewer's loop waits on the clock again.
func parked(t *testing.T, clock *fakeClock, waits int) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); clock.waiting() < waits; {
		if time.Now().After(deadline) {
			t.Fatalf("the renewer is not waiting (%d waits)", clock.waiting())
		}
		time.Sleep(time.Millisecond)
	}
}

func noRenewal(t *testing.T, hub *renewalHub) {
	t.Helper()
	select {
	case req := <-hub.asked:
		t.Fatalf("renewed %s too soon", req.GetJobId())
	case <-time.After(50 * time.Millisecond):
	}
}

func renewal(t *testing.T, hub *renewalHub) *agentpb.StoreCredentialsRequest {
	t.Helper()
	select {
	case req := <-hub.asked:
		return req
	case <-time.After(2 * time.Second):
		t.Fatal("no renewal")
		return nil
	}
}

func storeSpec(id string, expires time.Time, generation int) jobspec.JobSpec {
	return jobspec.JobSpec{ID: id, Env: map[string]string{
		jobspec.EnvStoreExpires: strconv.FormatInt(expires.Unix(), 10), checkpoint.EnvGeneration: strconv.Itoa(generation)}}
}

// A job that outlives its first credentials keeps working: the agent asks
// the controller for newer ones at three quarters of each life (at its lease
// generation), holds them for the job and for saving its log and outputs,
// and asks no more once the job no longer runs here.
func TestStoreCredentialsAreRenewedBeforeTheyEnd(t *testing.T) {
	var running atomic.Bool
	running.Store(true)
	hub, clock := newRenewalHub(t, func(string) bool { return running.Load() })
	start := clock.Now()
	hub.renewer.Track(storeSpec("job-1", start.Add(time.Hour), 3))
	parked(t, clock, 1)

	clock.Advance(44 * time.Minute)
	noRenewal(t, hub)
	if hub.renewer.Renewed("job-1") != nil {
		t.Fatal("renewed credentials before any renewal")
	}
	clock.Advance(time.Minute)
	if req := renewal(t, hub); req.GetJobId() != "job-1" || req.GetGeneration() != 3 {
		t.Fatalf("renewal = %v, want job-1 at generation 3", req)
	}
	parked(t, clock, 1)
	held := hub.renewer.Renewed("job-1")
	if held[objectput.EnvAccessKeyID] != "ASIA-1" || held[objectput.EnvSessionToken] != "token" {
		t.Fatalf("held for the log and outputs = %v", held)
	}
	keys, err := hub.renewer.Current(context.Background(), "job-1")
	if err != nil || keys.AccessKeyID != "ASIA-1" || hub.issued.Load() != 1 {
		t.Fatalf("the job asks: %+v %v (issued %d), want the held ones, no renewal", keys, err, hub.issued.Load())
	}

	// The next renewal is three quarters into the new life.
	clock.Advance(44 * time.Minute)
	noRenewal(t, hub)
	clock.Advance(time.Minute)
	renewal(t, hub)
	parked(t, clock, 1)

	running.Store(false)
	clock.Advance(time.Hour)
	noRenewal(t, hub)
	for deadline := time.Now().Add(2 * time.Second); hub.renewer.Renewed("job-1") != nil; {
		if time.Now().After(deadline) {
			t.Fatal("a job that ended is still renewed")
		}
		time.Sleep(time.Millisecond)
	}
}

// An agent that restarted under a running job does not know it: the job's
// first ask renews it (at any generation: the controller checks the lease
// on this machine), and from then on it is renewed like any other.
func TestStoreCredentialsOfAJobTheAgentDidNotSendAreRenewedWhenItAsks(t *testing.T) {
	hub, clock := newRenewalHub(t, func(string) bool { return true })
	keys, err := hub.renewer.Current(context.Background(), "job-9")
	if err != nil || keys.AccessKeyID != "ASIA-1" || !keys.Expires.Equal(clock.Now().Add(time.Hour)) {
		t.Fatalf("Current = %+v %v", keys, err)
	}
	if req := renewal(t, hub); req.GetJobId() != "job-9" || req.GetGeneration() != 0 {
		t.Fatalf("renewal = %v, want job-9 at generation 0", req)
	}
	parked(t, clock, 1)
	clock.Advance(45 * time.Minute)
	renewal(t, hub)
}

// A job whose lease here is gone gets nothing more, and is forgotten.
func TestStoreCredentialsOfAJobThatMovedAreNotRenewed(t *testing.T) {
	hub, clock := newRenewalHub(t, func(string) bool { return true })
	hub.refusal = v1.SpawnLeaseNotLive
	_, err := hub.renewer.Current(context.Background(), "job-2")
	if !errors.Is(err, errStoreGone) {
		t.Fatalf("Current = %v, want errStoreGone", err)
	}
	renewal(t, hub)
	hub.renewer.Track(storeSpec("job-3", clock.Now().Add(time.Hour), 1))
	parked(t, clock, 1)
	clock.Advance(45 * time.Minute)
	renewal(t, hub)
	for deadline := time.Now().Add(2 * time.Second); ; {
		hub.renewer.mu.Lock()
		_, tracked := hub.renewer.jobs["job-3"]
		hub.renewer.mu.Unlock()
		if !tracked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("a job the hub renews no more is still tracked")
		}
		time.Sleep(time.Millisecond)
	}
	noRenewal(t, hub)
}

// The job asks its agent for its newest store credentials with its own
// token: another job's token gets nothing, a job the hub renews no more is
// told so for good (409), and a hub that did not answer is asked again (503,
// which the SDK retries). The answer is never cached.
func TestAJobGetsItsStoreCredentialsFromItsAgent(t *testing.T) {
	spool, err := reportspool.Open(context.Background(), reportspool.Config{Path: filepath.Join(t.TempDir(), "reports.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	token, err := spool.IssueToken(context.Background(), "job-1")
	if err != nil {
		t.Fatal(err)
	}
	other, _ := spool.IssueToken(context.Background(), "job-2")
	server := newReportServer(spool, logr.Discard(), nil)
	var answer error
	server.store = func(_ context.Context, jobID string) (backend.StoreKeys, error) {
		if answer != nil {
			return backend.StoreKeys{}, answer
		}
		return backend.StoreKeys{AccessKeyID: "ASIA-" + jobID, SecretAccessKey: "s", SessionToken: "t", Expires: time.Unix(1760003600, 0)}, nil
	}
	ask := func(bearer string) *captureResponse {
		req, _ := http.NewRequest(http.MethodPost, "http://localhost/v1/store-credentials", strings.NewReader(`{"job_id":"job-1"}`))
		req.Header.Set("Authorization", "Bearer "+bearer)
		rec := &captureResponse{}
		server.handleStoreCredentials(rec, req)
		return rec
	}
	if rec := ask(other); rec.status != http.StatusUnauthorized {
		t.Fatalf("another job's token = %d %s", rec.status, rec.buf.String())
	}
	rec := ask(token)
	var got map[string]string
	if err := json.Unmarshal(rec.buf.Bytes(), &got); rec.status != http.StatusOK || err != nil {
		t.Fatalf("its own token = %d %s", rec.status, rec.buf.String())
	}
	if got["accessKeyId"] != "ASIA-job-1" || got["sessionToken"] != "t" || got["expires"] != "2025-10-09T09:53:20Z" {
		t.Fatalf("answer = %v", got)
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Error("an answer that carries credentials may be cached")
	}
	answer = fmt.Errorf("%w: the job's lease here is gone", errStoreGone)
	if rec := ask(token); rec.status != http.StatusConflict || !strings.Contains(rec.buf.String(), v1.SpawnLeaseNotLive) {
		t.Fatalf("a job renewed no more = %d %s", rec.status, rec.buf.String())
	}
	answer = errors.New("no answer from the controller in 45s")
	if rec := ask(token); rec.status != http.StatusServiceUnavailable {
		t.Fatalf("the hub away = %d %s", rec.status, rec.buf.String())
	}
}
