// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/checkpoint"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/objectput"
)

// storeRenewalTimeout bounds how long a renewal waits for the controller:
// the gateway gives it 30 s, and the answer needs to travel back.
const storeRenewalTimeout = 45 * time.Second

// storeRetry is how soon a renewal the hub could not answer is asked again.
const storeRetry = time.Minute

// errStoreGone is a job the hub renews nothing for any more: it ended, or
// runs elsewhere now.
var errStoreGone = errors.New("the hub renews this job's store credentials no more")

// storeRenewer keeps the hub's store credentials of the jobs that hold
// them (sealed into their send, ZENTHROS_STORE_EXPIRES) working while they
// run here: at three quarters of each one's life it asks the controller for
// newer ones, sealed to this machine, and holds them. They are what the job
// asks for (POST /v1/store-credentials) and what its log and its outputs
// are saved with. A job the renewer does not know (an agent restarted under
// it) is renewed when it asks.
type storeRenewer struct {
	// open decrypts what the controller sealed to this machine.
	open func(ciphertext string) ([]byte, error)
	// running says whether the job still runs here.
	running func(jobID string) bool
	now     func() time.Time
	after   func(time.Duration) <-chan time.Time
	logger  Logger

	mu      sync.Mutex
	sender  *streamSender
	pending map[string]chan *agentpb.StoreCredentialsAck
	jobs    map[string]*storeJob
}

type storeJob struct {
	generation int64
	// got is when the credentials the job holds now arrived, expires when
	// they stop working.
	got, expires time.Time
	// keys are the newest renewed ones; nil until the first renewal.
	keys    *backend.StoreKeys
	looping bool
	done    chan struct{}
}

// renewAt is three quarters of the life of what the job holds.
func (j *storeJob) renewAt() time.Time {
	return j.got.Add(j.expires.Sub(j.got) * 3 / 4)
}

func newStoreRenewer(open func(string) ([]byte, error), running func(string) bool, logger Logger) *storeRenewer {
	return &storeRenewer{open: open, running: running, now: time.Now, after: time.After, logger: logger,
		pending: map[string]chan *agentpb.StoreCredentialsAck{}, jobs: map[string]*storeJob{}}
}

func (r *storeRenewer) setSender(sender *streamSender) {
	r.mu.Lock()
	r.sender = sender
	pending := r.pending
	r.pending = map[string]chan *agentpb.StoreCredentialsAck{}
	r.mu.Unlock()
	if sender == nil {
		for _, ch := range pending {
			close(ch)
		}
	}
}

// Track starts renewing the job's credentials, which expire at
// spec.Env[EnvStoreExpires]; a spec without them is nothing to renew. A
// resend (a new lease generation) only updates the generation the job asks
// with: what the job holds is what it got first, or renewed since.
func (r *storeRenewer) Track(spec jobspec.JobSpec) {
	expires, err := strconv.ParseInt(spec.Env[jobspec.EnvStoreExpires], 10, 64)
	if err != nil {
		return
	}
	generation, _ := strconv.ParseInt(spec.Env[checkpoint.EnvGeneration], 10, 64)
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[spec.ID]
	if !ok {
		job = &storeJob{got: r.now(), expires: time.Unix(expires, 0), done: make(chan struct{})}
		r.jobs[spec.ID] = job
	}
	job.generation = generation
	if !job.looping {
		job.looping = true
		go r.loop(spec.ID, job)
	}
}

// Forget stops renewing for a job that no longer runs here.
func (r *storeRenewer) Forget(jobID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if job, ok := r.jobs[jobID]; ok {
		close(job.done)
		delete(r.jobs, jobID)
	}
}

// loop renews at three quarters of each life, again a minute after a
// renewal the hub could not answer, until the job is gone.
func (r *storeRenewer) loop(jobID string, job *storeJob) {
	for {
		r.mu.Lock()
		wait := job.renewAt().Sub(r.now())
		r.mu.Unlock()
		if wait > 0 {
			select {
			case <-r.after(wait):
			case <-job.done:
				return
			}
		}
		if !r.running(jobID) {
			r.Forget(jobID)
			return
		}
		if _, err := r.renew(context.Background(), jobID, job); err != nil {
			if errors.Is(err, errStoreGone) {
				r.logger.Info("store credentials no longer renewed", "job_id", jobID, "reason", err.Error())
				r.Forget(jobID)
				return
			}
			r.logger.Error(err, "store credentials not renewed; asking again", "job_id", jobID)
			select {
			case <-r.after(storeRetry):
			case <-job.done:
				return
			}
		}
	}
}

// Current is the job's newest credentials, renewed now when what it holds
// is past three quarters of its life (or the renewer did not know the job).
func (r *storeRenewer) Current(ctx context.Context, jobID string) (backend.StoreKeys, error) {
	r.mu.Lock()
	job, ok := r.jobs[jobID]
	if ok && job.keys != nil && r.now().Before(job.renewAt()) {
		keys := *job.keys
		r.mu.Unlock()
		return keys, nil
	}
	if !ok {
		// Not sent through this agent's memory (it restarted): the hub
		// checks the job's lease on this machine at any generation.
		job = &storeJob{done: make(chan struct{})}
	}
	r.mu.Unlock()
	return r.renew(ctx, jobID, job)
}

// Renewed is the job's newest renewed credentials by the names a bucket's
// writer takes, nil before the first renewal: its log and its outputs are
// written with them.
func (r *storeRenewer) Renewed(jobID string) map[string]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	job, ok := r.jobs[jobID]
	if !ok || job.keys == nil {
		return nil
	}
	return map[string]string{objectput.EnvAccessKeyID: job.keys.AccessKeyID,
		objectput.EnvSecretAccessKey: job.keys.SecretAccessKey, objectput.EnvSessionToken: job.keys.SessionToken}
}

// renew asks the controller for the job's newer credentials and holds them.
func (r *storeRenewer) renew(ctx context.Context, jobID string, job *storeJob) (backend.StoreKeys, error) {
	r.mu.Lock()
	generation := job.generation
	r.mu.Unlock()
	ack, err := r.ask(ctx, &agentpb.StoreCredentialsRequest{JobId: jobID, Generation: generation})
	if err != nil {
		return backend.StoreKeys{}, err
	}
	switch ack.GetErrorCode() {
	case "":
	case v1.SpawnLeaseNotLive:
		return backend.StoreKeys{}, fmt.Errorf("%w: %s", errStoreGone, ack.GetError())
	default:
		return backend.StoreKeys{}, fmt.Errorf("%s: %s", ack.GetErrorCode(), ack.GetError())
	}
	raw, err := r.open(ack.GetSealed())
	if err != nil {
		return backend.StoreKeys{}, fmt.Errorf("open the renewed credentials: %w", err)
	}
	var keys backend.StoreKeys
	if err := json.Unmarshal(raw, &keys); err != nil {
		return backend.StoreKeys{}, fmt.Errorf("read the renewed credentials: %w", err)
	}
	keys.Expires = time.Unix(ack.GetExpiresUnix(), 0)
	r.mu.Lock()
	job.keys, job.got, job.expires = &keys, r.now(), keys.Expires
	if _, ok := r.jobs[jobID]; !ok && r.running(jobID) {
		// A job this agent did not know: renewed from now on too.
		r.jobs[jobID] = job
		job.looping = true
		go r.loop(jobID, job)
	}
	r.mu.Unlock()
	return keys, nil
}

// ask sends req and waits for the controller's answer.
func (r *storeRenewer) ask(ctx context.Context, req *agentpb.StoreCredentialsRequest) (*agentpb.StoreCredentialsAck, error) {
	var b [8]byte
	_, _ = rand.Read(b[:])
	req.RequestId = hex.EncodeToString(b[:])
	r.mu.Lock()
	sender := r.sender
	if sender == nil {
		r.mu.Unlock()
		return nil, fmt.Errorf("control stream is down")
	}
	ch := make(chan *agentpb.StoreCredentialsAck, 1)
	r.pending[req.GetRequestId()] = ch
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.pending, req.GetRequestId())
		r.mu.Unlock()
	}()
	if err := sender.Send(&agentpb.RegisterRequest{StoreCredentials: req}); err != nil {
		return nil, err
	}
	select {
	case ack, ok := <-ch:
		if !ok || ack == nil {
			return nil, fmt.Errorf("control stream is down")
		}
		return ack, nil
	case <-r.after(storeRenewalTimeout):
		return nil, fmt.Errorf("no answer from the controller in %s", storeRenewalTimeout)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *storeRenewer) HandleAck(ack *agentpb.StoreCredentialsAck) {
	if ack == nil {
		return
	}
	r.mu.Lock()
	ch, ok := r.pending[ack.GetRequestId()]
	r.mu.Unlock()
	if !ok {
		return
	}
	select {
	case ch <- ack:
	default:
	}
}
