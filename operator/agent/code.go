// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobsource"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// codeKeptFor is how long the machine keeps a code bundle no job named.
const codeKeptFor = 7 * 24 * time.Hour

// codeSweepEvery is how often, at most, the kept bundles are swept.
const codeSweepEvery = time.Hour

// codeAskTimeout bounds one ask of the hub for a bundle: a live read of the
// job and of one ConfigMap behind the gateway.
const codeAskTimeout = 45 * time.Second

// heldDir holds a file per job given a kept bundle, naming its digest: a
// bundle a running job uses is never swept, however long the job runs, and
// across a restart of the agent.
const heldDir = ".jobs"

// codeKeeper keeps the code bundles jobs name by their digest
// (source.pythonPathRef: the SDK's core) on the machine, once each: asked
// of the hub over the control stream the first time a job names one,
// checked against the digest in its name, and unpacked in a directory of
// that digest, which the job has first on its PYTHONPATH. The core travelled
// whole in every Submit, was unpacked in every job's folder, and compiled
// again by every job (2026-12-05). A bundle no running job named for
// codeKeptFor is removed.
type codeKeeper struct {
	// root is where the bundles are unpacked; empty keeps none, and a job's
	// bundle goes in its inline code (a cluster's pods see no machine
	// directory).
	root    string
	running func(jobID string) bool
	now     func() time.Time
	logger  Logger
	asks    *asker[*agentpb.CodeAck]

	mu    sync.Mutex
	swept time.Time
	// unpacking makes one bundle's first fetch and unpack at a time: two
	// first jobs of the same core ask the hub once, and never write the
	// same directory.
	unpacking sync.Mutex
	// using is held to take a kept bundle for a job, and whole by a sweep:
	// a bundle is never removed between a job taking it and holding it.
	using sync.RWMutex
}

func newCodeKeeper(root string, running func(string) bool, logger Logger) *codeKeeper {
	return &codeKeeper{root: root, running: running, now: time.Now, logger: logger,
		asks: newAsker[*agentpb.CodeAck](codeAskTimeout)}
}

func (k *codeKeeper) setSender(sender *streamSender) { k.asks.setSender(sender) }

func (k *codeKeeper) HandleAck(ack *agentpb.CodeAck) { k.asks.answer(ack) }

// Prepare gives spec the bundle its source.pythonPathRef names: the
// directory the machine keeps it unpacked in (spec.PythonPathDir), or, with
// no root, the bundle with the job's own inline code unpacked after it.
func (k *codeKeeper) Prepare(ctx context.Context, spec jobspec.JobSpec) (jobspec.JobSpec, error) {
	ref := spec.Source.PythonPathRef
	spec.PythonPathDir = ""
	if ref == "" {
		return spec, nil
	}
	digest, err := digestOf(ref)
	if err != nil {
		return spec, err
	}
	if k.root == "" {
		data, err := k.fetch(ctx, spec.ID, ref, digest)
		if err != nil {
			return spec, err
		}
		if spec.Source.Inline != "" {
			own, err := base64.StdEncoding.DecodeString(spec.Source.Inline)
			if err == nil {
				data, err = jobsource.Overlay(data, own)
			}
			if err != nil {
				return spec, backend.Classified(backend.ErrInvalid, fmt.Errorf("the job's inline code over %s: %w", ref, err))
			}
		}
		spec.Source.PythonPathRef, spec.Source.Inline = "", base64.StdEncoding.EncodeToString(data)
		return spec, nil
	}
	dir, err := k.dir(ctx, spec.ID, ref, digest)
	if err != nil {
		return spec, err
	}
	spec.PythonPathDir = dir
	return spec, nil
}

// digestOf is the hex SHA-256 a bundle's name carries. The name comes from
// the hub, and becomes a path on the machine: nothing else is taken.
func digestOf(ref string) (string, error) {
	digest, ok := strings.CutPrefix(ref, v1.SourceBundlePrefix)
	if _, err := hex.DecodeString(digest); !ok || len(digest) != 2*sha256.Size || err != nil || strings.ToLower(digest) != digest {
		return "", backend.Classified(backend.ErrInvalid, fmt.Errorf("source.pythonPathRef %q is no code bundle's name", ref))
	}
	return digest, nil
}

// dir is where the bundle of digest is unpacked, for job jobID: asked of the
// hub and unpacked the first time.
func (k *codeKeeper) dir(ctx context.Context, jobID, ref, digest string) (string, error) {
	dir := filepath.Join(k.root, digest)
	if kept, err := k.take(jobID, digest, dir); err != nil || kept {
		return dir, err
	}
	k.unpacking.Lock()
	defer k.unpacking.Unlock()
	if kept, err := k.take(jobID, digest, dir); err != nil || kept {
		return dir, err
	}
	data, err := k.fetch(ctx, jobID, ref, digest)
	if err != nil {
		return "", err
	}
	// Unpacked aside, then renamed in whole: a job never sees half of it.
	partial, err := os.MkdirTemp(k.root, ".partial-")
	if err == nil {
		if err = jobsource.Extract(bytes.NewReader(data), partial); err == nil {
			// MkdirTemp's 0700: the jobs' users read it, and only the agent
			// writes it.
			if err = os.Chmod(partial, 0o755); err == nil {
				err = os.Rename(partial, dir)
			}
		}
		if err != nil {
			_ = os.RemoveAll(partial)
		}
	}
	if err != nil {
		return "", fmt.Errorf("keep code bundle %s: %w", ref, err)
	}
	k.sweep()
	if _, err := k.take(jobID, digest, dir); err != nil {
		return "", err
	}
	return dir, nil
}

// take records that job jobID uses the bundle of digest, kept at dir, and
// marks it used now; kept says whether it is there.
func (k *codeKeeper) take(jobID, digest, dir string) (kept bool, err error) {
	k.using.RLock()
	defer k.using.RUnlock()
	// The root the jobs' users pass through; who uses what, the agent's.
	held := filepath.Join(k.root, heldDir)
	if err := os.MkdirAll(k.root, 0o755); err != nil {
		return false, fmt.Errorf("keep code bundles in %s: %w", k.root, err)
	}
	if err := os.MkdirAll(held, 0o700); err != nil {
		return false, fmt.Errorf("keep code bundles in %s: %w", k.root, err)
	}
	if err := os.WriteFile(filepath.Join(held, filepath.Base(jobID)), []byte(digest), 0o600); err != nil {
		return false, fmt.Errorf("keep code bundles in %s: %w", k.root, err)
	}
	now := k.now()
	return os.Chtimes(dir, now, now) == nil, nil
}

// fetch asks the hub for the bundle ref names, for job jobID, and checks it
// is the bytes its digest says. A hub that did not give it is asked again
// by the controller's next Submit.
func (k *codeKeeper) fetch(ctx context.Context, jobID, ref, digest string) ([]byte, error) {
	ack, err := k.asks.ask(ctx, func(id string) *agentpb.RegisterRequest {
		return &agentpb.RegisterRequest{Code: &agentpb.CodeRequest{JobId: jobID, Ref: ref, RequestId: id}}
	})
	if err != nil {
		return nil, fmt.Errorf("%w: ask the hub for code bundle %s: %w", backend.ErrBackendUnavailable, ref, err)
	}
	if ack.GetErrorCode() != "" {
		return nil, fmt.Errorf("%w: the hub gave no code bundle %s: %s %s", backend.ErrBackendUnavailable, ref, ack.GetErrorCode(), ack.GetError())
	}
	if sum := sha256.Sum256(ack.GetData()); hex.EncodeToString(sum[:]) != digest {
		return nil, backend.Classified(backend.ErrInvalid, fmt.Errorf("the hub's code bundle %s is other bytes than its name says", ref))
	}
	return ack.GetData(), nil
}

// sweep removes, at most once per codeSweepEvery, the bundles no running
// job holds and none used for codeKeptFor, and what a fetch cut short left.
func (k *codeKeeper) sweep() {
	now := k.now()
	k.mu.Lock()
	if now.Sub(k.swept) < codeSweepEvery {
		k.mu.Unlock()
		return
	}
	k.swept = now
	k.mu.Unlock()
	k.using.Lock()
	defer k.using.Unlock()
	held := map[string]bool{}
	heldPath := filepath.Join(k.root, heldDir)
	jobs, _ := os.ReadDir(heldPath)
	for _, job := range jobs {
		path := filepath.Join(heldPath, job.Name())
		// A job just given its bundle is not tracked as running until its
		// Submit returns.
		if info, err := job.Info(); err == nil && !k.running(job.Name()) && now.Sub(info.ModTime()) > codeSweepEvery {
			_ = os.Remove(path)
			continue
		}
		if digest, err := os.ReadFile(path); err == nil {
			held[string(digest)] = true
		}
	}
	entries, err := os.ReadDir(k.root)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		info, err := entry.Info()
		if err != nil || name == heldDir || held[name] {
			continue
		}
		stale := strings.HasPrefix(name, ".partial-") && now.Sub(info.ModTime()) > codeSweepEvery
		if stale || (!strings.HasPrefix(name, ".") && now.Sub(info.ModTime()) > codeKeptFor) {
			if err := os.RemoveAll(filepath.Join(k.root, name)); err != nil {
				k.logger.Error(err, "remove a code bundle no job uses", "dir", name)
			}
		}
	}
}
