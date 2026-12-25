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
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"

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

// codeRemembered is how many bundles an agent with no directory for them has
// in memory: the core and the projects its Workspace calls now, each what a
// job carries at most (under 1 MiB).
const codeRemembered = 8

// heldDir holds a file per job given kept bundles, naming their digests, one a
// line: a bundle a running job uses is never swept, however long the job
// runs, and across a restart of the agent.
const heldDir = ".jobs"

// codeKeeper keeps the code bundles jobs name by their digest
// (source.pythonPathRefs: the SDK's core) on the machine, once each: asked
// of the hub over the control stream the first time a job names one,
// checked against the digest in its name, and unpacked in a directory of
// that digest, which the job has first on its PYTHONPATH. The core travelled
// whole in every Submit, was unpacked in every job's folder, and compiled
// again by every job (2026-12-05). A bundle no running job named for
// codeKeptFor is removed.
type codeKeeper struct {
	// root is where the bundles are unpacked. Empty, a job's bundles go in its
	// inline code (a cluster's pods see no machine directory), and the last
	// ones stay in memory (recent).
	root    string
	running func(jobID string) bool
	now     func() time.Time
	logger  Logger
	asks    *asker[*agentpb.CodeAck]

	mu     sync.Mutex
	swept  time.Time
	recent []codeBundle // the last used at the end
	// bringing makes one first fetch of a bundle at a time: two first jobs of
	// the same core ask the hub once, and never write the same directory.
	bringing singleflight.Group
	// using is held to hold bundles for a job, and whole by a sweep: one is
	// never removed once a job holds it.
	using sync.RWMutex
}

type codeBundle struct {
	digest string
	data   []byte
}

func newCodeKeeper(root string, running func(string) bool, logger Logger) *codeKeeper {
	return &codeKeeper{root: root, running: running, now: time.Now, logger: logger,
		asks: newAsker[*agentpb.CodeAck](codeAskTimeout)}
}

func (k *codeKeeper) setSender(sender *streamSender) { k.asks.setSender(sender) }

func (k *codeKeeper) HandleAck(ack *agentpb.CodeAck) { k.asks.answer(ack) }

// Prepare gives spec the bundles its source.pythonPathRefs name: the
// directories the machine keeps them unpacked in (spec.PythonPathDirs), or,
// with no root, the bundles with the job's own inline code unpacked after
// them.
func (k *codeKeeper) Prepare(ctx context.Context, spec jobspec.JobSpec) (jobspec.JobSpec, error) {
	refs := spec.Source.PythonPathRefs
	spec.PythonPathDirs = nil
	if len(refs) == 0 {
		return spec, nil
	}
	digests := make([]string, len(refs))
	for i, ref := range refs {
		var err error
		if digests[i], err = digestOf(ref); err != nil {
			return spec, err
		}
	}
	if k.root == "" {
		return k.joined(ctx, spec, digests)
	}
	if err := k.hold(spec.ID, digests); err != nil {
		return spec, err
	}
	dirs, err := each(refs, func(i int) (string, error) { return k.dir(ctx, spec.ID, refs[i], digests[i]) })
	if err != nil {
		return spec, err
	}
	spec.PythonPathDirs = dirs
	k.sweep()
	return spec, nil
}

// each is what get gives for each of refs, asked at once. One that fails does
// not cut the others short: another job may be waiting for them.
func each[T any](refs []string, get func(i int) (T, error)) ([]T, error) {
	out := make([]T, len(refs))
	var all errgroup.Group
	for i := range refs {
		all.Go(func() (err error) {
			out[i], err = get(i)
			return err
		})
	}
	return out, all.Wait()
}

// joined is spec with the bundles its source names and its own inline code
// in one inline source.
func (k *codeKeeper) joined(ctx context.Context, spec jobspec.JobSpec, digests []string) (jobspec.JobSpec, error) {
	refs := spec.Source.PythonPathRefs
	parts, err := each(refs, func(i int) ([]byte, error) { return k.data(ctx, spec.ID, refs[i], digests[i]) })
	if err != nil {
		return spec, err
	}
	own, err := base64.StdEncoding.DecodeString(spec.Source.Inline)
	if len(own) > 0 {
		parts = append(parts, own)
	}
	var data []byte
	if err == nil {
		data, err = jobsource.Overlay(parts...)
	}
	if err != nil {
		return spec, backend.Classified(backend.ErrInvalid, fmt.Errorf("the job's inline code over %s: %w", strings.Join(refs, ", "), err))
	}
	spec.Source.PythonPathRefs, spec.Source.Inline = nil, base64.StdEncoding.EncodeToString(data)
	return spec, nil
}

// data is the bundle of digest, for job jobID: asked of the hub when it is not
// among the last ones used.
func (k *codeKeeper) data(ctx context.Context, jobID, ref, digest string) ([]byte, error) {
	if data := k.remembered(digest); data != nil {
		return data, nil
	}
	brought, err, _ := k.bringing.Do(digest, func() (any, error) {
		if data := k.remembered(digest); data != nil {
			return data, nil
		}
		data, err := k.fetch(ctx, jobID, ref, digest)
		if err == nil {
			k.remember(digest, data)
		}
		return data, err
	})
	if err != nil {
		return nil, err
	}
	return brought.([]byte), nil
}

// remembered is the bundle of digest if it is in memory, the last used now.
func (k *codeKeeper) remembered(digest string) []byte {
	k.mu.Lock()
	defer k.mu.Unlock()
	i := slices.IndexFunc(k.recent, func(b codeBundle) bool { return b.digest == digest })
	if i < 0 {
		return nil
	}
	found := k.recent[i]
	k.recent = append(slices.Delete(k.recent, i, i+1), found)
	return found.data
}

func (k *codeKeeper) remember(digest string, data []byte) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if len(k.recent) == codeRemembered {
		k.recent = slices.Delete(k.recent, 0, 1)
	}
	k.recent = append(k.recent, codeBundle{digest, data})
}

// digestOf is the hex SHA-256 a bundle's name carries. The name comes from
// the hub, and becomes a path on the machine: nothing else is taken.
func digestOf(ref string) (string, error) {
	digest, ok := strings.CutPrefix(ref, v1.SourceBundlePrefix)
	if _, err := hex.DecodeString(digest); !ok || len(digest) != 2*sha256.Size || err != nil || strings.ToLower(digest) != digest {
		return "", backend.Classified(backend.ErrInvalid, fmt.Errorf("source.pythonPathRefs %q is no code bundle's name", ref))
	}
	return digest, nil
}

// dir is where the bundle of digest is unpacked, for job jobID, which holds it
// (hold): asked of the hub and unpacked the first time.
func (k *codeKeeper) dir(ctx context.Context, jobID, ref, digest string) (string, error) {
	dir := filepath.Join(k.root, digest)
	if k.kept(dir) {
		return dir, nil
	}
	_, err, _ := k.bringing.Do(digest, func() (any, error) {
		if k.kept(dir) {
			return nil, nil
		}
		data, err := k.fetch(ctx, jobID, ref, digest)
		if err != nil {
			return nil, err
		}
		return nil, k.unpack(data, ref, dir)
	})
	return dir, err
}

// unpack puts the bundle's files at dir.
func (k *codeKeeper) unpack(data []byte, ref, dir string) error {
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
		return fmt.Errorf("keep code bundle %s: %w", ref, err)
	}
	return nil
}

// kept reports whether the machine has the bundle unpacked at dir, and marks
// it used now.
func (k *codeKeeper) kept(dir string) bool {
	now := k.now()
	return os.Chtimes(dir, now, now) == nil
}

// hold records, before it looks for them, that job jobID uses the bundles of
// digests: no sweep removes one from then on.
func (k *codeKeeper) hold(jobID string, digests []string) error {
	k.using.RLock()
	defer k.using.RUnlock()
	// The root the jobs' users pass through and do not list: a bundle may
	// hold a Workspace's project, and only its jobs know its digest. Who uses
	// what is the agent's.
	held := filepath.Join(k.root, heldDir)
	err := os.MkdirAll(k.root, 0o711)
	if err == nil {
		err = os.MkdirAll(held, 0o700)
	}
	if err == nil {
		err = os.WriteFile(filepath.Join(held, filepath.Base(jobID)), []byte(strings.Join(digests, "\n")), 0o600)
	}
	if err != nil {
		return fmt.Errorf("keep code bundles in %s: %w", k.root, err)
	}
	return nil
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
		if digests, err := os.ReadFile(path); err == nil {
			for _, digest := range strings.Split(string(digests), "\n") {
				held[digest] = true
			}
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
