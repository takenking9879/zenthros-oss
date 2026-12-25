// SPDX-License-Identifier: Apache-2.0

package systemd

import (
	"context"
	"sync"

	"github.com/takenking9879/zenthros-oss/operator/pkg/fault"
)

// reloadQueue makes systemd reload its configuration once for all the unit
// files written or removed while the reload before ran. systemd serves
// reloads one at a time, and each reparses every unit: the agent cancels
// four jobs at once (orderedLaneWidth), and each cancel's own reload queued
// behind the other three, 1–2 s a job on a VM with a Workspace's jobs.
//
// A caller is answered by a reload that started after it asked, so a unit
// file written before asking is read; the callers who ask while one runs
// share the next. The reload runs on its own, bounded as a compensation is
// (fault.Cleanup): a caller that gives up does not stop it for the others
// who share it.
type reloadQueue struct {
	mu      sync.Mutex
	running bool
	next    *reloadRound
}

// reloadRound is one reload and the callers it answers.
type reloadRound struct {
	done chan struct{}
	err  error
}

// do asks for a reload and waits for it.
func (r *reloadQueue) do(ctx context.Context, reload func(context.Context) error) error {
	return r.ask(ctx, reload).wait(ctx)
}

// ask joins the next reload, starting one when none runs.
func (r *reloadQueue) ask(ctx context.Context, reload func(context.Context) error) *reloadRound {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.next == nil {
		r.next = &reloadRound{done: make(chan struct{})}
	}
	round := r.next
	if !r.running {
		r.running = true
		go r.serve(ctx, reload)
	}
	return round
}

func (round *reloadRound) wait(ctx context.Context) error {
	select {
	case <-round.done:
		return round.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// serve runs the reloads asked for until none is, each on a context of its
// own made from the one of the caller who started serving.
func (r *reloadQueue) serve(asked context.Context, reload func(context.Context) error) {
	r.mu.Lock()
	for r.next != nil {
		round := r.next
		r.next = nil
		r.mu.Unlock()
		ctx, cancel := fault.Cleanup(asked)
		round.err = reload(ctx)
		cancel()
		close(round.done)
		r.mu.Lock()
	}
	r.running = false
	r.mu.Unlock()
}
