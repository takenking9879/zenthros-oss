// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
)

// asker sends an ask to the controller over the control stream and hands
// its answer back to whoever asked. It decides nothing.
type asker[A interface{ GetRequestId() string }] struct {
	timeout time.Duration
	after   func(time.Duration) <-chan time.Time

	mu      sync.Mutex
	sender  *streamSender
	pending map[string]chan A
}

func newAsker[A interface{ GetRequestId() string }](timeout time.Duration) *asker[A] {
	return &asker[A]{timeout: timeout, after: time.After, pending: map[string]chan A{}}
}

// setSender is the stream asks go on; nil when it is down, which ends every
// ask waiting.
func (k *asker[A]) setSender(sender *streamSender) {
	k.mu.Lock()
	k.sender = sender
	pending := k.pending
	k.pending = map[string]chan A{}
	k.mu.Unlock()
	if sender == nil {
		for _, ch := range pending {
			close(ch)
		}
	}
}

// ask sends the message message makes with a request ID of its own and
// waits for the controller's answer to it.
func (k *asker[A]) ask(ctx context.Context, message func(requestID string) *agentpb.RegisterRequest) (A, error) {
	var none A
	var b [8]byte
	_, _ = rand.Read(b[:])
	id := hex.EncodeToString(b[:])
	k.mu.Lock()
	sender := k.sender
	if sender == nil {
		k.mu.Unlock()
		return none, errors.New("control stream is down")
	}
	ch := make(chan A, 1)
	k.pending[id] = ch
	k.mu.Unlock()
	defer func() {
		k.mu.Lock()
		delete(k.pending, id)
		k.mu.Unlock()
	}()
	if err := sender.Send(message(id)); err != nil {
		return none, err
	}
	select {
	case ack, ok := <-ch:
		if !ok {
			return none, errors.New("control stream is down")
		}
		return ack, nil
	case <-k.after(k.timeout):
		return none, fmt.Errorf("no answer from the controller in %s", k.timeout)
	case <-ctx.Done():
		return none, ctx.Err()
	}
}

// answer hands ack to the ask waiting for it; one nobody waits for is
// dropped.
func (k *asker[A]) answer(ack A) {
	k.mu.Lock()
	ch, ok := k.pending[ack.GetRequestId()]
	k.mu.Unlock()
	if !ok {
		return
	}
	select {
	case ch <- ack:
	default:
	}
}
