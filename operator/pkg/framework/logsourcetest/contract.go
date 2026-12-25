// SPDX-License-Identifier: Apache-2.0

// Package logsourcetest is what every log source promises (the pods source
// and each framework's adapter), one test each source's package runs on a
// workload it fakes (R2).
package logsourcetest

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
)

// World is a workload whose log a source reads, as the source's test fakes
// it.
type World interface {
	// Input is what the agent gives the source for the workload's object.
	Input() framework.LogInput
	// Write adds text, whole lines, to the workload's log.
	Write(text string)
	// End ends the workload: a read that follows ends once it sent every line.
	End()
	// Down makes what the source reads from answer nothing.
	Down()
	// Line is how the source shows a line the workload wrote.
	Line(text string) string
}

// patience bounds every wait: a source that keeps a read open longer has
// hung.
const patience = 10 * time.Second

// Contract checks source's promises, each on a world of its own:
//   - a read that does not follow sends the log there is, and ends;
//   - TailLines is the log's last lines;
//   - a read that follows sends each line once, as it comes, and ends with
//     the workload;
//   - every cursor a chunk carries goes on right after that chunk: a read
//     after it sends what came after, nothing twice and nothing missed;
//   - a cursor the source never wrote is backend.ErrInvalid;
//   - a read that does not follow ends when what the source reads from
//     answers nothing.
func Contract(t *testing.T, source framework.LogSource, newWorld func(t *testing.T) World) {
	t.Helper()
	all := backend.LogRequest{TailLines: -1, HistoryBytes: backend.AllHistory}

	t.Run("a read that does not follow sends the log and ends", func(t *testing.T) {
		w := newWorld(t)
		w.Write("one\ntwo\n")
		got, _ := read(t, source, w, all)
		if want := w.Line("one\n") + w.Line("two\n"); got != want {
			t.Fatalf("read %q, want %q", got, want)
		}
	})

	t.Run("the tail is the last lines", func(t *testing.T) {
		w := newWorld(t)
		w.Write("one\ntwo\nthree\n")
		got, _ := read(t, source, w, backend.LogRequest{TailLines: 1})
		if want := w.Line("three\n"); got != want {
			t.Fatalf("the last line read %q, want %q", got, want)
		}
	})

	t.Run("a read that follows sends each line once and ends with the workload", func(t *testing.T) {
		w := newWorld(t)
		w.Write("one\n")
		ctx, cancel := context.WithTimeout(context.Background(), 3*patience)
		defer cancel()
		follow := all
		follow.Follow = true
		chunks, err := source.Logs(ctx, w.Input(), follow)
		if err != nil {
			t.Fatal(err)
		}
		var got strings.Builder
		until := func(want string) {
			t.Helper()
			deadline := time.After(patience)
			for !strings.HasSuffix(got.String(), want) {
				select {
				case chunk, ok := <-chunks:
					if !ok {
						t.Fatalf("the read ended at %q before %q", got.String(), want)
					}
					got.Write(chunk.Data)
				case <-deadline:
					t.Fatalf("after %s the read had %q, not %q", patience, got.String(), want)
				}
			}
		}
		until(w.Line("one\n"))
		w.Write("two\n")
		until(w.Line("two\n"))
		w.End()
		rest := drain(t, chunks)
		if got.WriteString(rest); got.String() != w.Line("one\n")+w.Line("two\n") {
			t.Fatalf("a follow read %q", got.String())
		}
	})

	t.Run("a cursor goes on right after its chunk", func(t *testing.T) {
		w := newWorld(t)
		w.Write("one\ntwo\n")
		_, chunks := read(t, source, w, all)
		w.Write("three\n")
		whole := w.Line("one\n") + w.Line("two\n") + w.Line("three\n")
		sent := ""
		cursors := 0
		for _, chunk := range chunks {
			sent += string(chunk.Data)
			if chunk.Cursor == "" {
				continue
			}
			cursors++
			after := all
			after.After = chunk.Cursor
			got, _ := read(t, source, w, after)
			if want := strings.TrimPrefix(whole, sent); got != want {
				t.Fatalf("after the cursor of %q the read sent %q, want %q", sent, got, want)
			}
		}
		if cursors == 0 {
			t.Fatal("no chunk carries a cursor: a read that lost its connection starts over")
		}
	})

	t.Run("a cursor the source never wrote is invalid", func(t *testing.T) {
		w := newWorld(t)
		w.Write("one\n")
		bad := all
		bad.After = "not-a-cursor"
		ctx, cancel := context.WithTimeout(context.Background(), patience)
		defer cancel()
		if _, err := source.Logs(ctx, w.Input(), bad); !errors.Is(err, backend.ErrInvalid) {
			t.Fatalf("a cursor the source never wrote: err = %v, want backend.ErrInvalid", err)
		}
	})

	t.Run("a read that does not follow ends when nothing answers", func(t *testing.T) {
		w := newWorld(t)
		w.Write("one\n")
		w.Down()
		ctx, cancel := context.WithTimeout(context.Background(), 3*patience)
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			if chunks, err := source.Logs(ctx, w.Input(), all); err == nil {
				for range chunks {
				}
			}
		}()
		select {
		case <-done:
		case <-time.After(patience):
			t.Fatalf("a read that does not follow was still open %s after what it reads from went down", patience)
		}
	})
}

// read is one read of the whole: what it sent, and its chunks.
func read(t *testing.T, source framework.LogSource, w World, req backend.LogRequest) (string, []backend.LogChunk) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*patience)
	defer cancel()
	chunks, err := source.Logs(ctx, w.Input(), req)
	if err != nil {
		t.Fatal(err)
	}
	var sent []backend.LogChunk
	var text strings.Builder
	deadline := time.After(patience)
	for {
		select {
		case chunk, ok := <-chunks:
			if !ok {
				return text.String(), sent
			}
			sent = append(sent, chunk)
			text.Write(chunk.Data)
		case <-deadline:
			t.Fatalf("a read was still open after %s with %q", patience, text.String())
		}
	}
}

// drain is the rest of chunks, which must end.
func drain(t *testing.T, chunks <-chan backend.LogChunk) string {
	t.Helper()
	var text strings.Builder
	deadline := time.After(patience)
	for {
		select {
		case chunk, ok := <-chunks:
			if !ok {
				return text.String()
			}
			text.Write(chunk.Data)
		case <-deadline:
			t.Fatalf("the workload ended and the read was still open after %s", patience)
		}
	}
}

// Container is one container's log as the agent's PodLogs reads it: its
// cursor is a byte offset, a read that follows ends with End, and Down
// makes every read fail.
type Container struct {
	mu      sync.Mutex
	text    string
	ended   bool
	down    bool
	changed chan struct{}
}

// NewContainer is a container that wrote nothing yet.
func NewContainer() *Container {
	return &Container{changed: make(chan struct{})}
}

// Write adds text to the container's log.
func (c *Container) Write(text string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.text += text
	c.wake()
}

// End ends the container.
func (c *Container) End() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ended = true
	c.wake()
}

// Down makes every read fail.
func (c *Container) Down() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.down = true
	c.wake()
}

func (c *Container) wake() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// PodLogs reads the container as framework.PodLogs does.
func (c *Container) PodLogs(ctx context.Context, _ *corev1.Pod, _ string, req backend.LogRequest) (<-chan backend.LogChunk, error) {
	c.mu.Lock()
	down, text := c.down, c.text
	c.mu.Unlock()
	if down {
		return nil, errors.New("dial tcp: connection refused")
	}
	at := 0
	switch {
	case req.After != "":
		n, err := strconv.Atoi(strings.TrimPrefix(req.After, "c:"))
		if err != nil || !strings.HasPrefix(req.After, "c:") || n > len(text) {
			return nil, backend.Classified(backend.ErrInvalid, fmt.Errorf("cursor %q", req.After))
		}
		at = n
	case req.TailLines >= 0:
		lines := strings.SplitAfter(text, "\n")
		lines = lines[:len(lines)-1]
		at = len(text) - len(strings.Join(lines[max(len(lines)-req.TailLines, 0):], ""))
	}
	out := make(chan backend.LogChunk, 16)
	go func() {
		defer close(out)
		for {
			c.mu.Lock()
			text, ended, down, changed := c.text, c.ended, c.down, c.changed
			c.mu.Unlock()
			if at < len(text) {
				select {
				case out <- backend.LogChunk{Stream: "stdout", Data: []byte(text[at:]), Timestamp: time.Now(), Cursor: "c:" + strconv.Itoa(len(text))}:
				case <-ctx.Done():
					return
				}
				at = len(text)
			}
			if !req.Follow || ended || down {
				return
			}
			select {
			case <-changed:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}
