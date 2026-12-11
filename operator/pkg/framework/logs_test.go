// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
)

// scripted is a PodLogs that sends each container's chunks and records
// what each read asked.
type scripted struct {
	mu     sync.Mutex
	chunks map[string][]backend.LogChunk
	asked  map[string]backend.LogRequest
}

func (s *scripted) logs(_ context.Context, pod *corev1.Pod, container string, req backend.LogRequest) (<-chan backend.LogChunk, error) {
	key := pod.Name + "/" + container
	s.mu.Lock()
	s.asked[key] = req
	s.mu.Unlock()
	out := make(chan backend.LogChunk, len(s.chunks[key]))
	for _, c := range s.chunks[key] {
		out <- c
	}
	close(out)
	return out, nil
}

func podsOf(containers map[string][]string) []corev1.Pod {
	var pods []corev1.Pod
	for name, cs := range containers {
		p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}}
		for _, c := range cs {
			p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: c})
		}
		pods = append(pods, p)
	}
	return pods
}

func read(t *testing.T, s *scripted, pods []corev1.Pod, req backend.LogRequest) []backend.LogChunk {
	t.Helper()
	in := LogInput{Object: widget(), PodLogs: s.logs, Logger: logr.Discard(),
		Pods: func(context.Context) ([]corev1.Pod, error) { return pods, nil }}
	ch, err := registryOf(t, Adapters{}).Logs(context.Background(), in, req)
	if err != nil {
		t.Fatal(err)
	}
	var got []backend.LogChunk
	for c := range ch {
		got = append(got, c)
	}
	return got
}

// The pods source's cursor is each container's own: every chunk's covers it
// and every chunk before it, whatever order the containers' lines came in;
// a read that goes on after it asks each container for what follows its
// own, and a container the cursor does not name (a new replica) for all of
// it.
func TestThePodsCursorIsEachContainers(t *testing.T) {
	s := &scripted{asked: map[string]backend.LogRequest{}, chunks: map[string][]backend.LogChunk{
		"w-0/main":  {{Data: []byte("a1\n"), Cursor: "a@1"}, {Data: []byte("a2\n"), Cursor: "a@2"}},
		"w-1/main":  {{Data: []byte("b1\n"), Cursor: "b@1"}},
		"w-1/agent": {{Data: []byte("c1\n"), Cursor: "c@1"}},
	}}
	pods := podsOf(map[string][]string{"w-0": {"main"}, "w-1": {"main", "agent"}})
	chunks := read(t, s, pods, backend.LogRequest{TailLines: -1})
	last := map[string]string{}
	for _, c := range chunks {
		line := string(c.Data)
		key, _, _ := strings.Cut(strings.TrimPrefix(line, "["), "] ")
		last[key] = map[string]string{"a1\n": "a@1", "a2\n": "a@2", "b1\n": "b@1", "c1\n": "c@1"}[line[strings.Index(line, "] ")+2:]]
		at, err := parsePodsCursor(c.Cursor)
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range last {
			if at[k] != v {
				t.Fatalf("after %q the cursor says %v: it does not cover %s's %s", line, at, k, v)
			}
		}
	}
	if len(chunks) != 4 {
		t.Fatalf("%d chunks, want 4", len(chunks))
	}

	// Go on after the first chunk's cursor, with a replica that is new.
	first, _ := parsePodsCursor(chunks[0].Cursor)
	pods = append(pods, podsOf(map[string][]string{"w-2": {"main"}})...)
	read(t, s, pods, backend.LogRequest{After: chunks[0].Cursor})
	for key, req := range s.asked {
		if at, ok := first[key]; ok {
			if req.After != at {
				t.Errorf("%s went on after %q, want its own %q", key, req.After, at)
			}
			continue
		}
		if req.After != "" || req.History() != backend.AllHistory {
			t.Errorf("%s, which the cursor does not name, asked %+v: none of it was sent, all of it is new", key, req)
		}
	}
	if _, err := registryOf(t, Adapters{}).Logs(context.Background(), LogInput{Object: widget()}, backend.LogRequest{After: "api:2026"}); err == nil {
		t.Fatal("another source's cursor was taken")
	}
}

// A container's cursor goes with the line that ends its chunk, and only when
// the chunk ends a line: the start of a line not sent yet is after it.
func TestACursorNeverCoversHalfALine(t *testing.T) {
	s := &scripted{asked: map[string]backend.LogRequest{}, chunks: map[string][]backend.LogChunk{
		"w-0/main": {{Data: []byte("x\nab"), Cursor: "c@1"}, {Data: []byte("c\n"), Cursor: "c@2"}},
	}}
	chunks := read(t, s, podsOf(map[string][]string{"w-0": {"main"}}), backend.LogRequest{TailLines: -1})
	if len(chunks) != 2 || string(chunks[0].Data) != "[w-0/main] x\n" || string(chunks[1].Data) != "[w-0/main] abc\n" {
		t.Fatalf("chunks = %+v", chunks)
	}
	if chunks[0].Cursor != "" {
		t.Fatalf("the line before a half line carries a cursor: %q", chunks[0].Cursor)
	}
	if at, _ := parsePodsCursor(chunks[1].Cursor); at["w-0/main"] != "c@2" {
		t.Fatalf("the completed line's cursor = %v", at)
	}
}

// A line carries its pod and container: with the longest names Kubernetes
// allows, a piece of a long line still fits one chunk.
func TestALongLineFitsTheGatewaysChunk(t *testing.T) {
	prefix := LinePrefix(strings.Repeat("p", 253), strings.Repeat("c", 63))
	if n := len(prefix) + backend.MaxLogLine + len("\n"); n > backend.MaxLogChunk {
		t.Fatalf("a piece is %d bytes, past the %d the Gateway takes", n, backend.MaxLogChunk)
	}
}
