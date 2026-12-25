// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/takenking9879/zenthros-oss/operator/agent/logfile"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
)

// PodsSource is the log source every agent has: the object's pods.
const PodsSource = "pods"

// ErrNotHere is a source's answer when it has no log for the object (a
// submitter pod that is gone): the next rule that holds is asked.
var ErrNotHere = errors.New("the source has no log for this object")

// LogSource streams an object's log. Its promises are logsourcetest's.
type LogSource interface {
	Logs(ctx context.Context, in LogInput, req backend.LogRequest) (<-chan backend.LogChunk, error)
}

// PodLogs reads one container's log, as the agent does for any pod.
type PodLogs func(ctx context.Context, pod *corev1.Pod, container string, req backend.LogRequest) (<-chan backend.LogChunk, error)

// LogInput is what a source reads: the object, its rule's params read from
// it, and the agent's ways to the object's pods.
type LogInput struct {
	Object *unstructured.Unstructured
	// Params are the rule's, each the text at its path in the object.
	Params map[string]string
	// Container, for the pods source, is the one container of each pod to
	// read; empty, every one.
	Container string
	Pods      func(context.Context) ([]corev1.Pod, error)
	PodLogs   PodLogs
	// Reader reads the cluster live, for a source that looks for the pod
	// whose log it is.
	Reader client.Reader
	Logger logr.Logger
}

// Logs is the object's log: from the source of the first of its profile's
// rules that holds and has it (ErrNotHere), or else its pods. A cursor is
// its source's own: one that another source wrote is not a cursor there.
func (r *Registry) Logs(ctx context.Context, in LogInput, req backend.LogRequest) (<-chan backend.LogChunk, error) {
	if p := r.Of(in.Object.GroupVersionKind().GroupKind()); p != nil {
		for _, rule := range p.Logs {
			if !rule.When.Holds(in.Object.Object) {
				continue
			}
			source := LogSource(podsSource{})
			if rule.Source != PodsSource {
				source = r.adapters.Logs[rule.Source]
			}
			in.Params = map[string]string{}
			for name, path := range rule.Params {
				in.Params[name] = MustPath(path).Text(in.Object.Object)
			}
			in.Container = rule.Container
			chunks, err := source.Logs(ctx, in, req)
			if !errors.Is(err, ErrNotHere) {
				return chunks, err
			}
		}
	}
	in.Params, in.Container = nil, ""
	return podsSource{}.Logs(ctx, in, req)
}

// podsSource streams every container of the object's pods, each line
// prefixed [pod/container] so a job of many replicas reads as one log. The
// history is shared out among them. Its cursor is each container's own, so a
// read that went on after it misses no container's line, nor repeats one.
type podsSource struct{}

// podsCursorPrefix starts a cursor of the pods source.
const podsCursorPrefix = "pods:"

// LinePrefix names the pod and container a line of the pods source comes
// from.
func LinePrefix(pod, container string) string {
	return "[" + pod + "/" + container + "] "
}

func (podsSource) Logs(ctx context.Context, in LogInput, req backend.LogRequest) (<-chan backend.LogChunk, error) {
	after, err := parsePodsCursor(req.After)
	if err != nil {
		return nil, err
	}
	pods, err := in.Pods(ctx)
	if err != nil {
		return nil, err
	}
	if len(pods) == 0 {
		return nil, fmt.Errorf("%s %s/%s has no pods yet", in.Object.GetKind(), in.Object.GetNamespace(), in.Object.GetName())
	}
	read := func(c corev1.Container) bool { return in.Container == "" || c.Name == in.Container }
	containers := 0
	for _, pod := range pods {
		for _, c := range pod.Spec.Containers {
			if read(c) {
				containers++
			}
		}
	}
	if containers == 0 {
		return nil, fmt.Errorf("%s %s/%s has no container %s yet", in.Object.GetKind(), in.Object.GetNamespace(), in.Object.GetName(), in.Container)
	}
	each := backend.LogRequest{Follow: req.Follow, TailLines: req.TailLines, HistoryBytes: req.HistoryBytes}
	if req.TailLines < 0 && req.History() != backend.AllHistory {
		each.HistoryBytes = max(req.History()/int64(containers), 16<<10)
	}
	lines := make(chan podLine, 64)
	var wg sync.WaitGroup
	for i := range pods {
		pod := &pods[i]
		for _, container := range pod.Spec.Containers {
			if !read(container) {
				continue
			}
			key := pod.Name + "/" + container.Name
			read := each
			if req.After != "" {
				// A container the cursor names goes on after it; one it does
				// not had sent nothing: all of it is new.
				read = backend.LogRequest{Follow: req.Follow, TailLines: -1, HistoryBytes: backend.AllHistory}
				if at, ok := after[key]; ok {
					read.After = at
				}
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				// Each open waits for its own container to start: opened one
				// after another, eight pods still creating held every line
				// back for eight graces.
				chunks, err := in.PodLogs(ctx, pod, container.Name, read)
				if err != nil {
					// One container that has not started does not hide the others.
					in.Logger.V(1).Info("skipping container log", "pod", pod.Name, "container", container.Name, "error", err.Error())
					return
				}
				splitLines(ctx, chunks, key, LinePrefix(pod.Name, container.Name), lines)
			}()
		}
	}
	go func() {
		wg.Wait()
		close(lines)
	}()
	out := make(chan backend.LogChunk, 64)
	go func() {
		defer close(out)
		// One goroutine stamps every cursor in the order the lines leave:
		// the cursor a chunk carries covers it and every chunk before it.
		at := after
		for line := range lines {
			if line.cursor != "" {
				at[line.key] = line.cursor
				line.chunk.Cursor = podsCursor(at)
			}
			select {
			case out <- line.chunk:
			case <-ctx.Done():
				// The readers stop on ctx too.
				return
			}
		}
	}()
	return out, nil
}

// podLine is a line of one container; cursor, when set, is that
// container's, right after the line.
type podLine struct {
	key    string
	chunk  backend.LogChunk
	cursor string
}

// splitLines sends each line of chunks with prefix before it. A line longer
// than backend.MaxLogLine comes in pieces, each a line of its own. A
// container's cursor goes with the line that ends its chunk, and only when
// the chunk ends a line: the bytes of a line not sent yet are after it.
func splitLines(ctx context.Context, chunks <-chan backend.LogChunk, key, prefix string, out chan<- podLine) {
	var partial []byte
	send := func(source backend.LogChunk, line []byte, cursor string) bool {
		at := source.Timestamp
		if at.IsZero() {
			at = time.Now()
		}
		stream := source.Stream
		if stream == "" {
			stream = "stdout"
		}
		select {
		case out <- podLine{key: key, cursor: cursor, chunk: backend.LogChunk{Stream: stream, Data: append([]byte(prefix), line...), Timestamp: at}}:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for chunk := range chunks {
		data := chunk.Data
		ends := bytes.HasSuffix(data, []byte("\n"))
		for len(data) > 0 {
			i := bytes.IndexByte(data, '\n')
			if i < 0 {
				partial = append(partial, data...)
				for len(partial) >= backend.MaxLogLine {
					if !send(chunk, append(partial[:backend.MaxLogLine:backend.MaxLogLine], '\n'), "") {
						return
					}
					partial = partial[backend.MaxLogLine:]
				}
				break
			}
			line := append(partial, data[:i+1]...)
			partial, data = nil, data[i+1:]
			for len(line) > backend.MaxLogLine+1 {
				if !send(chunk, append(line[:backend.MaxLogLine:backend.MaxLogLine], '\n'), "") {
					return
				}
				line = line[backend.MaxLogLine:]
			}
			cursor := ""
			if len(data) == 0 && ends {
				cursor = chunk.Cursor
			}
			if !send(chunk, line, cursor) {
				return
			}
		}
	}
	if len(partial) > 0 {
		send(backend.LogChunk{}, append(partial, '\n'), "")
	}
}

// podsCursor writes every container's cursor as one.
func podsCursor(at map[string]string) string {
	raw, _ := json.Marshal(at)
	return podsCursorPrefix + base64.RawURLEncoding.EncodeToString(raw)
}

// parsePodsCursor reads a cursor podsCursor wrote; "" is none.
func parsePodsCursor(cursor string) (map[string]string, error) {
	at := map[string]string{}
	if cursor == "" {
		return at, nil
	}
	encoded, ok := strings.CutPrefix(cursor, podsCursorPrefix)
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if !ok || err != nil || json.Unmarshal(raw, &at) != nil {
		return nil, backend.Classified(backend.ErrInvalid, fmt.Errorf("%w: %q", logfile.ErrCursor, cursor))
	}
	return at, nil
}
