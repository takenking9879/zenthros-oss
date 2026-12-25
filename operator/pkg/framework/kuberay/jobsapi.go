// SPDX-License-Identifier: Apache-2.0

package kuberay

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/takenking9879/zenthros-oss/operator/agent/logfile"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/fault"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
)

// jobsAPI is the log source ray-jobs-api: a Ray job's driver log from the
// Jobs API on its cluster's dashboard (params dashboard, its address, and
// job, the Ray job's ID). The log there is comes from GET
// /api/jobs/{id}/logs, read whole however long it is; what comes after, from
// the websocket /api/jobs/{id}/logs/tail, which sends the log from its start
// and closes when the job ends. Its cursor is "ray:" and how many bytes of
// the log came before.
type jobsAPI struct {
	// client reads the log there is: a dashboard that answers nothing ends
	// the read when its timeout passes.
	client *http.Client
	// A follow whose tail went away dials it again every retry, for as long
	// as patience with nothing new.
	retry, patience time.Duration
}

const cursorPrefix = "ray:"

func (a jobsAPI) Logs(ctx context.Context, in framework.LogInput, req backend.LogRequest) (<-chan backend.LogChunk, error) {
	after, err := parseCursor(req.After)
	if err != nil {
		return nil, err
	}
	obj := in.Object
	dashboard, job := in.Params["dashboard"], in.Params["job"]
	if dashboard == "" || job == "" {
		return nil, fmt.Errorf("%s %s/%s has no Ray job on a dashboard yet", obj.GetKind(), obj.GetNamespace(), obj.GetName())
	}
	base, err := dashboardURL(dashboard)
	if err != nil {
		return nil, err
	}
	text, err := a.fetch(ctx, base, job)
	if err != nil {
		return nil, err
	}
	if after > len(text) {
		return nil, invalidCursor(req.After)
	}
	// A follow goes on from the last whole line; the tail sends the rest.
	upTo := len(text)
	if req.Follow {
		upTo = strings.LastIndexByte(text, '\n') + 1
	}
	first := text[after:max(upTo, after)]
	if req.After == "" {
		first = history(text[:upTo], req)
	}
	out := make(chan backend.LogChunk, 16)
	go func() {
		defer close(out)
		if !send(ctx, out, first, max(upTo, after)) || !req.Follow {
			return
		}
		a.follow(ctx, in, tailURL(base, job), max(upTo, after), out)
	}()
	return out, nil
}

// fetch is the whole log there is.
func (a jobsAPI) fetch(ctx context.Context, base *url.URL, job string) (string, error) {
	endpoint := base.JoinPath("api", "jobs", job, "logs").String()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("ray jobs logs %s: %w", endpoint, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return "", fault.FromHTTP(resp.StatusCode, false, fmt.Errorf("ray jobs logs %s: %s: %s", endpoint, resp.Status, strings.TrimSpace(string(body))))
	}
	var parsed struct {
		Logs string `json:"logs"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", fmt.Errorf("decode ray jobs logs %s: %w", endpoint, err)
	}
	return parsed.Logs, nil
}

// follow sends the log after at as the tail brings it, until the job ends.
// A tail that went away is dialed again; with nothing new for patience,
// the read ends.
func (a jobsAPI) follow(ctx context.Context, in framework.LogInput, tail string, at int, out chan<- backend.LogChunk) {
	deadline := time.Now().Add(a.patience)
	for {
		was := at
		ended, err := a.tail(ctx, tail, &at, out)
		if ended || ctx.Err() != nil {
			return
		}
		if at > was {
			deadline = time.Now().Add(a.patience)
		}
		if time.Now().After(deadline) {
			in.Logger.V(1).Info("the Ray job's log tail is gone", "url", tail, "error", fmt.Sprint(err))
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(a.retry):
		}
	}
}

// tail reads one tail, sending what it brings after *at in whole lines;
// ended is the tail closing as the job ends.
func (a jobsAPI) tail(ctx context.Context, tail string, at *int, out chan<- backend.LogChunk) (ended bool, err error) {
	dial, cancel := context.WithTimeout(ctx, 10*time.Second)
	conn, _, err := websocket.Dial(dial, tail, nil)
	cancel()
	if err != nil {
		return false, err
	}
	defer conn.CloseNow()
	conn.SetReadLimit(-1)
	// pos counts the stream's bytes, which start at the log's start;
	// pending are those after *at that end no line yet.
	pos, pending := 0, ""
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			if websocket.CloseStatus(err) != websocket.StatusNormalClosure {
				return false, err
			}
			send(ctx, out, pending, *at+len(pending))
			*at += len(pending)
			return true, nil
		}
		start := pos
		pos += len(data)
		if pos <= *at+len(pending) {
			continue
		}
		pending += string(data[max(*at+len(pending)-start, 0):])
		if i := strings.LastIndexByte(pending, '\n'); i >= 0 {
			if !send(ctx, out, pending[:i+1], *at+i+1) {
				return true, nil
			}
			*at += i + 1
			pending = pending[i+1:]
		}
	}
}

// send sends text as a chunk whose cursor is at; false when the read is
// gone.
func send(ctx context.Context, out chan<- backend.LogChunk, text string, at int) bool {
	if text == "" {
		return true
	}
	select {
	case out <- backend.LogChunk{Stream: "stdout", Data: []byte(text), Timestamp: time.Now(), Cursor: cursorPrefix + strconv.Itoa(at)}:
		return true
	case <-ctx.Done():
		return false
	}
}

// history is the part of text a read with no cursor starts with: its last
// TailLines lines, or else the most of its end req.History holds, from the
// start of a line.
func history(text string, req backend.LogRequest) string {
	if req.TailLines >= 0 {
		lines := strings.SplitAfter(text, "\n")
		if lines[len(lines)-1] == "" {
			lines = lines[:len(lines)-1]
		}
		return strings.Join(lines[max(len(lines)-req.TailLines, 0):], "")
	}
	n := req.History()
	if n == backend.AllHistory || int64(len(text)) <= n {
		return text
	}
	cut := len(text) - int(n)
	if text[cut-1] == '\n' {
		return text[cut:]
	}
	if i := strings.IndexByte(text[cut:], '\n'); i >= 0 {
		return text[cut+i+1:]
	}
	return ""
}

func parseCursor(cursor string) (int, error) {
	if cursor == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(strings.TrimPrefix(cursor, cursorPrefix))
	if !strings.HasPrefix(cursor, cursorPrefix) || err != nil || n < 0 {
		return 0, invalidCursor(cursor)
	}
	return n, nil
}

func invalidCursor(cursor string) error {
	return backend.Classified(backend.ErrInvalid, fmt.Errorf("%w: %q", logfile.ErrCursor, cursor))
}

// dashboardURL is the dashboard's address as KubeRay writes it (host:port),
// or a URL.
func dashboardURL(dashboard string) (*url.URL, error) {
	if !strings.Contains(dashboard, "://") {
		dashboard = "http://" + dashboard
	}
	u, err := url.Parse(dashboard)
	if err != nil {
		return nil, fmt.Errorf("the Ray dashboard's address %q: %w", dashboard, err)
	}
	return u, nil
}

func tailURL(base *url.URL, job string) string {
	return base.JoinPath("api", "jobs", job, "logs", "tail").String()
}
