// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/pkg/executionreport"
	"github.com/takenking9879/zenthros-oss/operator/pkg/reportspool"
)

type fakeKeeper struct {
	jobID, gone string
	command     []string
	env         map[string]string
	err         error
}

func (k *fakeKeeper) KeepClass(_ context.Context, jobID, gone string, command []string, env map[string]string) (string, error) {
	k.jobID, k.gone, k.command, k.env = jobID, gone, command, env
	return "/state/kept/x/s", k.err
}

// A job asks for the process that keeps its class with its own token; a
// machine that keeps none says so with a status the SDK does not ask again
// for, and a process that did not start is refused in its own words.
func TestKeptClassRoute(t *testing.T) {
	spool, err := reportspool.Open(context.Background(), reportspool.Config{Path: filepath.Join(t.TempDir(), "reports.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	token, err := spool.IssueToken(context.Background(), "job-1")
	if err != nil {
		t.Fatal(err)
	}
	server := newReportServer(spool, logr.Discard(), nil)
	ask := func(token string) (int, map[string]string) {
		req := httptest.NewRequest(http.MethodPost, "/v1/kept-class", strings.NewReader(
			`{"job_id":"job-1","gone":"/old","command":["python3"],"env":{"A":"1"}}`))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		server.httpSrv.Handler.ServeHTTP(rec, req)
		raw, _ := io.ReadAll(rec.Body)
		var answer map[string]string
		if err := json.Unmarshal(raw, &answer); err != nil {
			t.Fatalf("answer %q: %v", raw, err)
		}
		return rec.Code, answer
	}
	if code, answer := ask(token); code != http.StatusNotImplemented || answer["error_code"] != executionreport.CodeClassNotKept {
		t.Fatalf("a machine that keeps none answered %d %v", code, answer)
	}
	keeper := &fakeKeeper{}
	server.classes = keeper
	if code, _ := ask("another job's"); code != http.StatusUnauthorized || keeper.jobID != "" {
		t.Fatalf("another job's token got %d and job %q", code, keeper.jobID)
	}
	if code, answer := ask(token); code != http.StatusOK || answer["socket"] != "/state/kept/x/s" {
		t.Fatalf("answered %d %v", code, answer)
	}
	if keeper.jobID != "job-1" || keeper.gone != "/old" || len(keeper.command) != 1 || keeper.env["A"] != "1" {
		t.Fatalf("the executor was asked for %+v", keeper)
	}
	keeper.err = errors.New("no module named zenthros")
	if code, answer := ask(token); code != http.StatusConflict || !strings.Contains(answer["error"], "no module named zenthros") {
		t.Fatalf("a process that did not start answered %d %v", code, answer)
	}
}
