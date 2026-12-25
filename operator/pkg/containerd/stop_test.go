// SPDX-License-Identifier: Apache-2.0

package containerd

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/systemd"
)

// The unit's ExecStop runs `ctr-run --zenthros-stop`: it stops the job's
// task itself, SIGTERM, StopGrace, then SIGKILL to every process of the
// task, and deletes the task (its shim goes with it) and, unless the job
// keeps it, the container. systemd's own stop reached only ctr, which
// passes SIGTERM on to the task's PID 1, which ignores it without a handler:
// a time.sleep job cut by its timeout ran on for minutes and wrote its
// result after the hub said it failed (38). Nothing of the job's setup runs.
//
// A first process that neither catches nor blocks SIGTERM never gets it: the
// grace only held the machine back 10 s from the next job after each cancel of
// a Python function. A machine that shuts down gives it all the same: the job
// may be saving a checkpoint.
func TestStopKillsTheTaskThatIgnoresSIGTERM(t *testing.T) {
	killed := []string{"tasks kill zj-name", "tasks kill -a -s SIGKILL zj-name", "tasks delete -f zj-name", "containers delete zj-name"}
	const python = "import signal, time; %s; print(flush=True); time.sleep(60)"
	plain := []string{"python3", "-c", fmt.Sprintf(python, "pass")}
	catches := []string{"python3", "-c", fmt.Sprintf(python, "signal.signal(signal.SIGTERM, print)")}
	blocks := []string{"python3", "-c", fmt.Sprintf(python, "signal.pthread_sigmask(signal.SIG_BLOCK, [signal.SIGTERM])")}
	for _, tc := range []struct {
		name       string
		task       string // RUNNING, or "" for none
		leavesOn   string // the signal the task exits on
		retain     bool
		wantCalls  []string
		wantAbsent []string
		process    []string // the task's first process
		machine    string   // systemctl is-system-running
		grace      int
	}{
		{"catches SIGTERM and stays", "RUNNING", "SIGKILL", false, killed, nil, catches, "running", StopGrace},
		{"blocks SIGTERM to wait for it, as tini", "RUNNING", "SIGKILL", false, killed, nil, blocks, "running", StopGrace},
		{"never gets SIGTERM", "RUNNING", "SIGKILL", false, killed, nil, plain, "running", 0},
		{"never gets SIGTERM, on a machine that shuts down", "RUNNING", "SIGKILL", false, killed, nil, plain, "stopping", StopGrace},
		{"leaves on SIGTERM", "RUNNING", "SIGTERM", false, []string{
			"tasks kill zj-name", "tasks delete -f zj-name", "containers delete zj-name"}, []string{"SIGKILL"}, catches, "running", 0},
		{"kept", "RUNNING", "SIGTERM", true, []string{"tasks kill zj-name", "tasks delete -f zj-name"}, []string{"containers delete"}, catches, "running", 0},
		{"no task", "", "", false, nil, []string{"kill", "delete"}, plain, "running", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			bin := filepath.Join(dir, "bin")
			if err := os.MkdirAll(bin, 0o755); err != nil {
				t.Fatal(err)
			}
			calls, state := filepath.Join(dir, "calls"), filepath.Join(dir, "state")
			if err := os.WriteFile(state, []byte(tc.task), 0o600); err != nil {
				t.Fatal(err)
			}
			first := exec.Command(tc.process[0], tc.process[1:]...)
			said, err := first.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := first.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = first.Process.Kill(); _ = first.Wait() }()
			if _, err := said.Read(make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			// A ctr whose task is RUNNING until the signal it leaves on.
			ctr := `#!/bin/bash
shift 2  # -n zenthros
echo "$*" >> ` + calls + `
case "$1 $2" in
"tasks ls") [ "$(cat ` + state + `)" = RUNNING ] && echo "zj-name ` + strconv.Itoa(first.Process.Pid) + ` RUNNING"; exit 0 ;;
"tasks kill") sig=SIGTERM; [ "$3" = -a ] && sig=$5; [ "$sig" = "` + tc.leavesOn + `" ] && echo STOPPED > ` + state + `; exit 0 ;;
esac
exit 0
`
			for name, body := range map[string]string{
				"ctr":       ctr,
				"sleep":     "#!/bin/sh\necho sleep >> " + calls + "\n",
				"mkdir":     "#!/bin/sh\necho mkdir \"$@\" >> " + calls + "\n",
				"ip":        "#!/bin/sh\necho ip \"$@\" >> " + calls + "\n",
				"systemctl": "#!/bin/sh\necho " + tc.machine + "\n[ " + tc.machine + " = running ]\n",
			} {
				if err := testutil.WriteExecutable(filepath.Join(bin, name), []byte(body), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			opts := RunOptsFromSpec(jobspec.JobSpec{ID: "job-1", Image: "img", IsolatedNetwork: true, RetainContainer: tc.retain},
				systemd.Config{Scope: systemd.ScopeSystem}, nil, "")
			opts.Container = "zj-name"
			script := strings.ReplaceAll(RenderRunScript(opts), "/usr/local/bin/ctr", "ctr")
			path := filepath.Join(dir, "ctr-run")
			if err := testutil.WriteExecutable(path, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("bash", path, StopArg)
			cmd.Env = []string{"PATH=" + bin + ":/usr/bin:/bin"}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("stop: %v\n%s", err, out)
			}
			raw, _ := os.ReadFile(calls)
			got := string(raw)
			at := 0
			for _, want := range tc.wantCalls {
				i := strings.Index(got[at:], want+"\n")
				if i < 0 {
					t.Fatalf("stop did not run %q after the calls before it:\n%s", want, got)
				}
				at += i + len(want)
			}
			for _, absent := range append(tc.wantAbsent, "mkdir", "ip ", "run ") {
				if strings.Contains(got, absent) {
					t.Fatalf("stop ran %q:\n%s", absent, got)
				}
			}
			if before, _, _ := strings.Cut(got, "SIGKILL"); strings.Count(before, "sleep\n") != tc.grace {
				t.Fatalf("it had %d s to leave, want %d:\n%s", strings.Count(before, "sleep\n"), tc.grace, got)
			}
		})
	}
}
