// SPDX-License-Identifier: Apache-2.0

package systemd

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-logr/logr"

	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
)

// A class's process is killed, which systemd counts as a failure: its unit is
// forgotten all the same. In a container, ctr is not killed with it: cut
// between the task's end and the container's, it left the container.
func TestAKeptClassThatIsKilledLeavesNothing(t *testing.T) {
	m := NewManager(Config{Scope: ScopeSystem}, &fakeRunner{}, logr.Discard())
	for script, killed := range map[string]bool{"": true, "ctr run": false} {
		unit := m.renderKept(KeptStart{Kept: NewKept("aa"), Workspace: "default", Command: []string{"python"}, Script: script}, "ws")
		if !strings.Contains(unit, "\nCollectMode=inactive-or-failed\n") {
			t.Errorf("script %q: systemd keeps a class that was killed:\n%s", script, unit)
		}
		if strings.Contains(unit, "\nKillSignal=SIGKILL\n") != killed {
			t.Errorf("script %q: KillSignal=SIGKILL is not %v:\n%s", script, killed, unit)
		}
	}
}

// A machine that ran a thousand calls asks for the next one's as the first's:
// once, and only for what runs. The shell is a real one.
func TestTheCallsThatEndedCostTheNextOneNothing(t *testing.T) {
	home, bin := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	units := filepath.Join(home, ".config/systemd/user")
	if err := os.MkdirAll(filepath.Join(units, JobTarget+".wants"), 0o755); err != nil {
		t.Fatal(err)
	}
	asked := filepath.Join(home, "asked")
	if err := testutil.WriteExecutable(filepath.Join(bin, "systemctl"), []byte(`#!/bin/sh
echo "$@" >> "`+asked+`"
echo "zenthros-agent.service loaded active running Zenthros agent"
echo "zenthros-runs.service loaded active running Zenthros job runs"
echo "zenthros-ends.service loaded deactivating stop-sigterm Zenthros job ends"
echo "zenthros-raised.service loaded failed failed Zenthros job raised"
`), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, job := range []string{"runs", "ends", "raised", "done"} {
		unit := "zenthros-" + job + ".service"
		if err := os.WriteFile(filepath.Join(units, unit), []byte("# "+keptCallKey+"=00aa host "+job+"\n[Unit]\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("../"+unit, filepath.Join(units, JobTarget+".wants", unit)); err != nil {
			t.Fatal(err)
		}
	}
	m := NewManager(Config{Scope: ScopeUser}, LocalRunner{}, logr.Discard())
	calls, err := m.KeptCalls(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, c := range calls {
		got = append(got, c.Unit)
	}
	if want := []string{"zenthros-runs.service", "zenthros-ends.service"}; !slices.Equal(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
	if raw, _ := os.ReadFile(asked); strings.Count(string(raw), "\n") != 1 {
		t.Errorf("systemd was asked:\n%s", raw)
	}
	// With no answer nothing is known: the classes in use are not free to end.
	if err := testutil.WriteExecutable(filepath.Join(bin, "systemctl"), []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := m.KeptCalls(context.Background()); err == nil {
		t.Error("a systemd that does not answer passed for one with no calls")
	}
}
