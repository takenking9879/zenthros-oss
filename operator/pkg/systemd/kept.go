// SPDX-License-Identifier: Apache-2.0

package systemd

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// A class that stays loaded between the jobs that call it (the SDK's
// @zenthros.cloud on one) is held, on a machine, by a unit of its own: a
// job's unit ends with all it started. It runs as its Workspace's jobs do,
// their user and their confinement, and writes what they all write: it does
// each call in that call's folders. It ends itself when no call comes; its
// files go with it.

// KeptRoot holds, by Workspace, the directory each kept class's process
// listens in and starts from.
const KeptRoot = "/var/lib/zenthros/kept"

const (
	keptUnitPrefix = unitPrefix + "kept-"
	// keptCallKey marks the unit-file comment of a job that calls a class:
	// its Workspace and the class's ID here, read by an agent that restarted.
	keptCallKey = "zenthros-kept-call"
	// keptEndFile says how the kept class that ended last did: its unit and
	// systemd's result, then what it said outside any call.
	keptEndFile = envFileDir + "/kept.end"
)

// ClassOf is the class a job calls (jobspec.EnvKept), "" for none: an ID of
// this machine's, its Workspace's own.
func ClassOf(workspace string, env map[string]string) string {
	if env[jobspec.EnvKept] == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(workspace + "/" + env[jobspec.EnvKept]))
	return hex.EncodeToString(sum[:8])
}

// KeptDir holds the directories of a Workspace's kept classes.
func KeptDir(workspace string) string {
	return filepath.Join(KeptRoot, filepath.Base(EnvsDir(workspace)))
}

// JobsDir holds the directories of a Workspace's jobs (IsolatedJobDir).
func JobsDir(workspace string, cfg Config) string {
	return filepath.Dir(IsolatedJobDir(workspace, "job", cfg))
}

// KeptCall is a job that calls a class, as its unit says.
type KeptCall struct {
	Unit, Workspace, Class string
	// Container: it runs in one.
	Container bool
}

// keptCallLine is what a job's unit says of the class it calls.
func keptCallLine(spec jobspec.JobSpec, env map[string]string, execWrapper string) string {
	class := ClassOf(spec.Workspace, env)
	if class == "" {
		return ""
	}
	where := "host"
	if containerUnit(execWrapper) {
		where = "container"
	}
	return fmt.Sprintf("# %s=%s %s %s\n", keptCallKey, class, where, spec.Workspace)
}

// KeptCalls are the calls to a class whose units run now, or are about to: those
// systemd lists. The units of the jobs that ended stay a while for their logs,
// and with a question for each a call would take longer the more came before.
func (m *Manager) KeptCalls(ctx context.Context) ([]KeptCall, error) {
	out, err := m.runner.Run(ctx, fmt.Sprintf(`units=$(%s) && cd "%s" && { grep -sH "^# %s=" $(echo "$units" | awk '$3 != "failed" {print $1}') /dev/null || true; }`,
		m.cfg.Systemctl(`list-units --plain --no-legend --full "zenthros-*.service"`), m.cfg.UnitDir(), keptCallKey))
	if err != nil {
		return nil, fmt.Errorf("list the calls to a class: %w", err)
	}
	var calls []KeptCall
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		unit, text, _ := strings.Cut(line, ":")
		_, said, ok := strings.Cut(text, "=")
		if !ok {
			continue
		}
		fields := strings.SplitN(said, " ", 3)
		calls = append(calls, KeptCall{Unit: unit, Class: fields[0], Container: fields[1] == "container", Workspace: fields[2]})
	}
	return calls, nil
}

// Kept is a class's process on this machine.
type Kept struct {
	Unit, Class string
}

// NewKept names the process of a class about to start.
func NewKept(class string) Kept {
	return Kept{Unit: keptUnitPrefix + class + "-" + strconv.FormatInt(time.Now().UnixNano(), 36) + ".service", Class: class}
}

// ID names its directory, its container and that one's network.
func (k Kept) ID() string { return strings.TrimSuffix(k.Unit, ".service") }

// Dir is the directory it listens in, among its Workspace's.
func (k Kept) Dir(workspace string) string { return filepath.Join(KeptDir(workspace), k.ID()) }

// RootDir holds what only root reads of it: its environment, its output
// outside any call and what runs its container.
func (k Kept) RootDir() string { return envFileDir + "/" + k.ID() }

// EnvFile is its environment.
func (k Kept) EnvFile() string { return k.RootDir() + "/env" }

func (k Kept) script() string { return k.RootDir() + "/" + ContainerRunScript }

func (k Kept) log() string { return k.RootDir() + "/log" }

// KeptClasses are the units that hold a class. One that ended took its own
// files; one that a reboot ended is taken out here.
func (m *Manager) KeptClasses(ctx context.Context) ([]Kept, error) {
	out, err := m.runner.Run(ctx, fmt.Sprintf(`cd "%s" && ls -1 %s*.service 2>/dev/null || true`, m.cfg.UnitDir(), keptUnitPrefix))
	if err != nil {
		return nil, fmt.Errorf("list the kept classes: %w", err)
	}
	var kept []Kept
	for _, unit := range strings.Fields(out) {
		class, _, _ := strings.Cut(strings.TrimPrefix(unit, keptUnitPrefix), "-")
		k := Kept{Unit: unit, Class: class}
		active, err := m.UnitActive(ctx, unit)
		if err != nil {
			return nil, err
		}
		if !active {
			if _, err := m.runner.Run(ctx, m.keptGone(k)); err != nil {
				return nil, fmt.Errorf("remove the files of %s: %w", unit, err)
			}
			continue
		}
		kept = append(kept, k)
	}
	return kept, nil
}

// KeptStart is how a class's process starts.
type KeptStart struct {
	Kept
	Workspace string
	Command   []string
	// Env is its environment file: systemd's (EnvFile), or its script's.
	Env string
	// Script runs its container; "" on the host.
	Script string
}

// StartKept installs and starts a class's unit. As confine does for a job, it
// makes the user, and gives it the directories the class's own process has.
func (m *Manager) StartKept(ctx context.Context, s KeptStart) error {
	user, err := m.EnsureJobUser(ctx, s.Workspace)
	if err != nil {
		return err
	}
	dir := s.Dir(s.Workspace)
	leaves := []string{dir, dir + "/tmp", dir + "/run"}
	if _, err := m.runner.Run(ctx, fmt.Sprintf(`mkdir -p "%s" && mkdir -p -m 0700 "%s" && mkdir -m 0700 "%s"`,
		KeptDir(s.Workspace), envFileDir, strings.Join(append(leaves, s.RootDir()), `" "`))); err != nil {
		return fmt.Errorf("make the kept class's directories: %w", err)
	}
	if err := m.giveTo(ctx, user, "-h", leaves...); err != nil {
		return err
	}
	// What is in RootDir, only root reads.
	for path, text := range map[string]string{s.EnvFile(): s.Env, s.script(): s.Script, m.cfg.UnitPath(s.Unit): m.renderKept(s, user)} {
		cmd := fmt.Sprintf(`printf '%%s' '%s' | base64 -d > "%s"`, base64.StdEncoding.EncodeToString([]byte(text)), path)
		if _, err := m.runner.Run(ctx, cmd); err != nil {
			return fmt.Errorf("write %s: %w", path, err)
		}
	}
	if err := m.reload(ctx); err != nil {
		return fmt.Errorf("daemon-reload for %s: %w", s.Unit, err)
	}
	if _, err := m.runner.Run(ctx, m.cfg.Systemctl("start "+s.Unit)); err != nil {
		return fmt.Errorf("start unit %s: %w", s.Unit, err)
	}
	return nil
}

// renderKept is the unit of a class's process. It is stopped at once: another
// job wants what it holds.
func (m *Manager) renderKept(s KeptStart, user string) string {
	dir := s.Dir(s.Workspace)
	lines := []string{
		"[Unit]",
		"Description=Zenthros class kept loaded",
		"StartLimitIntervalSec=0",
		// Killed is how it ends: systemd forgets it all the same.
		"CollectMode=inactive-or-failed",
		"",
		"[Service]",
		"Type=simple",
		"Restart=no",
		"StandardOutput=append:" + s.log(),
		"StandardError=append:" + s.log(),
	}
	if s.Script == "" {
		// Not dir itself: what is named here is a mount of the unit's, which
		// keptGone could not remove.
		jail := &confinement{user: user, writable: []string{JobsDir(s.Workspace, m.cfg), EnvsDir(s.Workspace), KeptDir(s.Workspace)}, folders: m.cfg.HostRoots}
		lines = append(append(lines, jail.directives()...),
			"KillSignal=SIGKILL",
			"EnvironmentFile="+s.EnvFile(),
			"WorkingDirectory="+dir,
			"ExecStart="+execStartStructured(s.Command, nil))
	} else {
		script := "/bin/bash " + s.script() + " "
		// The task is containerd's, outside the unit: killed first, so the
		// script's own stop has no grace to wait for. ctr itself is not: it
		// takes the container out once its task ends.
		lines = append(lines,
			"ExecStart="+script+execStartStructured(s.Command, nil),
			"ExecStop=-/usr/local/bin/ctr -n zenthros tasks kill -a -s SIGKILL "+s.ID(),
			"ExecStop=-"+script+ContainerStopArg,
			"TimeoutStopSec="+containerStopTimeout,
			"ExecStopPost=-"+script+ContainerNetDownArg)
	}
	// systemd expands $NAME in Exec lines itself: $$ is the shell's.
	return strings.Join(append(lines, "ExecStopPost=-+/bin/sh -c "+
		systemdEscape(strings.ReplaceAll("'"+m.keptGone(s.Kept)+"'", "$", "$$"))), "\n") + "\n"
}

// keptGone takes a kept class's files out of the way, its unit's own with
// them, and says how it ended (keptEndFile).
func (m *Manager) keptGone(k Kept) string {
	return fmt.Sprintf(`{ echo "%[1]s $SERVICE_RESULT"; tail -c 2000 "%[2]s"; } > "%[3]s" 2>/dev/null; rm -rf %[4]s/*/%[5]s "%[6]s" "%[7]s"`,
		k.Unit, k.log(), keptEndFile, KeptRoot, k.ID(), k.RootDir(), m.cfg.UnitPath(k.Unit))
}

// StopKept ends a class's process and waits: what it held (the GPU's memory)
// is free once it returns.
func (m *Manager) StopKept(ctx context.Context, k Kept) error {
	if _, err := m.runner.Run(ctx, m.cfg.Systemctl("stop "+k.Unit)); err != nil {
		if active, asked := m.UnitActive(ctx, k.Unit); asked == nil && !active {
			return nil // it ended itself first
		}
		return fmt.Errorf("stop unit %s: %w", k.Unit, err)
	}
	return nil
}

// KeptEnd is how a kept class ended: systemd's result, and what it said last
// outside any call. ok is false for one that did not, or whose word another's
// took the place of.
func (m *Manager) KeptEnd(ctx context.Context, k Kept) (result, said string, ok bool) {
	out, _ := m.runner.Run(ctx, fmt.Sprintf(`cat "%s" 2>/dev/null || true`, keptEndFile))
	first, said, _ := strings.Cut(out, "\n")
	unit, result, _ := strings.Cut(first, " ")
	return result, strings.TrimSpace(said), unit == k.Unit
}

// KeptEnvFile renders a host process's environment file (KeptStart.Env).
func KeptEnvFile(env map[string]string) string { return formatEnvFile(env) }
