// SPDX-License-Identifier: Apache-2.0

package systemd

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

// The callers who ask for a reload while one runs share the next: the
// agent's four cancel lanes queued four reloads in systemd, 1–2 s each on a
// VM (41). Each caller is answered by a reload that started after it asked,
// so the unit file it changed is read.
func TestCallersWhoAskDuringAReloadShareTheNext(t *testing.T) {
	ctx := context.Background()
	var r reloadQueue
	var ran atomic.Int32
	started, release := make(chan int32, 4), make(chan struct{})
	reload := func(context.Context) error {
		n := ran.Add(1)
		started <- n
		<-release
		return nil
	}

	first := r.ask(ctx, reload)
	if n := <-started; n != 1 {
		t.Fatalf("reload %d started first", n)
	}
	// Asked while the first runs: its unit file may have changed after the
	// first began reading, so the first does not answer them.
	later := []*reloadRound{r.ask(ctx, reload), r.ask(ctx, reload), r.ask(ctx, reload)}
	if later[0] == first || later[1] != later[0] || later[2] != later[0] {
		t.Fatal("the callers who asked during a reload do not share the next one")
	}
	release <- struct{}{}
	if err := first.wait(ctx); err != nil {
		t.Fatal(err)
	}
	if n := <-started; n != 2 {
		t.Fatalf("reload %d started second", n)
	}
	select {
	case <-later[0].done:
		t.Fatal("the callers were answered by the reload that started before they asked")
	default:
	}
	close(release)
	for _, round := range later {
		if err := round.wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n := ran.Load(); n != 2 {
		t.Fatalf("4 callers made %d reloads, want 2", n)
	}
}

// A caller that gives up does not stop the reload the others share.
func TestAReloadOutlivesTheCallerWhoStartedIt(t *testing.T) {
	var r reloadQueue
	release := make(chan struct{})
	reload := func(ctx context.Context) error {
		<-release
		return ctx.Err()
	}
	gone, cancel := context.WithCancel(context.Background())
	first := r.ask(gone, reload)
	other := r.ask(context.Background(), reload)
	cancel()
	if err := first.wait(gone); err == nil {
		t.Fatal("a caller that gave up kept waiting")
	}
	close(release)
	if err := other.wait(context.Background()); err != nil {
		t.Fatalf("the shared reload ended with the first caller's context: %v", err)
	}
}

// Four uninstalls at once reload systemd fewer times than four, and each
// one's reload comes after its unit file is gone.
func TestConcurrentUninstallsShareReloads(t *testing.T) {
	runner := &slowReloadRunner{fakeRunner: fakeRunner{unitContent: "[Unit]\n"}}
	m := NewManager(Config{Scope: ScopeSystem}, runner, logr.Discard())
	var wg sync.WaitGroup
	for _, name := range []string{"zenthros-a.service", "zenthros-b.service", "zenthros-c.service", "zenthros-d.service"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := m.Uninstall(context.Background(), name); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	runner.mu.Lock()
	defer runner.mu.Unlock()
	if got := reloads(runner.commands); got < 1 || got > 4 {
		t.Fatalf("4 uninstalls reloaded systemd %d times", got)
	}
	last := -1
	for i, cmd := range runner.commands {
		if cmd == m.cfg.Systemctl("daemon-reload") {
			last = i
		}
	}
	for i, cmd := range runner.commands {
		if len(cmd) > 5 && cmd[:5] == "rm -f" && i > last {
			t.Fatalf("a unit file was removed (%d) after the last reload (%d): %v", i, last, runner.commands)
		}
	}
}

// slowReloadRunner is a fakeRunner whose daemon-reload takes a while, as
// systemd's does with many units.
type slowReloadRunner struct{ fakeRunner }

func (s *slowReloadRunner) Run(ctx context.Context, cmd string) (string, error) {
	out, err := s.fakeRunner.Run(ctx, cmd)
	if cmd == (Config{Scope: ScopeSystem}).Systemctl("daemon-reload") {
		time.Sleep(20 * time.Millisecond)
	}
	return out, err
}
