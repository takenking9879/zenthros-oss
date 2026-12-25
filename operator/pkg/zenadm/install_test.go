// SPDX-License-Identifier: Apache-2.0

package zenadm

import (
	"context"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// testEnv is an installEnv whose files are hashes in memory.
type testEnv struct {
	installEnv
	present    map[string]bool
	downloads  atomic.Int32
	hashes     map[string]string
	pendingSHA string
	mu         sync.Mutex
}

func TestEnsurePinnedSkipsWhenSHAMatches(t *testing.T) {
	env := testPinnedEnv(t)
	env.present["zenadm"] = true
	env.hashes["/usr/local/bin/zenadm"] = strings.Repeat("a", 64)
	bin := pinnedBinary{Name: "zenadm", URL: "https://example/zenadm", SHA256: strings.Repeat("a", 64), Dest: "/usr/local/bin/zenadm"}
	if err := env.ensurePinned(context.Background(), bin); err != nil {
		t.Fatal(err)
	}
	if env.downloads.Load() != 0 {
		t.Fatalf("downloads = %d, want 0 when sha matches", env.downloads.Load())
	}
}

func TestEnsurePinnedDownloadsWhenLookPathHitsWrongSHA(t *testing.T) {
	env := testPinnedEnv(t)
	env.present["zenthros-agent"] = true
	env.hashes["/usr/local/bin/zenthros-agent"] = strings.Repeat("b", 64)
	want := strings.Repeat("c", 64)
	env.pendingSHA = want
	bin := pinnedBinary{Name: "zenthros-agent", URL: "https://example/agent", SHA256: want, Dest: "/usr/local/bin/zenthros-agent"}
	if err := env.ensurePinned(context.Background(), bin); err != nil {
		t.Fatal(err)
	}
	if env.downloads.Load() != 1 {
		t.Fatalf("downloads = %d, want 1 when lookPath hits a different sha", env.downloads.Load())
	}
	if env.hashes["/usr/local/bin/zenthros-agent"] != want {
		t.Fatalf("installed sha = %q, want pin", env.hashes["/usr/local/bin/zenthros-agent"])
	}
}

func TestEnsurePinnedDownloadsWhenMissing(t *testing.T) {
	env := testPinnedEnv(t)
	want := strings.Repeat("d", 64)
	env.pendingSHA = want
	bin := pinnedBinary{Name: "zenadm", URL: "https://example/zenadm", SHA256: want, Dest: "/usr/local/bin/zenadm"}
	if err := env.ensurePinned(context.Background(), bin); err != nil {
		t.Fatal(err)
	}
	if env.downloads.Load() != 1 {
		t.Fatalf("downloads = %d, want 1", env.downloads.Load())
	}
}

func testPinnedEnv(t *testing.T) *testEnv {
	t.Helper()
	env := &testEnv{present: map[string]bool{}, hashes: map[string]string{}}
	env.which = func(name string) string {
		if env.present[name] {
			return "/usr/local/bin/" + name
		}
		return ""
	}
	env.hashFile = func(path string) (string, error) {
		env.mu.Lock()
		defer env.mu.Unlock()
		sum, ok := env.hashes[path]
		if !ok {
			return "", os.ErrNotExist
		}
		return sum, nil
	}
	env.download = func(_ context.Context, _, dest string) error {
		env.downloads.Add(1)
		env.mu.Lock()
		env.hashes[dest] = env.pendingSHA
		env.mu.Unlock()
		return nil
	}
	env.placeFile = func(src, dest string) error {
		env.mu.Lock()
		defer env.mu.Unlock()
		env.hashes[dest] = env.hashes[src]
		return nil
	}
	return env
}
