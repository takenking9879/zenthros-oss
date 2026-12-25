// SPDX-License-Identifier: Apache-2.0

package zenadm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// installEnv is the seam tests inject. Zero value uses real LookPath / HTTP / dpkg.
type installEnv struct {
	download  func(ctx context.Context, url, dest string) error
	which     func(string) string
	hashFile  func(string) (string, error)
	placeFile func(src, dest string) error
}

// pinnedBinary is an agent/zenadm artifact verified by SHA-256. Presence on
// PATH is not enough: the installed file must match the pin.
type pinnedBinary struct {
	Name   string
	URL    string
	SHA256 string
	Dest   string
}

func (e *installEnv) fetch(ctx context.Context, url, dest string) error {
	if e.download != nil {
		return e.download(ctx, url, dest)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Minute}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	f, err := os.Create(dest)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, resp.Body)
	return err
}

func (e *installEnv) resolvePath(name string) string {
	if e.which != nil {
		return e.which(name)
	}
	path, err := exec.LookPath(name)
	if err != nil {
		return ""
	}
	return path
}

func (e *installEnv) fileHash(path string) (string, error) {
	if e.hashFile != nil {
		return e.hashFile(path)
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	sum := sha256.New()
	if _, err := io.Copy(sum, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
}

func (e *installEnv) shaMatches(path, want string) bool {
	if want == "" {
		return false
	}
	got, err := e.fileHash(path)
	if err != nil {
		return false
	}
	return strings.EqualFold(got, want)
}

func (e *installEnv) pinnedSHAMatches(bin pinnedBinary) bool {
	path := e.resolvePath(bin.Name)
	if path == "" && bin.Dest != "" {
		path = bin.Dest
	}
	if path == "" {
		return false
	}
	return e.shaMatches(path, bin.SHA256)
}

func (e *installEnv) ensurePinned(ctx context.Context, bin pinnedBinary) error {
	if bin.SHA256 == "" {
		return fmt.Errorf("%s sha256 is required", bin.Name)
	}
	if e.pinnedSHAMatches(bin) {
		return nil
	}
	dest := bin.Dest
	if dest == "" {
		dest = filepath.Join("/usr/local/bin", bin.Name)
	}
	tmp := dest + ".download"
	if err := e.fetch(ctx, bin.URL, tmp); err != nil {
		return fmt.Errorf("download %s: %w", bin.Name, err)
	}
	if !e.shaMatches(tmp, bin.SHA256) {
		return fmt.Errorf("%s sha256 mismatch", bin.Name)
	}
	if e.placeFile != nil {
		return e.placeFile(tmp, dest)
	}
	if err := os.Rename(tmp, dest); err != nil {
		return fmt.Errorf("install %s: %w", bin.Name, err)
	}
	return os.Chmod(dest, 0755)
}

// EnsurePinnedBinaryDest downloads name from url to dest unless the binary
// already there matches sha256hex.
func EnsurePinnedBinaryDest(ctx context.Context, name, url, sha256hex, dest string) error {
	var env installEnv
	return env.ensurePinned(ctx, pinnedBinary{Name: name, URL: url, SHA256: sha256hex, Dest: dest})
}
