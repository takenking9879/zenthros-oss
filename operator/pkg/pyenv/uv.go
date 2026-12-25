// SPDX-License-Identifier: Apache-2.0

package pyenv

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/takenking9879/zenthros-oss/operator/pkg/fault"
	"github.com/takenking9879/zenthros-oss/operator/pkg/urlredact"
)

// Where uv comes from: the same artifact base and SHA256SUMS pin the agent was
// installed from. SHA256SUMS lists upstream.lock, and upstream.lock pins uv.
// An artifact named in ZENTHROS_ARTIFACT_URLS ("name=url ...", presigned URLs
// from a private bucket, say) comes from its own URL instead of the base.
const (
	EnvInstallBase  = "ZENTHROS_INSTALL_BASE"
	EnvSumsSHA256   = "ZENTHROS_SHA256SUMS_SHA256"
	EnvArtifactURLs = "ZENTHROS_ARTIFACT_URLS"
)

// maxDownload bounds every download; uv is about 20 MB.
const maxDownload = 256 << 20

// downloadRetryWaits is how long a download that failed on the network waits
// before each new try, about two minutes in all: a name that does not resolve
// for an instant (local suite, 2026-10-13) or a release host that answers 504
// for half a minute (full suite, 2026-11-05) must not leave a container without
// its Python, because the agent exits when uv cannot be fetched.
var downloadRetryWaits = []time.Duration{2 * time.Second, 5 * time.Second, 10 * time.Second, 20 * time.Second, 30 * time.Second, 60 * time.Second}

// statusError is a server's answer that is not the file.
type statusError struct {
	code   int
	status string
}

func (e *statusError) Error() string { return e.status }

// Fetch is where FetchUV finds uv and puts it.
type Fetch struct {
	// Base is the artifact base (ZENTHROS_INSTALL_BASE).
	Base string
	// ArtifactURLs are per-artifact URLs (ZENTHROS_ARTIFACT_URLS) by name;
	// they win over Base.
	ArtifactURLs map[string]string
	// SumsSHA256 is the expected SHA-256 of SHA256SUMS.
	SumsSHA256 string
	// Arch is amd64 or arm64.
	Arch string
	// Dir receives the uv binary.
	Dir string
	// Get opens a URL; plain HTTP GET when nil.
	Get func(ctx context.Context, url string) (io.ReadCloser, error)
}

// FetchUV returns the path of a uv binary verified through the pin chain:
// SHA256SUMS against SumsSHA256, upstream.lock against SHA256SUMS, the uv
// archive against upstream.lock. Nothing unverified is written where it
// could run. A uv already fetched from the same archive is reused.
func FetchUV(ctx context.Context, f Fetch) (string, error) {
	if (f.Base == "" && len(f.ArtifactURLs) == 0) || f.SumsSHA256 == "" {
		return "", fmt.Errorf("uv: %s (or %s) and %s are required to fetch uv", EnvInstallBase, EnvArtifactURLs, EnvSumsSHA256)
	}
	get := f.Get
	if get == nil {
		get = httpGet
	}
	sums, err := getVerified(ctx, get, f.url("SHA256SUMS"), f.SumsSHA256)
	if err != nil {
		return "", err
	}
	lockSum, ok := sumsEntry(sums, "upstream.lock")
	if !ok {
		return "", errors.New("uv: SHA256SUMS does not list upstream.lock")
	}
	lock, err := getVerified(ctx, get, f.url("upstream.lock"), lockSum)
	if err != nil {
		return "", err
	}
	archiveSum, url, ok := lockRow(lock, "uv@", f.Arch)
	if !ok {
		return "", fmt.Errorf("uv: upstream.lock has no uv for %s", f.Arch)
	}
	dest := filepath.Join(f.Dir, "uv")
	marker := dest + ".sha256"
	if got, _ := os.ReadFile(marker); string(got) == archiveSum && exists(dest) {
		return dest, nil
	}
	if err := os.MkdirAll(f.Dir, 0o755); err != nil {
		return "", err
	}
	// On disk, both: held in memory they are 150 MB, which the agent would
	// keep for minutes on a machine that may have 1 GB.
	archive, err := os.CreateTemp(f.Dir, ".uv-*.tar.gz")
	if err != nil {
		return "", err
	}
	defer func() { _ = archive.Close(); _ = os.Remove(archive.Name()) }()
	if err := fetchVerified(ctx, get, url, archiveSum, archive, func() error {
		if err := archive.Truncate(0); err != nil {
			return err
		}
		_, err := archive.Seek(0, io.SeekStart)
		return err
	}); err != nil {
		return "", err
	}
	if _, err := archive.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	tmp := dest + ".tmp"
	if err := uvFromArchive(archive, tmp); err != nil {
		return "", errors.Join(err, os.RemoveAll(tmp))
	}
	if err := os.Rename(tmp, dest); err != nil {
		return "", err
	}
	if err := os.WriteFile(marker, []byte(archiveSum), 0o644); err != nil {
		return "", err
	}
	return dest, nil
}

// url is where the artifact name comes from: its own URL, else the base.
func (f Fetch) url(name string) string {
	if url, ok := f.ArtifactURLs[name]; ok {
		return url
	}
	return strings.TrimRight(f.Base, "/") + "/" + name
}

// ParseArtifactURLs reads ZENTHROS_ARTIFACT_URLS: "name=url" pairs separated
// by white space.
func ParseArtifactURLs(raw string) map[string]string {
	urls := map[string]string{}
	for _, pair := range strings.Fields(raw) {
		if name, url, ok := strings.Cut(pair, "="); ok && name != "" && url != "" {
			urls[name] = url
		}
	}
	return urls
}

func getVerified(ctx context.Context, get func(context.Context, string) (io.ReadCloser, error), url, want string) ([]byte, error) {
	var body bytes.Buffer
	err := fetchVerified(ctx, get, url, want, &body, func() error { body.Reset(); return nil })
	return body.Bytes(), err
}

// fetchVerified writes what url serves to to, and fails when it is not what
// want sums: again, over restart, after each of downloadRetryWaits while the
// failure is the network's.
func fetchVerified(ctx context.Context, get func(context.Context, string) (io.ReadCloser, error), url, want string, to io.Writer, restart func() error) error {
	for attempt := 0; ; attempt++ {
		sum := sha256.New()
		err := fetchOnce(ctx, get, url, io.MultiWriter(to, sum))
		if err == nil {
			if got := hex.EncodeToString(sum.Sum(nil)); !strings.EqualFold(got, want) {
				return fmt.Errorf("checksum mismatch for %s: got %s, want %s", urlredact.URL(url), got, want)
			}
			return nil
		}
		failed := fmt.Errorf("download %s: %w", urlredact.URL(url), urlredact.Error(err))
		if attempt >= len(downloadRetryWaits) || !failedOnTheNetwork(err) {
			return failed
		}
		select {
		case <-ctx.Done():
			return failed
		case <-time.After(downloadRetryWaits[attempt]):
		}
		if err := restart(); err != nil {
			return err
		}
	}
}

func fetchOnce(ctx context.Context, get func(context.Context, string) (io.ReadCloser, error), url string, to io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	body, err := get(ctx, url)
	if err != nil {
		return err
	}
	defer body.Close()
	switch n, err := io.Copy(to, io.LimitReader(body, maxDownload+1)); {
	case err != nil:
		return err
	case n > maxDownload:
		return fmt.Errorf("larger than %d bytes", maxDownload)
	}
	return nil
}

// failedOnTheNetwork reports whether a download's error is the network's or
// a moment's answer (fault.TransientHTTP: 408, 429, any 5xx but 501), not a refusal. A
// server's refusal (no such file, no access) and a name that does not exist
// are final; so is everything this package finds wrong itself.
func failedOnTheNetwork(err error) bool {
	var status *statusError
	if errors.As(err, &status) {
		return fault.TransientHTTP(status.code)
	}
	var dns *net.DNSError
	if errors.As(err, &dns) && dns.IsNotFound {
		return false
	}
	var network net.Error
	return errors.As(err, &network) || errors.Is(err, io.ErrUnexpectedEOF)
}

// sumsEntry finds name's digest in a sha256sum listing.
func sumsEntry(sums []byte, name string) (string, bool) {
	scanner := bufio.NewScanner(bytes.NewReader(sums))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 2 && strings.TrimPrefix(fields[1], "*") == name {
			return fields[0], true
		}
	}
	return "", false
}

// lockRow is upstream.lock's "key arch sha256 url" row for the first key
// starting with prefix, on arch: the same rule as install-agent.sh lock_row.
func lockRow(lock []byte, prefix, arch string) (sum, url string, ok bool) {
	scanner := bufio.NewScanner(bytes.NewReader(lock))
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 4 && strings.HasPrefix(fields[0], prefix) && (fields[1] == arch || fields[1] == "all") {
			return fields[2], fields[3], true
		}
	}
	return "", "", false
}

// uvFromArchive writes the uv binary of an uv release tarball
// (uv-<triple>/uv) to dest.
func uvFromArchive(archive io.Reader, dest string) error {
	gz, err := gzip.NewReader(archive)
	if err != nil {
		return fmt.Errorf("uv archive: %w", err)
	}
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return errors.New("uv archive has no uv binary")
		}
		if err != nil {
			return fmt.Errorf("uv archive: %w", err)
		}
		if hdr.Typeflag == tar.TypeReg && path.Base(hdr.Name) == "uv" {
			out, err := os.OpenFile(dest, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o755)
			if err != nil {
				return err
			}
			_, err = io.Copy(out, io.LimitReader(tr, maxDownload))
			return errors.Join(err, out.Close())
		}
	}
}

func httpGet(ctx context.Context, url string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, &statusError{code: resp.StatusCode, status: resp.Status}
	}
	return resp.Body, nil
}
