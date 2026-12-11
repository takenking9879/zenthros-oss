// SPDX-License-Identifier: Apache-2.0

package jobsource

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
)

// A cluster's agent joins the SDK's core and a call's own files: the call's
// unpack after the core, replacing the core's of the same name, and the
// same two parts always join to the same bytes.
func TestAnOverlayIsUnpackedAfterItsBase(t *testing.T) {
	base := testutil.TarGz(t, testutil.File{Name: "zenthros/a.py", Body: "core"}, testutil.File{Name: "zenthros/b.py", Body: "core b"})
	overlay := testutil.TarGz(t, testutil.File{Name: "zenthros/b.py", Body: "call b"}, testutil.File{Name: ".zenthros/job/call.pkl", Body: "call"})
	joined, err := Overlay(base, overlay)
	if err != nil {
		t.Fatal(err)
	}
	want := []testutil.File{{Name: "zenthros/a.py", Body: "core"}, {Name: "zenthros/b.py", Body: "core b"},
		{Name: "zenthros/b.py", Body: "call b"}, {Name: ".zenthros/job/call.pkl", Body: "call"}}
	if got := testutil.Untar(t, joined); !slices.Equal(got, want) {
		t.Fatalf("joined = %+v, want %+v", got, want)
	}
	dir := t.TempDir()
	if err := ExtractInline(strings.NewReader(base64.StdEncoding.EncodeToString(joined)), dir); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "zenthros", "b.py")); string(b) != "call b" {
		t.Fatalf("unpacked zenthros/b.py = %q, want the call's", b)
	}
	again, err := Overlay(base, overlay)
	if err != nil || !bytes.Equal(again, joined) {
		t.Fatalf("the same parts joined to other bytes (%v)", err)
	}
}

// What is joined is bounded: a tarball of a few hundred KiB can unpack to
// gigabytes. One that is not a gzipped tarball is refused too.
func TestAnOverlayTooLargeOrNotATarballIsRefused(t *testing.T) {
	var raw bytes.Buffer
	gz := gzip.NewWriter(&raw)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: "big", Mode: 0o644, Size: MaxCodeBytes + 1, Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	_, _ = tw.Write([]byte("only the start"))
	_ = gz.Close()
	small := testutil.TarGz(t, testutil.File{Name: "a", Body: "a"})
	if _, err := Overlay(small, raw.Bytes()); !errors.Is(err, ErrNotJoinable) {
		t.Fatalf("an entry over the bound = %v, want ErrNotJoinable", err)
	}
	if _, err := Overlay([]byte("not gzip"), small); !errors.Is(err, ErrNotJoinable) {
		t.Fatalf("a base that is no tarball = %v, want ErrNotJoinable", err)
	}
}
