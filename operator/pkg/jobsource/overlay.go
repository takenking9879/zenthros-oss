// SPDX-License-Identifier: Apache-2.0

package jobsource

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
)

// MaxCodeBytes bounds what Overlay unpacks: a tarball of a few hundred KiB
// can unpack to gigabytes. The SDK's core unpacks to ~1.5 MiB.
const MaxCodeBytes = 64 << 20

// ErrNotJoinable is code Overlay cannot join: not a gzipped tarball, or one
// that unpacks to more than MaxCodeBytes.
var ErrNotJoinable = errors.New("code that cannot be joined")

// Overlay is base's entries, then overlay's, as one gzipped tarball:
// unpacked in order, an overlay file replaces a base file of the same name.
// A cluster's agent joins a job's source.pythonPathRef bundle (the SDK's
// core) and its own code so, for a pod that sees no machine's directory.
// The same parts always join to the same bytes.
func Overlay(base, overlay []byte) ([]byte, error) {
	var out bytes.Buffer
	gz := gzip.NewWriter(&out)
	tw := tar.NewWriter(gz)
	left := int64(MaxCodeBytes)
	for _, part := range [][]byte{base, overlay} {
		if err := appendEntries(tw, part, &left); err != nil {
			return nil, err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// appendEntries writes the entries of the gzipped tarball data to tw,
// taking each one's bytes and header block from left.
func appendEntries(tw *tar.Writer, data []byte, left *int64) error {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("%w: not a gzipped tarball: %w", ErrNotJoinable, err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%w: %w", ErrNotJoinable, err)
		}
		if *left -= hdr.Size + 512; *left < 0 {
			return fmt.Errorf("%w: it unpacks to more than %d MiB", ErrNotJoinable, MaxCodeBytes>>20)
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return fmt.Errorf("%w: entry %q: %w", ErrNotJoinable, hdr.Name, err)
		}
		if _, err := io.Copy(tw, tr); err != nil {
			return fmt.Errorf("%w: entry %q: %w", ErrNotJoinable, hdr.Name, err)
		}
	}
}
