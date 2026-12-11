// SPDX-License-Identifier: Apache-2.0

// Package reportkey holds the agent's report-token key. A job's report token
// is HMAC(key, job id): the agent issues the same token for a job after a
// restart or the loss of its spool, so a running job's reports keep being
// accepted. The key never leaves the agent's machine or namespace.
package reportkey

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

const (
	// Size is the key length in bytes.
	Size = 32
	// DefaultPath is where a machine keeps its key.
	DefaultPath = "/var/lib/zenthros/report.key"
	// DefaultSecretName is the Secret a Kubernetes agent keeps its key in.
	DefaultSecretName = "zenthros-agent-report-key"
	// SecretKey is the key's entry in that Secret.
	SecretKey = "key"
)

// Generate makes a new key.
func Generate() ([]byte, error) {
	key := make([]byte, Size)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate report key: %w", err)
	}
	return key, nil
}

// LoadFile reads the key at path, creating it (0600) on first use. Two agents
// racing to create it both end up with the one that was linked first.
func LoadFile(path string) ([]byte, error) {
	key, err := os.ReadFile(path)
	if err == nil {
		if len(key) != Size {
			return nil, fmt.Errorf("report key %s has %d bytes, want %d", path, len(key), Size)
		}
		return key, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("read report key: %w", err)
	}
	key, err = Generate()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create report key directory: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".report.key-*")
	if err != nil {
		return nil, fmt.Errorf("create report key: %w", err)
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(key); err != nil {
		tmp.Close()
		return nil, fmt.Errorf("write report key: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return nil, fmt.Errorf("write report key: %w", err)
	}
	// Link, not rename: an existing key is never replaced.
	if err := os.Link(tmp.Name(), path); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("install report key: %w", err)
	}
	return LoadFile(path)
}
