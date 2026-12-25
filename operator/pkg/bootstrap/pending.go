// SPDX-License-Identifier: Apache-2.0

package bootstrap

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// PendingEnrollment is an enrollment a machine's agent makes itself, through
// the Tailscale node inside its own process (ZENTHROS_NETWORK=
// tailscale-userspace): zenadm join, which has no node, gathers it and
// leaves it in the state directory, mode 0600; the agent brings its node up
// with the key, enrolls through it and deletes the file. A container's agent
// enrolls the same way from its environment.
type PendingEnrollment struct {
	Token             string `json:"token"`
	CACertHash        string `json:"caCertHash"`
	CACertPEM         []byte `json:"caCertPEM,omitempty"`
	BackendType       string `json:"backendType"`
	IdentityDocument  []byte `json:"identityDocument,omitempty"`
	IdentitySignature []byte `json:"identitySignature,omitempty"`
	// TailscaleAuthKey joins the node the first time. The agent drops it
	// from the file once the node is up: a one-time key is spent then.
	TailscaleAuthKey string `json:"tailscaleAuthKey,omitempty"`
}

// PendingEnrollmentFile is where in the state directory the enrollment waits.
const PendingEnrollmentFile = "enroll.json"

// WritePending replaces dir's pending enrollment, readable by its owner only.
func WritePending(dir string, p PendingEnrollment) error {
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".enroll-*")
	if err != nil {
		return fmt.Errorf("write the pending enrollment: %w", err)
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err == nil {
		_, err = tmp.Write(raw)
		if closeErr := tmp.Close(); err == nil {
			err = closeErr
		}
		if err == nil {
			err = os.Rename(tmp.Name(), filepath.Join(dir, PendingEnrollmentFile))
		}
	} else {
		_ = tmp.Close()
	}
	if err != nil {
		return fmt.Errorf("write the pending enrollment: %w", err)
	}
	return nil
}

// ReadPending is dir's pending enrollment, and whether there is one.
func ReadPending(dir string) (PendingEnrollment, bool, error) {
	raw, err := os.ReadFile(filepath.Join(dir, PendingEnrollmentFile))
	if errors.Is(err, fs.ErrNotExist) {
		return PendingEnrollment{}, false, nil
	}
	if err != nil {
		return PendingEnrollment{}, false, fmt.Errorf("read the pending enrollment: %w", err)
	}
	var p PendingEnrollment
	if err := json.Unmarshal(raw, &p); err != nil {
		return PendingEnrollment{}, false, fmt.Errorf("read the pending enrollment %s: %w", filepath.Join(dir, PendingEnrollmentFile), err)
	}
	return p, true, nil
}

// RemovePending deletes dir's pending enrollment, if any.
func RemovePending(dir string) error {
	err := os.Remove(filepath.Join(dir, PendingEnrollmentFile))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove the pending enrollment: %w", err)
	}
	return nil
}

// NodeStateDir is where a machine's agent keeps its tailnet node: beside its
// credentials, in their directory.
func NodeStateDir(dir string) string { return filepath.Join(dir, "tailscale") }

// ForgetIdentity removes the backend dir's machine was: its credentials, the
// token they came from and its tailnet node. A join through the agent's node
// that makes the machine another backend (detached and attached again, or
// from another hub or join line) clears them first, so its agent enrolls
// anew, as a direct join enrolls over them.
func ForgetIdentity(dir string) error {
	for _, name := range append(CredentialFiles, EnrolledTokenFile) {
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("forget the machine's previous backend: %w", err)
		}
	}
	if err := os.RemoveAll(NodeStateDir(dir)); err != nil {
		return fmt.Errorf("forget the machine's previous tailnet node: %w", err)
	}
	return nil
}

// JoinAs makes dir the place of the backend token joins, before anything of it
// is read or its node comes up: for a container's agent, which starts with its
// join in its environment. What another join left there goes first
// (ForgetIdentity), so the agent enrolls anew. What this one left stays: an
// agent started again with it goes on with its credentials, or, while the
// controller has not answered its enrollment, with the node its one-time key
// joined.
func JoinAs(dir, token string) error {
	if _, bare, short := SplitJoinToken(token); short {
		token = bare
	}
	id, err := TokenID(token)
	if err != nil {
		return err
	}
	joined, err := os.ReadFile(filepath.Join(dir, EnrolledTokenFile))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("read the join this container came from: %w", err)
	}
	if string(joined) == id {
		return nil
	}
	if err := ForgetIdentity(dir); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return WriteEnrolledToken(dir, token)
}

// EnrolledTokenFile holds the ID of the token the identity beside it comes
// from (TokenID: its public part, never the secret), so the same join line
// pasted again is the same machine.
const EnrolledTokenFile = "join-token-id"

// WriteEnrolledToken records, in dir, the token its identity comes from.
func WriteEnrolledToken(dir, token string) error {
	id, err := TokenID(token)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, EnrolledTokenFile), []byte(id), 0o644)
}
