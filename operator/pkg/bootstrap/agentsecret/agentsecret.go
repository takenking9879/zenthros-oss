// SPDX-License-Identifier: Apache-2.0

// Package agentsecret is a cluster agent's TLS Secret: where its
// enrollment Job writes the credentials an enrollment left, and where the
// agent's Deployment reads them.
package agentsecret

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/takenking9879/zenthros-oss/operator/pkg/bootstrap"
)

// The enrollment Job of a cluster's agent says where the agent's TLS Secret
// goes: its own namespace (the downward API) and the chart's
// agent.tls.secretName. A cluster attached to a Workspace installs the chart
// once per machine, each in a namespace of its own; the hub's own agent is in
// zenthros-system.
const (
	EnvNamespace     = "POD_NAMESPACE"
	EnvTLSSecret     = "ZENTHROS_AGENT_TLS_SECRET"
	defaultNamespace = "zenthros-system"
	defaultTLSSecret = "zenthros-agent-tls"
)

// Key is the cluster agent's TLS Secret, from getenv.
func Key(getenv func(string) string) client.ObjectKey {
	key := client.ObjectKey{Namespace: strings.TrimSpace(getenv(EnvNamespace)), Name: strings.TrimSpace(getenv(EnvTLSSecret))}
	if key.Namespace == "" {
		key.Namespace = defaultNamespace
	}
	if key.Name == "" {
		key.Name = defaultTLSSecret
	}
	return key
}

// Ready reports whether the agent's TLS Secret holds credentials that have
// not expired: an enrollment Job run again finds the cluster enrolled. An
// expired certificate is not ready (bootstrap.Unexpired).
func Ready(ctx context.Context, c client.Client) (bool, error) {
	secret := &corev1.Secret{}
	key := Key(os.Getenv)
	if err := c.Get(ctx, key, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("read %s: %w", key, err)
	}
	for _, name := range bootstrap.CredentialFiles {
		if len(secret.Data[name]) == 0 {
			return false, nil
		}
	}
	return bootstrap.Unexpired(secret.Data["agent.crt"]), nil
}

// Write writes the credentials an enrollment left in stateDir to the
// agent's TLS Secret, which the agent's Deployment waits for.
func Write(ctx context.Context, c client.Client, stateDir string) error {
	data := make(map[string][]byte, len(bootstrap.CredentialFiles))
	for _, name := range bootstrap.CredentialFiles {
		body, err := os.ReadFile(filepath.Join(stateDir, name))
		if err != nil {
			return fmt.Errorf("read %s: %w", name, err)
		}
		data[name] = body
	}
	key := Key(os.Getenv)
	existing := &corev1.Secret{}
	err := c.Get(ctx, key, existing)
	if err == nil {
		existing.Data = data
		return c.Update(ctx, existing)
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("read %s: %w", key, err)
	}
	return c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}, Data: data})
}
