// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"maps"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/takenking9879/zenthros-oss/operator/agent/agepayload"
	"github.com/takenking9879/zenthros-oss/operator/agent/reportkey"
	"github.com/takenking9879/zenthros-oss/operator/pkg/owner"
)

// What an agent on Kubernetes keeps in Secrets of its namespace, where an
// agent on a machine keeps files: its report key and its age bundle. Each
// is made on its first start and read the same on the next, so a restarted
// pod keeps accepting a running job's reports and opening its payloads.

// loadReportKeySecret is the report key kept in the Secret namespace/name.
func loadReportKeySecret(ctx context.Context, c client.Client, namespace, name string) ([]byte, error) {
	secret, err := ensureSecret(ctx, c, namespace, name, func() (map[string][]byte, error) {
		key, err := reportkey.Generate()
		return map[string][]byte{reportkey.SecretKey: key}, err
	})
	if err != nil {
		return nil, fmt.Errorf("report key secret: %w", err)
	}
	key := secret.Data[reportkey.SecretKey]
	if len(key) != reportkey.Size {
		return nil, fmt.Errorf("report key secret %s/%s has a %d-byte %q, want %d", namespace, name, len(key), reportkey.SecretKey, reportkey.Size)
	}
	return key, nil
}

// loadAgeSecret is the age bundle kept in the Secret namespace/name. One
// an operator rotated (identity moved to identity.previous) gets a new
// current identity, kept beside the previous one.
func loadAgeSecret(ctx context.Context, c client.Client, namespace, name string) (agepayload.Bundle, error) {
	secret, err := ensureSecret(ctx, c, namespace, name, func() (map[string][]byte, error) {
		bundle, err := agepayload.Generate()
		return bundle.SecretData(), err
	})
	if err != nil {
		return agepayload.Bundle{}, fmt.Errorf("age identity secret: %w", err)
	}
	stored, err := agepayload.FromSecretData(secret.Data)
	if err != nil {
		return agepayload.Bundle{}, err
	}
	bundle, made, err := stored.Completed()
	if err != nil || !made {
		return bundle, err
	}
	if secret.Data == nil {
		secret.Data = map[string][]byte{}
	}
	maps.Copy(secret.Data, bundle.SecretData())
	if err := c.Update(ctx, &secret); err != nil {
		return agepayload.Bundle{}, fmt.Errorf("store age identity secret: %w", err)
	}
	return bundle, nil
}

// ensureSecret reads the Secret namespace/name, creating it with made's
// data on its first use. The namespace is the agent's: a Secret there is
// its own, so when two starts race to create it both read the first one.
func ensureSecret(ctx context.Context, c client.Client, namespace, name string, made func() (map[string][]byte, error)) (corev1.Secret, error) {
	key := client.ObjectKey{Namespace: namespace, Name: name}
	var secret corev1.Secret
	err := c.Get(ctx, key, &secret)
	if !apierrors.IsNotFound(err) {
		if err != nil {
			return corev1.Secret{}, fmt.Errorf("get %s: %w", key, err)
		}
		return secret, nil
	}
	data, err := made()
	if err != nil {
		return corev1.Secret{}, err
	}
	secret = corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}, Type: corev1.SecretTypeOpaque, Data: data}
	if err := owner.CreateOwned(ctx, c, &secret, func(client.Object) bool { return true }); err != nil {
		return corev1.Secret{}, fmt.Errorf("create %s: %w", key, err)
	}
	return secret, nil
}
