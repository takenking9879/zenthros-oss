// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/takenking9879/zenthros-oss/operator/agent/agepayload"
	"github.com/takenking9879/zenthros-oss/operator/agent/reportkey"
	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
	pkgagepayload "github.com/takenking9879/zenthros-oss/operator/pkg/agepayload"
)

// On Kubernetes the report key lives in a Secret: created on first start,
// the same on the next, so a restarted agent pod with an emptyDir spool
// keeps accepting a running job's reports.
func TestReportKeySecretIsCreatedOnceAndKept(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(testutil.Scheme(t, corev1.AddToScheme)).Build()
	ctx := context.Background()
	first, err := loadReportKeySecret(ctx, c, "zenthros-system", reportkey.DefaultSecretName)
	if err != nil || len(first) != reportkey.Size {
		t.Fatalf("first load: %v", err)
	}
	again, err := loadReportKeySecret(ctx, c, "zenthros-system", reportkey.DefaultSecretName)
	if err != nil || !bytes.Equal(first, again) {
		t.Fatalf("second load changed the key: %v", err)
	}
	var secret corev1.Secret
	if err := c.Get(ctx, client.ObjectKey{Namespace: "zenthros-system", Name: reportkey.DefaultSecretName}, &secret); err != nil {
		t.Fatal(err)
	}
}

// Two starts racing to create the Secret both read the one made first: a
// pod that kept its own key would sign tokens the other refuses.
func TestARaceToCreateTheReportKeyReadsTheFirstOne(t *testing.T) {
	ctx := context.Background()
	theirs := []byte("0123456789abcdef0123456789abcdef")
	base := fake.NewClientBuilder().WithScheme(testutil.Scheme(t, corev1.AddToScheme)).Build()
	c := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			first := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: obj.GetNamespace(), Name: obj.GetName()},
				Data: map[string][]byte{reportkey.SecretKey: theirs}}
			if err := cl.Create(ctx, first); err != nil {
				return err
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	key, err := loadReportKeySecret(ctx, c, "zenthros-system", reportkey.DefaultSecretName)
	if err != nil || !bytes.Equal(key, theirs) {
		t.Fatalf("key = %q, %v; want the first start's", key, err)
	}
}

// A payload sealed to the identity an operator rotates away still opens:
// identity moved to identity.previous, the next start adds a new current
// one beside it.
func TestAgeSecretRotatesWithOverlap(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(testutil.Scheme(t, corev1.AddToScheme)).Build()
	ctx := context.Background()
	key := client.ObjectKey{Namespace: "zenthros-system", Name: agepayload.DefaultSecretName}
	original, err := loadAgeSecret(ctx, c, key.Namespace, key.Name)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := pkgagepayload.Encrypt([]byte("token"), original.Recipients())
	if err != nil {
		t.Fatal(err)
	}
	var secret corev1.Secret
	if err := c.Get(ctx, key, &secret); err != nil {
		t.Fatal(err)
	}
	secret.Data["identity.previous"] = secret.Data["identity"]
	delete(secret.Data, "identity")
	if err := c.Update(ctx, &secret); err != nil {
		t.Fatal(err)
	}
	rotated, err := loadAgeSecret(ctx, c, key.Namespace, key.Name)
	if err != nil {
		t.Fatal(err)
	}
	if len(rotated.Recipients()) != 2 {
		t.Fatalf("overlap recipients = %d, want 2", len(rotated.Recipients()))
	}
	if _, err := rotated.Decrypt(sealed); err != nil {
		t.Fatalf("overlap decrypt: %v", err)
	}
	again, err := loadAgeSecret(ctx, c, key.Namespace, key.Name)
	if err != nil || len(again.Recipients()) != 2 || again.Recipients()[0] != rotated.Recipients()[0] {
		t.Fatalf("the new identity was not kept: %v, %v", again.Recipients(), err)
	}
}

// A Secret there with no identity in it gets one.
func TestAnEmptyAgeSecretGetsAnIdentity(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(testutil.Scheme(t, corev1.AddToScheme)).WithObjects(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: agepayload.DefaultSecretName},
		Data:       map[string][]byte{},
	}).Build()
	bundle, err := loadAgeSecret(context.Background(), c, "ns", agepayload.DefaultSecretName)
	if err != nil || len(bundle.Recipients()) != 1 {
		t.Fatalf("recipients = %v, %v", bundle.Recipients(), err)
	}
}

// A refusal to read the Secret is the agent's to report, not a reason to
// make another key.
func TestASecretThatCannotBeReadMakesNoKey(t *testing.T) {
	denied := errors.New("forbidden")
	base := fake.NewClientBuilder().WithScheme(testutil.Scheme(t, corev1.AddToScheme)).Build()
	c := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return denied
		},
	})
	if _, err := loadReportKeySecret(context.Background(), c, "ns", reportkey.DefaultSecretName); !errors.Is(err, denied) {
		t.Fatalf("err = %v, want the read's", err)
	}
	var list corev1.SecretList
	if err := base.List(context.Background(), &list); err != nil || len(list.Items) != 0 {
		t.Fatalf("secrets made: %d, %v", len(list.Items), err)
	}
}
