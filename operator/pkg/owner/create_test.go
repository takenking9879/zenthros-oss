// SPDX-License-Identifier: Apache-2.0

package owner_test

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/takenking9879/zenthros-oss/operator/pkg/fault"
	"github.com/takenking9879/zenthros-oss/operator/pkg/owner"
)

var gr = schema.GroupResource{Group: "zenthros.ai", Resource: "zenthrosjobs"}

func TestCreateOwned(t *testing.T) {
	ours := func(o client.Object) bool { return o.GetLabels()["owner"] == "me" }
	secret := func(owner string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "ns", Labels: map[string]string{"owner": owner}},
			Data: map[string][]byte{"k": []byte(owner)}}
	}
	t.Run("ours already there is success", func(t *testing.T) {
		c := fake.NewClientBuilder().WithObjects(secret("me")).Build()
		obj := secret("me")
		obj.Data = nil
		if err := owner.CreateOwned(context.Background(), c, obj, ours); err != nil {
			t.Fatal(err)
		}
		if string(obj.Data["k"]) != "me" || obj.ResourceVersion == "" {
			t.Fatalf("obj not filled with what is there: %+v", obj)
		}
	})
	t.Run("someone else's is Exists", func(t *testing.T) {
		c := fake.NewClientBuilder().WithObjects(secret("other")).Build()
		err := owner.CreateOwned(context.Background(), c, secret("me"), ours)
		if fault.Of(err) != fault.Exists || !errors.Is(err, owner.ErrNotOurs) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("a timed-out create that landed is success", func(t *testing.T) {
		base := fake.NewClientBuilder().Build()
		c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if err := cl.Create(ctx, obj, opts...); err != nil {
					return err
				}
				return apierrors.NewServerTimeout(gr, "create", 1)
			},
		})
		if err := owner.CreateOwned(context.Background(), c, secret("me"), ours); err != nil {
			t.Fatal(err)
		}
	})
	// A 500 on a create (etcd "request timed out") may have persisted it:
	// read back, it is ours. Taken for nothing done, the retry under a new
	// nonce found it and refused it as someone else's: an enrollment with
	// a valid token denied for good (R4 ronda 4, M1).
	t.Run("a create that landed and answered 500 is success", func(t *testing.T) {
		base := fake.NewClientBuilder().Build()
		c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if err := cl.Create(ctx, obj, opts...); err != nil {
					return err
				}
				return apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
			},
		})
		if err := owner.CreateOwned(context.Background(), c, secret("me"), ours); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("a refusal is returned as it is", func(t *testing.T) {
		c := interceptor.NewClient(fake.NewClientBuilder().Build().(client.WithWatch), interceptor.Funcs{
			Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
				return apierrors.NewBadRequest("no")
			},
		})
		if err := owner.CreateOwned(context.Background(), c, secret("me"), ours); fault.Of(err) != fault.Invalid {
			t.Fatalf("err = %v", err)
		}
	})
}
