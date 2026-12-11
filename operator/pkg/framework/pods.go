// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
)

// ownerDepth is how far up a pod's owners the object is looked for: a
// PyTorchJob owns its pods directly, a batch Job owns them, a Deployment owns
// them through a ReplicaSet, and a JobSet through a Job.
const ownerDepth = 3

// Pods are the object's pods, newest first. With a selector, those it picks.
// Else those with the object's job label (k8spod.LabelJobID), read from
// cached: the agent's status cache holds them. With none of those, unless
// its profile has pod templates (Inject labels every pod made from them, and
// none means none yet), the namespace's pods whose owner chain reaches the
// object within ownerDepth, read from live: a pod its operator made from a
// template the agent did not label. Never the pods of an object of the same
// kind and name deleted before this one.
func (r *Registry) Pods(ctx context.Context, cached, live client.Reader, obj *unstructured.Unstructured, selector *metav1.LabelSelector) ([]corev1.Pod, error) {
	in := client.InNamespace(obj.GetNamespace())
	var list corev1.PodList
	switch {
	case selector != nil:
		picks, err := metav1.LabelSelectorAsSelector(selector)
		if err != nil {
			return nil, fmt.Errorf("manifest.logSelector: %w", err)
		}
		if err := live.List(ctx, &list, in, client.MatchingLabelsSelector{Selector: picks}); err != nil {
			return nil, fmt.Errorf("list pods of %s/%s: %w", obj.GetKind(), obj.GetName(), err)
		}
	default:
		if err := cached.List(ctx, &list, in, client.MatchingLabels{k8spod.LabelJobID: obj.GetLabels()[k8spod.LabelJobID]}); err != nil {
			return nil, fmt.Errorf("list pods of %s/%s: %w", obj.GetKind(), obj.GetName(), err)
		}
		if p := r.Of(obj.GroupVersionKind().GroupKind()); len(list.Items) > 0 || p != nil && len(p.PodTemplates) > 0 {
			break
		}
		if err := live.List(ctx, &list, in); err != nil {
			return nil, fmt.Errorf("list pods of %s/%s: %w", obj.GetKind(), obj.GetName(), err)
		}
		owned := ownerChain{ctx: ctx, reads: live, namespace: obj.GetNamespace(), root: obj.GetUID(), seen: map[types.UID]bool{}}
		list.Items = slices.DeleteFunc(list.Items, func(p corev1.Pod) bool { return !owned.reaches(p.OwnerReferences, ownerDepth) })
	}
	// A re-run of the job makes its object again under the same name while
	// the one deleted before it still has pods with the job's label: those
	// are its controller's, an object of this kind and name with another UID.
	pods := slices.DeleteFunc(list.Items, func(p corev1.Pod) bool {
		c := metav1.GetControllerOf(&p)
		return c != nil && c.Kind == obj.GetKind() && c.Name == obj.GetName() && c.UID != obj.GetUID()
	})
	slices.SortFunc(pods, func(a, b corev1.Pod) int { return b.CreationTimestamp.Compare(a.CreationTimestamp.Time) })
	return pods, nil
}

// ownerChain walks ownerReferences up to the root object, reading each owner
// once.
type ownerChain struct {
	ctx       context.Context
	reads     client.Reader
	namespace string
	root      types.UID
	seen      map[types.UID]bool
}

func (o ownerChain) reaches(refs []metav1.OwnerReference, depth int) bool {
	if depth <= 0 {
		return false
	}
	for _, r := range refs {
		if r.UID == o.root {
			return true
		}
	}
	for _, r := range refs {
		if reached, ok := o.seen[r.UID]; ok {
			if reached {
				return true
			}
			continue
		}
		o.seen[r.UID] = false
		gv, err := schema.ParseGroupVersion(r.APIVersion)
		if err != nil {
			continue
		}
		owner := &unstructured.Unstructured{}
		owner.SetGroupVersionKind(gv.WithKind(r.Kind))
		if err := o.reads.Get(o.ctx, client.ObjectKey{Namespace: o.namespace, Name: r.Name}, owner); err != nil {
			continue
		}
		if o.reaches(owner.GetOwnerReferences(), depth-1) {
			o.seen[r.UID] = true
			return true
		}
	}
	return false
}
