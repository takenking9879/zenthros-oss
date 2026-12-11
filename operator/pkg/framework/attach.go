// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
)

// Attachment checks a job's object against the standing object the job
// names (spec.target.existing): the object's profile says where it names the
// one it runs on (Profile.Attach), and the two must agree. Zenthros fills
// neither: an object that names one the job does not would skip the queue on
// it, and a job that names one its object cannot say it runs on would queue
// for nothing. Both are refused, naming both sides.
func (r *Registry) Attachment(obj *unstructured.Unstructured, existing *v1.ExistingObject) error {
	gk := obj.GroupVersionKind().GroupKind()
	var attach *Attach
	if p := r.Of(gk); p != nil {
		attach = p.Attach
	}
	named := ""
	if attach != nil {
		if values := MustPath(attach.Path).Values(obj.Object); len(values) > 0 {
			named = fmt.Sprint(values[0])
		}
	}
	switch {
	case existing == nil && named == "":
		return nil
	case existing == nil:
		return fmt.Errorf("the %s runs on %s %q (%s): name it in spec.target.existing, so the jobs on it queue", gk.Kind, attach.Kind, named, attach.Path)
	case attach == nil:
		return fmt.Errorf("spec.target.existing names %s %q, but a %s has no way to say it runs on one (its profile has no attach)", existing.Kind, existing.Name, gk)
	}
	group := schema.FromAPIVersionAndKind(existing.APIVersion, existing.Kind).Group
	if group != attach.Group || existing.Kind != attach.Kind {
		return fmt.Errorf("spec.target.existing names a %s, but a %s runs on a %s", schema.GroupKind{Group: group, Kind: existing.Kind}, gk, schema.GroupKind{Group: attach.Group, Kind: attach.Kind})
	}
	if named != existing.Name {
		return fmt.Errorf("spec.target.existing names %s %q, but the %s's %s says %q", existing.Kind, existing.Name, gk.Kind, attach.Path, named)
	}
	return nil
}
