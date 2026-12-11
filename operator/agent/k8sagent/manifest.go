// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utiljson "k8s.io/apimachinery/pkg/util/json"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
	"github.com/takenking9879/zenthros-oss/operator/pkg/capability"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec/fingerprint"
)

// Manifest: any namespaced object the user wrote. The operator that owns the
// kind runs it; the agent applies it, reads its status by the job's contract
// and relays every refusal (RBAC, an operator's webhook, a validating
// admission policy, an unknown kind) exactly as the API server returned it.

const (
	// fieldOwner is the server-side apply field manager of every object the
	// agent applies (apply).
	fieldOwner = "zenthros-agent"
	// ManifestContractAnnotation keeps what the job says over the object's
	// profile (framework.Override) on the object itself, so status and logs
	// need nothing but the handle.
	ManifestContractAnnotation = "zenthros.ai/manifest-contract"
)

// manifestDenied are kinds a Manifest never creates, whatever RBAC allows:
// they would grant the workload, or anyone in the namespace, more than the
// job asked for.
var manifestDenied = map[schema.GroupKind]bool{
	{Group: "rbac.authorization.k8s.io", Kind: "Role"}:               true,
	{Group: "rbac.authorization.k8s.io", Kind: "RoleBinding"}:        true,
	{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole"}:        true,
	{Group: "rbac.authorization.k8s.io", Kind: "ClusterRoleBinding"}: true,
	{Group: "", Kind: "ServiceAccount"}:                              true,
}

func invalidManifest(format string, args ...any) error {
	return backend.Classified(backend.ErrInvalid, fmt.Errorf(format, args...))
}

// buildManifest turns the job's manifest into the object the agent applies:
// named after the job, in the job's namespace, labelled like every Zenthros
// workload, with what the job asks injected into its pods by its profile
// (framework.Registry.Inject), and annotated with its fingerprint (the
// object as the job wrote it, its code, secrets and env) and the job's
// override. It refuses what a Manifest never runs, naming both sides of
// every mismatch, a label or annotation Zenthros keeps, a Service kind the
// job does not run as a Service, and an object that does not agree with the
// existing object the job runs on (framework.Registry.Attachment).
func buildManifest(frameworks *framework.Registry, spec jobspec.JobSpec) (*unstructured.Unstructured, error) {
	if spec.Manifest == nil || len(spec.Manifest.Object.Raw) == 0 {
		return nil, invalidManifest("Manifest requires manifest.object")
	}
	obj := &unstructured.Unstructured{}
	// utiljson keeps integers int64, as the API server's own decoder does.
	if err := utiljson.Unmarshal(spec.Manifest.Object.Raw, &obj.Object); err != nil {
		return nil, invalidManifest("manifest.object is not a Kubernetes object: %v", err)
	}
	gvk := obj.GroupVersionKind()
	if gvk.Kind == "" || gvk.Version == "" {
		return nil, invalidManifest("manifest.object needs apiVersion and kind (got apiVersion %q, kind %q)", obj.GetAPIVersion(), obj.GetKind())
	}
	if manifestDenied[gvk.GroupKind()] {
		return nil, invalidManifest("a Manifest cannot create %s: RBAC objects and ServiceAccounts are never applied for a job", gvk.GroupKind())
	}
	if serviceAccountToken(obj) {
		return nil, invalidManifest("a Manifest cannot create a ServiceAccount token Secret: it would hand the job another account's identity")
	}
	if generate := obj.GetGenerateName(); generate != "" {
		return nil, invalidManifest("manifest.object.metadata.generateName %q is not supported: Zenthros names the object %q", generate, spec.Name)
	}
	if ns := obj.GetNamespace(); ns != "" && ns != spec.Namespace {
		return nil, invalidManifest("manifest.object.metadata.namespace %q is not the job's namespace %q", ns, spec.Namespace)
	}
	for field, marks := range map[string]map[string]string{"labels": obj.GetLabels(), "annotations": obj.GetAnnotations()} {
		for key := range marks {
			if strings.HasPrefix(key, "zenthros.ai/") {
				return nil, invalidManifest("manifest.object.metadata.%s %s: Zenthros keeps zenthros.ai/ %s", field, key, field)
			}
		}
	}
	if p := frameworks.Of(gvk.GroupKind()); p != nil && p.Lifecycle == capability.Service && spec.Manifest.Lifecycle != capability.Service {
		return nil, invalidManifest("a %s runs until it is cancelled: set manifest.lifecycle %s", gvk.Kind, capability.Service)
	}
	if err := frameworks.Attachment(obj, spec.Existing); err != nil {
		return nil, invalidManifest("manifest.object: %v", err)
	}
	obj.SetName(spec.Name)
	obj.SetNamespace(spec.Namespace)
	unstructured.RemoveNestedField(obj.Object, "status")
	if err := frameworks.Inject(obj, spec); err != nil {
		return nil, invalidManifest("manifest.object: %v", err)
	}
	contract, err := json.Marshal(framework.OverrideOf(spec.Manifest))
	if err != nil {
		return nil, invalidManifest("manifest status contract: %v", err)
	}
	labels := obj.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	for k, v := range k8spod.WorkloadLabels(spec) {
		labels[k] = v
	}
	obj.SetLabels(labels)
	annotations := fingerprint.Annotated(obj.GetAnnotations(), spec)
	annotations[ManifestContractAnnotation] = string(contract)
	obj.SetAnnotations(annotations)
	return obj, nil
}

// existingIsThere refuses a job whose spec.target.existing is not an object
// of its namespace: the job would wait on nothing.
func (e *Executor) existingIsThere(ctx context.Context, spec jobspec.JobSpec) error {
	existing := spec.Existing
	if existing == nil {
		return nil
	}
	object := &unstructured.Unstructured{}
	object.SetGroupVersionKind(schema.FromAPIVersionAndKind(existing.APIVersion, existing.Kind))
	err := e.client.Get(ctx, client.ObjectKey{Namespace: spec.Namespace, Name: existing.Name}, object)
	switch {
	case apierrors.IsNotFound(err), meta.IsNoMatchError(err):
		return fmt.Errorf("%w: spec.target.existing: %s %s is not in namespace %s", backend.ErrAdmissionRejected, existing.Kind, existing.Name, spec.Namespace)
	case err != nil:
		return fmt.Errorf("get spec.target.existing %s %s/%s: %w", existing.Kind, spec.Namespace, existing.Name, err)
	}
	return nil
}

// serviceAccountToken reports a Secret that asks Kubernetes for an
// account's token.
func serviceAccountToken(obj *unstructured.Unstructured) bool {
	if obj.GroupVersionKind().GroupKind() != (schema.GroupKind{Kind: "Secret"}) {
		return false
	}
	kind, _, _ := unstructured.NestedString(obj.Object, "type")
	_, named := obj.GetAnnotations()[corev1.ServiceAccountNameKey]
	return kind == string(corev1.SecretTypeServiceAccountToken) || named
}

// manifestServiceAccounts are the accounts the object's pods would run as:
// every string under a key that ends in serviceAccountName or serviceAccount,
// in any case, anywhere in it. That is the pod field and its deprecated
// twin, and an operator's own: a field of its spec, or a key of its
// settings map, as spark.kubernetes.authenticate.driver.serviceAccountName.
func manifestServiceAccounts(value any, found map[string]bool) {
	switch v := value.(type) {
	case map[string]any:
		for key, field := range v {
			if name, ok := field.(string); ok && namesAnAccount(key) {
				found[name] = true
				continue
			}
			manifestServiceAccounts(field, found)
		}
	case []any:
		for _, item := range v {
			manifestServiceAccounts(item, found)
		}
	}
}

// namesAnAccount reports a key whose value is a ServiceAccount's name.
func namesAnAccount(key string) bool {
	key = strings.ToLower(key)
	return strings.HasSuffix(key, "serviceaccountname") || strings.HasSuffix(key, "serviceaccount")
}

// refuseUserAccounts refuses a Manifest whose pods run as a Workspace user's
// ServiceAccount. The agent applies the object with its own rights, and a
// Workspace editor could otherwise run a pod as a user who provisions
// machines and read that user's token from its own logs.
// An account the agent cannot read is refused too: it cannot tell.
func (e *Executor) refuseUserAccounts(ctx context.Context, obj *unstructured.Unstructured) error {
	found := map[string]bool{}
	manifestServiceAccounts(obj.Object, found)
	for name := range found {
		if name == "" || name == "default" {
			continue
		}
		account := &corev1.ServiceAccount{}
		err := e.client.Get(ctx, client.ObjectKey{Namespace: obj.GetNamespace(), Name: name}, account)
		switch {
		case apierrors.IsNotFound(err):
			// No such account: Kubernetes refuses the pods themselves.
			continue
		case err != nil:
			return invalidManifest("manifest.object runs as ServiceAccount %q, which the agent cannot read to check (%v)", name, err)
		case account.Labels[v1.LabelUser] != "":
			return invalidManifest("manifest.object runs as ServiceAccount %q, a Workspace user's identity: a job never runs as a person", name)
		}
	}
	return nil
}

// readOverride is what the job said over the object's profile, kept on the
// object when it was applied. An annotation that does not parse (someone
// edited it) says nothing.
func readOverride(obj *unstructured.Unstructured) framework.Override {
	var o framework.Override
	if raw := obj.GetAnnotations()[ManifestContractAnnotation]; raw != "" {
		_ = json.Unmarshal([]byte(raw), &o)
	}
	return o
}
