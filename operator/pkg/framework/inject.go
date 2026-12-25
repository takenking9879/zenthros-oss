// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// PodTemplate is where the object describes pods: a path to pod templates
// (metadata and spec), and the container of each that runs the job.
type PodTemplate struct {
	Path      string       `json:"path"`
	Container ContainerRef `json:"container"`
	// Make: an object with no template there, or one with no containers,
	// gets one with the named container, which the operator fills (Spark's
	// pod templates are a base it completes).
	Make bool `json:"make,omitempty"`
	// KeepWorkingDir leaves the container in the image's working directory
	// unless the job names one: Spark stages local files into it, and the
	// job's code mounted there would be copied onto itself.
	KeepWorkingDir bool `json:"keepWorkingDir,omitempty"`
}

// The prefixes Zenthros keeps for itself: an object that already uses one
// is refused, never overwritten.
const (
	reservedName  = "zenthros-"
	reservedEnv   = "ZENTHROS_"
	reservedLabel = "zenthros.ai/"
)

// Inject adds to obj, at each pod template its profile names, what the job
// asks for: Zenthros's labels on the pods (the job's ID, by which its pods
// are found), its env, its code and its secret sources in the workload
// container, and the volumes and init containers they need. It only adds. A
// name Zenthros keeps (zenthros-*, ZENTHROS_*, zenthros.ai/) that the object
// already uses, one it adds that the object already has, or a field it
// would set to another value than the object's is refused, naming both.
// The working directory the job's code gives is set only where the
// container has none. An object with no pod template to inject into is
// refused when the job asks for its code, secrets, working directory or
// env there.
func (r *Registry) Inject(obj *unstructured.Unstructured, spec jobspec.JobSpec) error {
	p := r.Of(obj.GroupVersionKind().GroupKind())
	var templates []template
	if p != nil {
		for _, pt := range p.PodTemplates {
			found := MustPath(pt.Path).Maps(obj.Object)
			if pt.Make && len(found) == 0 {
				made, ok := MustPath(pt.Path).Make(obj.Object)
				if !ok {
					return fmt.Errorf("%s at %s: not an object", obj.GetKind(), pt.Path)
				}
				found = append(found, made)
			}
			for _, m := range found {
				if spec := child(m, "spec"); pt.Make && spec["containers"] == nil {
					spec["containers"] = []any{map[string]any{"name": pt.Container.Name}}
				}
				templates = append(templates, template{path: pt.Path, ref: pt.Container, keepWD: pt.KeepWorkingDir, obj: m})
			}
		}
	}
	if len(templates) == 0 {
		if asks := injectionAsked(spec); asks != "" {
			return fmt.Errorf("the job sets %s, and Zenthros knows no pod template in a %s to put it in: write it in the object", asks, obj.GetKind())
		}
		return nil
	}
	uids := k8spod.DefaultRuntime
	if p.RuntimeUID != nil {
		uids = k8spod.RuntimeUIDs{Source: *p.RuntimeUID, Secrets: *p.RuntimeUID}
	}
	pod := corev1.PodSpec{Containers: []corev1.Container{{Name: "workload", Env: sortedEnv(spec.Env)}}}
	k8spod.ApplySourceAs(&pod, spec, uids.Source)
	k8spod.ApplyUV(&pod, spec)
	k8spod.ApplySecretSourcesAsUser(&pod, spec.SecretSources, uids.Secrets)
	fragment := fragmentOf(pod, k8spod.WorkloadPodLabels(spec), spec.WorkingDir)
	for _, t := range templates {
		if err := t.add(fragment); err != nil {
			return fmt.Errorf("%s at %s: %w", obj.GetKind(), t.path, err)
		}
	}
	return nil
}

// injectionAsked names what the job asks to put in the object's pods, if
// anything: the env the hub derives for every job is not asked.
func injectionAsked(spec jobspec.JobSpec) string {
	switch {
	case !reflect.DeepEqual(spec.Source, v1.Source{}):
		return "source"
	case len(spec.SecretSources) > 0:
		return "secretSources"
	case spec.WorkingDir != "":
		return "workingDir"
	}
	for name := range spec.Env {
		if !strings.HasPrefix(name, reservedEnv) {
			return "env " + name
		}
	}
	return ""
}

// fragment is what a pod template gets, unstructured.
type fragment struct {
	labels         map[string]string
	volumes        []map[string]any
	initContainers []map[string]any
	env            []map[string]any
	volumeMounts   []map[string]any
	// workingDir is set where the container has none; explicit, the job
	// asked for it and another one is a conflict.
	workingDir string
	explicitWD bool
	// podSecurity and containerSecurity are fields set where unset.
	podSecurity       map[string]any
	containerSecurity map[string]any
}

func fragmentOf(pod corev1.PodSpec, labels map[string]string, workingDir string) fragment {
	c := pod.Containers[0]
	f := fragment{labels: labels, workingDir: c.WorkingDir}
	if workingDir != "" {
		f.workingDir, f.explicitWD = workingDir, true
	}
	for _, v := range pod.Volumes {
		f.volumes = append(f.volumes, toMap(&v))
	}
	for _, i := range pod.InitContainers {
		f.initContainers = append(f.initContainers, toMap(&i))
	}
	for _, e := range c.Env {
		f.env = append(f.env, toMap(&e))
	}
	for _, m := range c.VolumeMounts {
		f.volumeMounts = append(f.volumeMounts, toMap(&m))
	}
	if pod.SecurityContext != nil {
		f.podSecurity = toMap(pod.SecurityContext)
	}
	if c.SecurityContext != nil {
		f.containerSecurity = toMap(c.SecurityContext)
	}
	return f
}

func toMap(obj any) map[string]any {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		panic(err) // a core type always converts
	}
	return m
}

func sortedEnv(env map[string]string) []corev1.EnvVar {
	names := make([]string, 0, len(env))
	for name := range env {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]corev1.EnvVar, 0, len(env))
	for _, name := range names {
		out = append(out, corev1.EnvVar{Name: name, Value: env[name]})
	}
	return out
}

// template is one pod template of the object.
type template struct {
	path   string
	ref    ContainerRef
	keepWD bool
	obj    map[string]any
}

func (t template) add(f fragment) error {
	spec := child(t.obj, "spec")
	containers, _ := spec["containers"].([]any)
	if err := refuseReserved(t.obj, spec, containers); err != nil {
		return err
	}
	container, err := t.container(containers)
	if err != nil {
		return err
	}
	labels := child(child(t.obj, "metadata"), "labels")
	keys := make([]string, 0, len(f.labels))
	for k := range f.labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if have, ok := labels[k]; ok && have != f.labels[k] {
			return fmt.Errorf("label %s is %v, and the job's is %q", k, have, f.labels[k])
		}
		labels[k] = f.labels[k]
	}
	if err := appendNamed(spec, "volumes", f.volumes, "name"); err != nil {
		return err
	}
	if err := appendNamed(spec, "initContainers", f.initContainers, "name"); err != nil {
		return err
	}
	if err := appendNamed(container, "env", f.env, "name"); err != nil {
		return err
	}
	if err := appendNamed(container, "volumeMounts", f.volumeMounts, "name", "mountPath"); err != nil {
		return err
	}
	if f.workingDir != "" && (f.explicitWD || !t.keepWD) {
		switch have, _ := container["workingDir"].(string); {
		case have == "":
			container["workingDir"] = f.workingDir
		case have != f.workingDir && f.explicitWD:
			return fmt.Errorf("container %v has workingDir %q, and the job's is %q", container["name"], have, f.workingDir)
		}
	}
	if err := setUnset(spec, "securityContext", f.podSecurity, "the pod's securityContext"); err != nil {
		return err
	}
	return setUnset(container, "securityContext", f.containerSecurity, fmt.Sprintf("container %v's securityContext", container["name"]))
}

// container is the template's container the job runs in.
func (t template) container(containers []any) (map[string]any, error) {
	if t.ref.Name != "" {
		for _, c := range containers {
			if m, ok := c.(map[string]any); ok && m["name"] == t.ref.Name {
				return m, nil
			}
		}
		return nil, fmt.Errorf("no container %q to run the job in", t.ref.Name)
	}
	if t.ref.Index >= len(containers) {
		return nil, fmt.Errorf("no container %d to run the job in (it has %d)", t.ref.Index, len(containers))
	}
	m, ok := containers[t.ref.Index].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("container %d is not an object", t.ref.Index)
	}
	return m, nil
}

// refuseReserved refuses a name Zenthros keeps that the template already
// uses: a volume, a container, an env variable or a pod label.
func refuseReserved(tmpl, spec map[string]any, containers []any) error {
	labels, _ := child(tmpl, "metadata")["labels"].(map[string]any)
	for k := range labels {
		if strings.HasPrefix(k, reservedLabel) {
			return fmt.Errorf("label %s: Zenthros keeps %s* labels", k, reservedLabel)
		}
	}
	initContainers, _ := spec["initContainers"].([]any)
	volumes, _ := spec["volumes"].([]any)
	for _, list := range [][]any{volumes, initContainers, containers} {
		for _, item := range list {
			if name, _ := item.(map[string]any)["name"].(string); strings.HasPrefix(name, reservedName) {
				return fmt.Errorf("%q: Zenthros keeps %s* names", name, reservedName)
			}
		}
	}
	for _, c := range slices.Concat(containers, initContainers) {
		env, _ := c.(map[string]any)["env"].([]any)
		for _, e := range env {
			if name, _ := e.(map[string]any)["name"].(string); strings.HasPrefix(name, reservedEnv) {
				return fmt.Errorf("env %s: Zenthros keeps %s* variables", name, reservedEnv)
			}
		}
	}
	return nil
}

// appendNamed appends items to obj[field], refusing one whose key (its
// name, or its mount path) an item there already has.
func appendNamed(obj map[string]any, field string, items []map[string]any, keys ...string) error {
	if len(items) == 0 {
		return nil
	}
	have, _ := obj[field].([]any)
	for _, item := range items {
		for _, existing := range have {
			e, _ := existing.(map[string]any)
			for _, key := range keys {
				if e[key] == item[key] {
					return fmt.Errorf("%s already has %s %v, which the job's %s needs: %v, and the job's %v", field, key, item[key], field, e, item)
				}
			}
		}
		have = append(have, item)
	}
	obj[field] = have
	return nil
}

// setUnset sets each field of want that parent[field] lacks, and refuses
// one it has with another value. Nothing to set adds nothing.
func setUnset(parent map[string]any, field string, want map[string]any, what string) error {
	if len(want) == 0 {
		return nil
	}
	obj := child(parent, field)
	for k, v := range want {
		if have, ok := obj[k]; ok && !reflect.DeepEqual(have, v) {
			return fmt.Errorf("%s.%s is %v, and the job needs %v", what, k, have, v)
		}
		obj[k] = v
	}
	return nil
}

// child is obj[key] as an object, made if it is not there.
func child(obj map[string]any, key string) map[string]any {
	if m, ok := obj[key].(map[string]any); ok {
		return m
	}
	m := map[string]any{}
	obj[key] = m
	return m
}
