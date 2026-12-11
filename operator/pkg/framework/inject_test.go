// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utiljson "k8s.io/apimachinery/pkg/util/json"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

const (
	jobProfile     = `{group: batch, kind: Job, resource: jobs, podTemplates: [{path: spec.template, container: {index: 0}}]}`
	pytorchProfile = `{group: kubeflow.org, kind: PyTorchJob, resource: pytorchjobs, runtimeUID: 1000,
podTemplates: [{path: "spec.pytorchReplicaSpecs[*].template", container: {name: pytorch}}]}`
)

func objectOf(t *testing.T, text string) *unstructured.Unstructured {
	t.Helper()
	obj := &unstructured.Unstructured{}
	if err := utiljson.Unmarshal([]byte(text), &obj.Object); err != nil {
		t.Fatal(err)
	}
	return obj
}

// usersJob is a batch Job as a user writes it: two containers, its own env,
// volume, mount and labels.
const usersJob = `{"apiVersion":"batch/v1","kind":"Job","metadata":{"name":"train","namespace":"tenant-a","labels":{"team":"ml"}},
"spec":{"backoffLimit":2,"template":{"metadata":{"labels":{"app":"train"}},"spec":{"restartPolicy":"Never",
"volumes":[{"name":"data","emptyDir":{}}],
"containers":[{"name":"main","image":"team/train:1","command":["python","train.py"],"env":[{"name":"MODE","value":"fast"}],
"volumeMounts":[{"name":"data","mountPath":"/data"}]},{"name":"sidecar","image":"busybox"}]}}}}`

func injectedSpec() jobspec.JobSpec {
	return jobspec.JobSpec{
		ID: "uid-1", Name: "train", Namespace: "tenant-a", Tenant: "a", Kind: v1.WorkloadKindManifest,
		Labels: map[string]string{"run": "7"},
		Source: v1.Source{Inline: "H4sIAAAAAAAA"},
		SecretSources: []v1.SecretSourceRef{
			{Type: v1.SecretSourceTypeKubernetes, Name: "hf", Key: "token", Materialization: v1.SecretMaterialization{Mode: v1.SecretMaterializationFile}},
			{Type: v1.SecretSourceTypeKubernetes, Name: "wandb", Key: "key", Materialization: v1.SecretMaterialization{Mode: v1.SecretMaterializationEnv, EnvName: "WANDB_API_KEY"}},
		},
		Env: map[string]string{"LEARNING_RATE": "0.1", jobspec.EnvReportToken: "token-1"},
	}
}

// injectedFields are the only fields Inject adds where the object had none.
var injectedFields = []string{"labels", "env", "volumeMounts", "volumes", "initContainers", "workingDir", "securityContext",
	"runAsUser", "runAsNonRoot", "fsGroup"}

// keeps reports every way final is not user plus what Inject may add: a
// value of the user's changed or gone, a field added that is not an
// injected one; a list the user wrote may only grow at its end.
func keeps(path string, user, final any) []string {
	switch u := user.(type) {
	case map[string]any:
		f, ok := final.(map[string]any)
		if !ok {
			return []string{path + " is no longer an object"}
		}
		var out []string
		for k, v := range u {
			out = append(out, keeps(path+"."+k, v, f[k])...)
		}
		for k := range f {
			if _, ok := u[k]; !ok && !slices.Contains(injectedFields, k) && !strings.HasSuffix(path, ".labels") {
				out = append(out, fmt.Sprintf("%s.%s was added", path, k))
			}
		}
		return out
	case []any:
		f, ok := final.([]any)
		if !ok || len(f) < len(u) {
			return []string{path + " lost items"}
		}
		var out []string
		for i := range u {
			out = append(out, keeps(fmt.Sprintf("%s[%d]", path, i), u[i], f[i])...)
		}
		return out
	default:
		if !reflect.DeepEqual(user, final) {
			return []string{fmt.Sprintf("%s changed from %v to %v", path, user, final)}
		}
		return nil
	}
}

// What the job asked is added to the object, in the container its profile
// names, and nothing else: every value the user wrote is still there as they
// wrote it, every list of theirs only grew at its end, no field the user
// did not write appears but the injected ones, and the other container gets
// nothing.
func TestInjectionAddsOnlyWhatTheJobAsked(t *testing.T) {
	r := registryOf(t, Adapters{}, jobProfile)
	user := objectOf(t, usersJob)
	final := user.DeepCopy()
	if err := r.Inject(final, injectedSpec()); err != nil {
		t.Fatal(err)
	}
	if diff := keeps("", user.Object, final.Object); len(diff) > 0 {
		t.Fatalf("the object changed beyond what the job asked:\n  %s", strings.Join(diff, "\n  "))
	}
	tmpl := MustPath("spec.template").Maps(final.Object)[0]
	labels := MustPath("metadata.labels").Maps(tmpl)[0]
	if labels[k8spod.LabelJobID] != "uid-1" || labels["run"] != "7" || labels["app"] != "train" {
		t.Errorf("pod labels = %v: the job's ID and labels, beside the user's", labels)
	}
	main := MustPath("spec.containers[0]").Maps(tmpl)[0]
	env := fmt.Sprint(MustPath("env[*].name").Values(main))
	for _, want := range []string{"MODE", "LEARNING_RATE", jobspec.EnvReportToken, "WANDB_API_KEY"} {
		if !strings.Contains(env, want) {
			t.Errorf("env %s lacks %s", env, want)
		}
	}
	// A Kubernetes Secret reaches the pod as a reference: no one but the
	// kubelet reads its value.
	var secretEnv []string
	for _, e := range MustPath("env[*]").Maps(main) {
		if e["name"] == "WANDB_API_KEY" {
			secretEnv = append(secretEnv, fmt.Sprint(e))
		}
	}
	if want := "[map[name:WANDB_API_KEY valueFrom:map[secretKeyRef:map[key:key name:wandb]]]]"; fmt.Sprint(secretEnv) != want {
		t.Errorf("WANDB_API_KEY = %v, want %s: a reference to Secret wandb's key", secretEnv, want)
	}
	if main["workingDir"] != k8spod.SourceMountPath {
		t.Errorf("workingDir = %v, want the code's %s", main["workingDir"], k8spod.SourceMountPath)
	}
	if inits := fmt.Sprint(MustPath("spec.initContainers[*].name").Values(tmpl)); !strings.Contains(inits, k8spod.InlineInitName) || !strings.Contains(inits, "zenthros-secret-file-0") {
		t.Errorf("init containers = %s: the code's and the secret file's", inits)
	}
	if sidecar := MustPath("spec.containers[1]").Maps(tmpl)[0]; len(sidecar) != 2 {
		t.Errorf("the sidecar got %v", sidecar)
	}
}

// Each of the object's pod templates gets it, in the container its profile
// names, and the profile's runtime user reads the secret files.
func TestInjectionReachesEveryTemplate(t *testing.T) {
	r := registryOf(t, Adapters{}, pytorchProfile)
	obj := objectOf(t, `{"apiVersion":"kubeflow.org/v1","kind":"PyTorchJob","metadata":{"name":"train"},"spec":{"pytorchReplicaSpecs":{
"Master":{"replicas":1,"template":{"spec":{"containers":[{"name":"pytorch","image":"i"}]}}},
"Worker":{"replicas":2,"template":{"spec":{"containers":[{"name":"logger","image":"l"},{"name":"pytorch","image":"i"}]}}}}}}`)
	if err := r.Inject(obj, injectedSpec()); err != nil {
		t.Fatal(err)
	}
	for _, replica := range []string{"Master", "Worker"} {
		tmpl := MustPath("spec.pytorchReplicaSpecs." + replica + ".template").Maps(obj.Object)[0]
		var pytorch map[string]any
		for _, c := range MustPath("spec.containers[*]").Maps(tmpl) {
			if c["name"] == "pytorch" {
				pytorch = c
			} else if _, touched := c["env"]; touched {
				t.Errorf("%s: container %v got env", replica, c["name"])
			}
		}
		if MustPath("env[*].name").Values(pytorch) == nil || MustPath("securityContext.runAsUser").Text(pytorch) != "1000" {
			t.Errorf("%s: pytorch = %v; want the env and the profile's runtime user", replica, pytorch)
		}
	}
}

// A name Zenthros keeps that the object already uses, one it adds that the
// object has, or a field set to another value than the job needs is refused,
// naming what is there; nothing is overwritten.
func TestInjectionRefusesAReservedName(t *testing.T) {
	r := registryOf(t, Adapters{}, jobProfile)
	for name, tc := range map[string]struct {
		edit string
		want string
	}{
		"reserved env":    {`"env":[{"name":"ZENTHROS_REPORT_TOKEN","value":"mine"}]`, "Zenthros keeps ZENTHROS_* variables"},
		"reserved volume": {`"volumeMounts":[{"name":"zenthros-uv","mountPath":"/uv"}]`, ""},
		"env both set":    {`"env":[{"name":"LEARNING_RATE","value":"0.5"}]`, "0.5"},
		"source mount":    {`"volumeMounts":[{"name":"mine","mountPath":"/work"}]`, "/work"},
		"another user":    {`"securityContext":{"runAsUser":0}`, "runAsUser is 0"},
		"workingDir":      {`"workingDir":"/app"`, ""},
	} {
		t.Run(name, func(t *testing.T) {
			obj := objectOf(t, `{"apiVersion":"batch/v1","kind":"Job","metadata":{},"spec":{"template":{"spec":{"volumes":[{"name":"zenthros-uv","emptyDir":{}}],
"containers":[{"name":"main","image":"i",`+tc.edit+`}]}}}}`)
			if name != "reserved volume" {
				unstructured.RemoveNestedField(obj.Object, "spec", "template", "spec", "volumes")
			}
			spec := injectedSpec()
			if name == "workingDir" {
				spec.WorkingDir = "/srv"
			}
			err := r.Inject(obj, spec)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "Job at spec.template") {
				t.Fatalf("err = %v, want it to say %q and where", err, tc.want)
			}
		})
	}
	// The code's working directory gives way to the container's own.
	obj := objectOf(t, `{"apiVersion":"batch/v1","kind":"Job","metadata":{},"spec":{"template":{"spec":{"containers":[{"name":"main","image":"i","workingDir":"/app"}]}}}}`)
	if err := r.Inject(obj, injectedSpec()); err != nil {
		t.Fatal(err)
	}
	if dir := MustPath("spec.template.spec.containers[0].workingDir").Text(obj.Object); dir != "/app" {
		t.Fatalf("workingDir = %q, want the container's own", dir)
	}
}

// A kind with no pod template takes nothing; a job that asks for its code,
// secrets, working directory or env there is refused.
func TestInjectionWithoutATemplate(t *testing.T) {
	r := registryOf(t, Adapters{}, `{group: trainer.kubeflow.org, kind: TrainJob, resource: trainjobs}`)
	obj := objectOf(t, `{"apiVersion":"trainer.kubeflow.org/v1alpha1","kind":"TrainJob","metadata":{},"spec":{"runtimeRef":{"name":"torch"}}}`)
	before := obj.DeepCopy()
	if err := r.Inject(obj, jobspec.JobSpec{ID: "uid-1", Env: map[string]string{jobspec.EnvReportToken: "t"}}); err != nil || !reflect.DeepEqual(obj, before) {
		t.Fatalf("a job that asks nothing: %v, object %v", err, obj.Object)
	}
	err := r.Inject(obj, injectedSpec())
	if err == nil || !strings.Contains(err.Error(), "no pod template in a TrainJob") {
		t.Fatalf("a job with code: err = %v", err)
	}
}
