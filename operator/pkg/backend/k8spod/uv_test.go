// SPDX-License-Identifier: Apache-2.0

package k8spod

import (
	"bufio"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

// callPod is a Job's pod as its kind makes it: the job's env in its
// container.
func callPod(env map[string]string) corev1.PodTemplateSpec {
	spec := jobspec.JobSpec{ID: "uid-1", Name: "call", Namespace: "ws", Kind: v1.WorkloadKindJob, Image: "python:3.13-slim-bookworm", Env: env}
	container := corev1.Container{Name: "workload", Image: spec.Image}
	for _, name := range slices.Sorted(maps.Keys(env)) {
		container.Env = append(container.Env, corev1.EnvVar{Name: name, Value: env[name]})
	}
	return WorkloadPodTemplate(spec, corev1.PodSpec{Containers: []corev1.Container{container}}, DefaultRuntime)
}

func envOf(c corev1.Container) map[string]string {
	out := map[string]string{}
	for _, e := range c.Env {
		out[e.Name] = e.Value
	}
	return out
}

// A function call's pod built its runner's venv with pip, 4.4 s of each 6 s
// call on a cluster (lab, 2026-12-06): its pod gets uv from uv's image, at
// the path the runner looks, with no cache in a pod that lives one call.
func TestAFunctionCallsPodGetsUV(t *testing.T) {
	pod := callPod(map[string]string{jobspec.EnvRunnerPackages: "cloudpickle==3.1.2 boto3"}).Spec
	var init *corev1.Container
	for i := range pod.InitContainers {
		if pod.InitContainers[i].Name == UVInitName {
			init = &pod.InitContainers[i]
		}
	}
	if init == nil {
		t.Fatalf("no %s init container: %+v", UVInitName, pod.InitContainers)
	}
	if init.Image != UVImage || strings.Join(init.Command, " ") != "cp "+UVPath+" "+uvVolumePath+"/uv" {
		t.Fatalf("the init container does not copy uv out of its image: %+v", init)
	}
	var volume *corev1.Volume
	for i := range pod.Volumes {
		if pod.Volumes[i].Name == UVVolumeName {
			volume = &pod.Volumes[i]
		}
	}
	// baseline refuses a hostPath: a Workspace's namespace enforces it.
	if volume == nil || volume.EmptyDir == nil || volume.HostPath != nil {
		t.Fatalf("uv's folder is not the pod's own: %+v", pod.Volumes)
	}
	if init.SecurityContext != nil {
		t.Fatalf("the init container asks for more than baseline gives: %+v", init.SecurityContext)
	}
	workload := pod.Containers[0]
	found := false
	for _, m := range workload.VolumeMounts {
		if m.Name == UVVolumeName {
			found = m.MountPath == UVPath && m.SubPath == "uv" && m.ReadOnly
		}
	}
	if !found {
		t.Fatalf("the job's container does not see uv at %s: %+v", UVPath, workload.VolumeMounts)
	}
	if envOf(workload)[envUVNoCache] != "1" {
		t.Fatalf("uv keeps a cache in a pod that lives one call: %v", workload.Env)
	}
}

// Init containers run one after another, and each cost a call ~1 s on a
// kubelet that looks once a second (lab, 2026-12-06: a call 5.0 s with two):
// a call's code and its uv come out in one.
func TestACallsCodeAndUVComeOutInOneInitContainer(t *testing.T) {
	spec := jobspec.JobSpec{ID: "uid-1", Name: "call", Namespace: "ws", Kind: v1.WorkloadKindJob, Image: "python:3.13-slim-bookworm",
		Env: map[string]string{jobspec.EnvRunnerPackages: "boto3"}, Source: v1.Source{Inline: "YnVuZGxl"}}
	pod := WorkloadPodTemplate(spec, corev1.PodSpec{Containers: []corev1.Container{{Name: "workload", Image: spec.Image}}}, DefaultRuntime).Spec
	if len(pod.InitContainers) != 1 {
		t.Fatalf("%d init containers, want 1: %+v", len(pod.InitContainers), pod.InitContainers)
	}
	init := pod.InitContainers[0]
	if init.Image != UVImage {
		t.Fatalf("the init container's image is %s, not uv's (it copies uv out of it)", init.Image)
	}
	script := strings.Join(init.Command, " ")
	for _, step := range []string{"tar xzf " + InlineSecretMountPath + "/bundle.tar.gz -C " + SourceMountPath, "cp " + UVPath + " " + uvVolumePath + "/uv"} {
		if !strings.Contains(script, step) {
			t.Fatalf("the init container does not %q: %s", step, script)
		}
	}
	mounted := map[string]string{}
	for _, m := range init.VolumeMounts {
		mounted[m.Name] = m.MountPath
	}
	want := map[string]string{InlineSecretVolumeName: InlineSecretMountPath, SourceVolumeName: SourceMountPath, UVVolumeName: uvVolumePath}
	if !maps.Equal(mounted, want) {
		t.Fatalf("the init container mounts %v, want %v", mounted, want)
	}
	if mounts := pod.Containers[0].VolumeMounts; !slices.ContainsFunc(mounts, func(m corev1.VolumeMount) bool {
		return m.Name == UVVolumeName && m.MountPath == UVPath && m.SubPath == "uv" && m.ReadOnly
	}) {
		t.Fatalf("the job's container does not see uv at %s: %+v", UVPath, mounts)
	}
}

func TestAJobsOwnUVCacheChoiceWins(t *testing.T) {
	pod := callPod(map[string]string{jobspec.EnvRunnerPackages: "boto3", envUVNoCache: "0"}).Spec
	values := 0
	for _, e := range pod.Containers[0].Env {
		if e.Name == envUVNoCache {
			values++
			if e.Value != "0" {
				t.Fatalf("the job's %s=0 became %q", envUVNoCache, e.Value)
			}
		}
	}
	if values != 1 {
		t.Fatalf("%s set %d times", envUVNoCache, values)
	}
}

// A command's pod (and a machine's) names no runner packages: it is left as
// it was.
func TestACommandsPodGetsNoUV(t *testing.T) {
	for _, env := range []map[string]string{nil, {jobspec.EnvRunnerPackages: ""}} {
		pod := callPod(env).Spec
		for _, c := range pod.InitContainers {
			if c.Name == UVInitName {
				t.Fatalf("env %v: a uv init container", env)
			}
		}
		if len(pod.Volumes) != 0 || len(pod.Containers[0].VolumeMounts) != 0 || len(pod.Containers[0].Env) != len(env) {
			t.Fatalf("env %v: the pod changed: %+v", env, pod)
		}
	}
}

// The image is the installer's uv, by the digest install/upstream.lock
// pins: refresh-pins.sh moves both with uv's version.
func TestUVImageIsTheLocksRow(t *testing.T) {
	_, here, _, _ := runtime.Caller(0)
	f, err := os.Open(filepath.Join(filepath.Dir(here), "..", "..", "..", "..", "install", "upstream.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows := map[string][]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) == 4 && !strings.HasPrefix(fields[0], "#") {
			key, version, _ := strings.Cut(fields[0], "@")
			rows[key] = []string{version, fields[2], fields[3]}
		}
	}
	uv, image := rows["uv"], rows["uv-image"]
	if uv == nil || image == nil {
		t.Fatalf("install/upstream.lock has no uv or uv-image row: %v", rows)
	}
	if image[0] != uv[0] {
		t.Fatalf("uv's image is %s, the installer's uv %s", image[0], uv[0])
	}
	want := "ghcr.io/astral-sh/uv:" + image[0] + "-alpine@sha256:" + image[1]
	if image[2] != "https://ghcr.io/v2/astral-sh/uv/manifests/"+image[0]+"-alpine" {
		t.Fatalf("the uv-image row names %s", image[2])
	}
	if UVImage != want {
		t.Fatalf("UVImage = %s, the lock pins %s", UVImage, want)
	}
}
