// SPDX-License-Identifier: Apache-2.0

package k8spod

import (
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

const (
	// UVImage is uv's own image at the version the installer pins, by the
	// digest of its index of architectures: install/upstream.lock's
	// uv-image row (TestUVImageIsTheLocksRow). A node pulls it once.
	UVImage = "ghcr.io/astral-sh/uv:0.13.7-alpine@sha256:a788290ce829958f18bcea1dfd9fb5dcf4bfb22f6380b52c9322f9d91e86b117"
	// UVInitName is the init container that copies uv out of UVImage.
	UVInitName = "uv"
	// UVVolumeName is the pod's folder uv is copied to.
	UVVolumeName = "zenthros-uv"
	uvVolumePath = "/zenthros-uv"
	// UVPath is where uv is in UVImage and where the job's container finds
	// it: first on an image's PATH, where the SDK's runner looks, as in a
	// machine's container job (agent.ContainerUV).
	UVPath = "/usr/local/bin/uv"
	// envUVNoCache keeps uv's cache out of a pod: it lives one call.
	envUVNoCache = "UV_NO_CACHE"
)

// ApplyUV gives a function call's pod uv: the SDK's runner installs what the
// image lacks with it, into a venv with no pip. Each call's pod installs
// again (it has no environments of its own): pip took 4.4 s of a 6 s call,
// uv 1.6 s (lab, 2026-12-06). A job that names no runner packages (a
// command) is left as it is. Called after ApplySourceAs: an inline source's
// init container copies uv too, since init containers run one after another
// and each cost a call ~1 s (lab, 2026-12-06: 5.0 s with two).
func ApplyUV(pod *corev1.PodSpec, spec jobspec.JobSpec) {
	if len(pod.Containers) == 0 || strings.TrimSpace(spec.Env[jobspec.EnvRunnerPackages]) == "" {
		return
	}
	pod.Volumes = append(pod.Volumes, corev1.Volume{
		Name: UVVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	copyUV := "cp " + UVPath + " " + uvVolumePath + "/uv"
	mount := corev1.VolumeMount{Name: UVVolumeName, MountPath: uvVolumePath}
	if i := slices.IndexFunc(pod.InitContainers, func(c corev1.Container) bool { return c.Name == InlineInitName }); i >= 0 {
		// uv's image has busybox's tar.
		init := &pod.InitContainers[i]
		init.Image = UVImage
		init.Command = []string{"/bin/sh", "-c", inlineExtract + " && " + copyUV}
		init.VolumeMounts = append(init.VolumeMounts, mount)
	} else {
		pod.InitContainers = append(pod.InitContainers, corev1.Container{
			Name: UVInitName, Image: UVImage,
			Command: strings.Fields(copyUV),
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse(inlineInitCPU), corev1.ResourceMemory: resource.MustParse(inlineInitMemory),
			}},
			VolumeMounts: []corev1.VolumeMount{mount},
		})
	}
	container := &pod.Containers[0]
	container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
		Name: UVVolumeName, MountPath: UVPath, SubPath: "uv", ReadOnly: true,
	})
	if _, own := spec.Env[envUVNoCache]; !own {
		container.Env = append(container.Env, corev1.EnvVar{Name: envUVNoCache, Value: "1"})
	}
}
