// SPDX-License-Identifier: Apache-2.0

package k8s

import (
	"sort"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
)

const gpuResourceName = "nvidia.com/gpu"

// InlineSecretJobLabel names the job on its inline Secrets, for cleanup.
const InlineSecretJobLabel = k8spod.InlineSecretJobLabel

// InlineSecretNameFor is the Secret holding spec's inline bundle, named by its
// content (see k8spod.InlineSecretNameFor).
func InlineSecretNameFor(spec jobspec.JobSpec) string {
	return k8spod.InlineSecretNameFor(spec)
}

func containerResources(cpu, memory string, gpus int32) corev1.ResourceRequirements {
	requests := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpu),
		corev1.ResourceMemory: resource.MustParse(memory),
	}
	limits := corev1.ResourceList{}
	if gpus > 0 {
		limits[gpuResourceName] = *resource.NewQuantity(int64(gpus), resource.DecimalSI)
	}
	return corev1.ResourceRequirements{Requests: requests, Limits: limits}
}

func envVars(env map[string]string) []corev1.EnvVar {
	if len(env) == 0 {
		return nil
	}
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

func valueOr(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}
