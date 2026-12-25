// SPDX-License-Identifier: Apache-2.0

package k8s

import (
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend/k8spod"
	"github.com/takenking9879/zenthros-oss/operator/pkg/containerfacts"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobspec/fingerprint"
)

const (
	WorkloadContainerName = "workload"
	defaultJobCPU         = "100m"
	defaultJobMemory      = "128Mi"
)

// BuildJob translates a JobSpec into a Kubernetes batch/v1 Job.
func BuildJob(spec jobspec.JobSpec) *batchv1.Job {
	backoff := spec.BackoffLimit
	command, args := containerCommand(spec)
	job := &batchv1.Job{
		ObjectMeta: workloadMeta(spec),
		Spec: batchv1.JobSpec{
			BackoffLimit: &backoff,
			Template:     k8spod.WorkloadPodTemplate(spec, workloadPodSpec(spec, command, args, corev1.RestartPolicyNever), k8spod.DefaultRuntime),
		},
	}
	distribute(job, spec)
	// No kube TTL: TTL=0 raced Zenthros log harvest and deleted pods before
	// zctl could read them. The controller's GC cancels the native Job after
	// retainLogsForSeconds, and never under gcPolicy.cleanupPolicy Retain.
	return job
}

// completionIndex is the annotation an Indexed Job's pod carries its index in.
const completionIndex = "metadata.annotations['batch.kubernetes.io/job-completion-index']"

// distribute makes the Job Indexed for a distribution: one pod per task,
// TASK_INDEX from the pod's completion index. Tasks retry per index
// (backoffLimitPerIndex) and fail the Job at the first index that runs out
// under FailFast.
func distribute(job *batchv1.Job, spec jobspec.JobSpec) {
	d := spec.Distribution
	if d == nil || d.Count <= 1 {
		return
	}
	count := d.Count
	mode := batchv1.IndexedCompletion
	job.Spec.CompletionMode = &mode
	job.Spec.Completions = &count
	job.Spec.Parallelism = &count
	index := corev1.EnvVar{ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: completionIndex}}}
	c := &job.Spec.Template.Spec.Containers[0]
	own := map[string]bool{}
	add := func(name, value string, fromIndex bool) {
		own[name] = true
		v := corev1.EnvVar{Name: name, Value: value}
		if fromIndex {
			v.ValueFrom, v.Value = index.ValueFrom, ""
		}
		c.Env = append(c.Env, v)
	}
	env := c.Env
	c.Env = nil
	add(v1.EnvTaskIndex, "", true)
	add(v1.EnvTaskCount, fmt.Sprint(count), false)
	per := spec.BackoffLimit
	job.Spec.BackoffLimitPerIndex = &per
	job.Spec.BackoffLimit = nil
	if d.EffectiveFailurePolicy() == v1.FailurePolicyFailFast {
		zero := int32(0)
		job.Spec.MaxFailedIndexes = &zero
	}
	for _, e := range env {
		if !own[e.Name] {
			c.Env = append(c.Env, e)
		}
	}
}

func workloadMeta(spec jobspec.JobSpec) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:        spec.Name,
		Namespace:   spec.Namespace,
		Labels:      k8spod.WorkloadLabels(spec),
		Annotations: fingerprint.Annotated(nil, spec),
	}
}

func workloadPodSpec(spec jobspec.JobSpec, command, args []string, restart corev1.RestartPolicy) corev1.PodSpec {
	cpu, memory, gpus := v1.SizesOf(spec.Workers, spec.Compute)
	resources := containerResources(valueOr(cpu, defaultJobCPU), valueOr(memory, defaultJobMemory), gpus)
	// The memory a job asked for is all it gets, so an overrun is its own
	// OOM and not a neighbour's. Its CPU stays a request: an idle core harms
	// nobody. A job that asked nothing gets no limit at a size it never chose.
	if memory != "" {
		resources.Limits[corev1.ResourceMemory] = resources.Requests[corev1.ResourceMemory]
	}
	podSpec := corev1.PodSpec{
		RestartPolicy: restart,
		Containers: []corev1.Container{{
			Name:      WorkloadContainerName,
			Image:     spec.Image,
			Command:   command,
			Args:      args,
			Env:       envVars(spec.Env),
			Resources: resources,
		}},
	}
	if cpu != "" {
		// Nothing else tells its code the CPUs it asked for: it counted the
		// node's, and a pool of a process each went past its memory.
		c := &podSpec.Containers[0]
		asked := c.Resources.Requests[corev1.ResourceCPU]
		for _, told := range envVars(containerfacts.TellCPUs(asked.Value())) {
			if _, own := spec.Env[told.Name]; !own {
				c.Env = append(c.Env, told)
			}
		}
	}
	if spec.Labels[v1.LabelMachineBackend] != "" {
		// A pod that is a machine is its size and no more, as a container
		// of create("local") is: its agent sees the quota, not the node.
		resources := &podSpec.Containers[0].Resources
		resources.Limits[corev1.ResourceCPU] = resources.Requests[corev1.ResourceCPU]
		resources.Limits[corev1.ResourceMemory] = resources.Requests[corev1.ResourceMemory]
	}
	return podSpec
}

// containerCommand returns argv. Structured Command is passed through; a shell
// entrypoint becomes /bin/sh -lc (not Ray's quoted entrypoint string).
func containerCommand(spec jobspec.JobSpec) (command, args []string) {
	if len(spec.Command) > 0 {
		return spec.Command, spec.Args
	}
	return []string{"/bin/sh", "-lc"}, []string{spec.Entrypoint}
}
