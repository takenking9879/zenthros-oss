// SPDX-License-Identifier: Apache-2.0

package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// Workload kind values. Each backend's agent declares which of these it runs
// (pkg/capability); nothing else in Zenthros decides it.
const (
	// WorkloadKindJob is a run-to-completion process: a systemd unit or a
	// containerd container on a machine, a batch/v1 Job on Kubernetes.
	WorkloadKindJob = "Job"
	// WorkloadKindManifest is any namespaced Kubernetes object the user writes
	// (a batch Job, a RayJob, a SparkApplication, a PyTorchJob...). The
	// operator that owns it runs it; Zenthros applies it with the job's code,
	// secrets and env added to its pod templates, reads its status by its
	// framework's profile or a declared contract, and relays the operator's
	// errors word for word.
	WorkloadKindManifest = "Manifest"
)

// Workload describes what runs, independent of where it runs.
// +kubebuilder:validation:XValidation:rule="self.kind == 'Manifest' ? has(self.template.manifest) : !has(self.template.manifest)",message="manifest must be set exactly when workload.kind is Manifest"
// +kubebuilder:validation:XValidation:rule="self.kind != 'Manifest' || (!has(self.template.entrypoint) && !has(self.template.command) && !has(self.template.args) && !has(self.template.image))",message="a Manifest carries its own object: its image and command live in it, not in entrypoint, command, args or image"
// +kubebuilder:validation:XValidation:rule="self.kind == 'Manifest' || (has(self.template.entrypoint) != has(self.template.command))",message="a Job requires exactly one of entrypoint or command"
// +kubebuilder:validation:XValidation:rule="!has(self.template.args) || has(self.template.command)",message="args requires command"
// +kubebuilder:validation:XValidation:rule="self.kind != 'Manifest' || !has(self.template.restartPolicy) || !has(self.template.restartPolicy.backoffLimit)",message="restartPolicy.backoffLimit does not apply to a Manifest: the object sets its own"
// +kubebuilder:validation:XValidation:rule="!has(self.template.distribution) || self.kind == 'Job'",message="distribution splits a Job; a Manifest distributes through its own operator"
// +kubebuilder:validation:XValidation:rule="!has(self.template.service) || self.kind == 'Job'",message="service makes a Job a Service; a Manifest declares lifecycle: Service and endpointFrom instead"
// +kubebuilder:validation:XValidation:rule="!has(self.template.service) || !has(self.template.distribution) || self.template.distribution.count <= 1",message="a Service is one replica; distribution does not apply"
type Workload struct {
	// Kind selects the native resource the adapter creates.
	// +kubebuilder:validation:Enum=Job;Manifest
	Kind string `json:"kind"`

	// Template is the logical workload specification.
	Template WorkloadTemplate `json:"template"`
}

// WorkloadTemplate is the backend-agnostic logical spec of the workload.
type WorkloadTemplate struct {
	// Entrypoint is the shell string submitted to the engine, e.g. "python train.py".
	// Mutually exclusive with the structured Command; prefer Command, which runs
	// without shell interpretation (Phase O).
	// +optional
	Entrypoint string `json:"entrypoint,omitempty"`

	// Command is the structured executable, e.g. ["python", "train.py"]. Mutually
	// exclusive with Entrypoint. Tokens pass to the backend uninterpreted by any
	// shell: a VM runs them directly as the systemd ExecStart.
	// +kubebuilder:validation:MinItems=1
	Command []string `json:"command,omitempty"`

	// Args are appended to Command verbatim (no shell interpretation). Only valid
	// with Command.
	Args []string `json:"args,omitempty"`

	// WorkingDir is the working directory the workload runs in. Overrides the
	// working directory derived from Source (the mount path on k8s, the prepared
	// source dir on a VM). Use an absolute path valid on the target backend.
	// +kubebuilder:validation:MaxLength=4096
	// +kubebuilder:validation:Pattern=`^/[^\x00-\x1f\x7f]*$`
	WorkingDir string `json:"workingDir,omitempty"`

	// Image is the runtime-only container image (no user code baked in): an
	// OCI reference, [registry[:port]/]path[:tag][@digest]. Agents hand it to
	// root-run tooling, so nothing outside that grammar is admitted. A Job
	// that runs as a process on the machine (runtime systemd) needs none;
	// every containerized runtime does, which admission checks once the
	// runtime is resolved.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._/:@-]*$`
	Image string `json:"image,omitempty"`

	// Workers describes the worker group sizing.
	// +optional
	Workers WorkerGroup `json:"workers,omitempty"`

	// Distribution splits the Job into Independent tasks across machines.
	// Workers still sizes each task.
	// +optional
	Distribution *Distribution `json:"distribution,omitempty"`

	// Env holds plain name/value pairs injected into the workload process.
	Env []EnvVar `json:"env,omitempty"`

	// RestartPolicy configures backend-native resilience (delegated, not reimplemented).
	RestartPolicy RestartPolicy `json:"restartPolicy,omitempty"`

	// Artifacts references object-storage URIs for inputs and outputs.
	Artifacts Artifacts `json:"artifacts,omitempty"`

	// StorageClass referenced by the workload; admin pre-provisions it.
	StorageClass string `json:"storageClass,omitempty"`

	// SecretSources carries destination-local references only. Secret values must
	// never be placed in this API or resolved by the controller.
	SecretSources []SecretSourceRef `json:"secretSources,omitempty"`

	// Source declares where the user code comes from (exactly one mode set).
	Source Source `json:"source,omitempty"`

	// Manifest is the Kubernetes object a Manifest workload applies and how
	// to read its status. Valid only when workload.kind is Manifest.
	// +optional
	Manifest *ManifestSpec `json:"manifest,omitempty"`

	// Service makes a Job a Service: a process that listens on these ports
	// and runs until it is cancelled. It never Succeeds; its agent publishes
	// each port's URL in status.endpoints once the port accepts connections.
	// Valid only when workload.kind is Job.
	// +optional
	Service *ServiceSpec `json:"service,omitempty"`

	// Logs saves the job's whole log to a bucket of the user's as the job
	// writes it. Without it a log is read from its machine while the
	// machine lasts, and only its last 50 MiB are kept there.
	// +optional
	Logs *LogsSpec `json:"logs,omitempty"`
}

// DefaultLogsMaxBytes is the most of a log saved when logs.maxBytes is unset.
const DefaultLogsMaxBytes int64 = 1 << 30

// LogsSpec is where a job's whole log is saved, as its agent writes it:
// zstd objects of ~1 MiB or 30 s under
// <destination>/<job>/<uid>/g<generation>-a<attempt>/<handle>/, and END.json
// last, which says whether the log is complete. The agent writes them with
// credentials it alone sees: the job's environment never holds them. Saving
// never fails the job; what kept it from saving is the job's LOGS_NOT_SAVED
// reason.
type LogsSpec struct {
	// Destination is s3://bucket/prefix or gs://bucket/prefix.
	// +kubebuilder:validation:MaxLength=1024
	// +kubebuilder:validation:Pattern=`^(s3|gs)://[a-z0-9][a-z0-9._-]{1,221}(/[^\x00-\x1f\x7f?#]*)?$`
	Destination string `json:"destination"`

	// Endpoint is an S3-compatible server, https://host[:port]. Empty is
	// Amazon S3 in Region for s3://, Cloud Storage for gs://.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^https://[^/?#@\s]+/?$`
	Endpoint string `json:"endpoint,omitempty"`

	// Region is the region an s3:// destination is signed for; us-east-1
	// when empty.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[a-z0-9-]+$`
	Region string `json:"region,omitempty"`

	// CAData is PEM certificates the agent trusts for Endpoint besides its
	// system's: a server of the user's own, with a private CA.
	// +optional
	// +kubebuilder:validation:MaxLength=16384
	CAData string `json:"caData,omitempty"`

	// Credentials are what the agent writes with, each a secret source
	// materialized as env: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (and
	// AWS_SESSION_TOKEN for temporary keys), or GOOGLE_STORE_KEY, a service
	// account's key, for gs://. They reach the agent, never the job. Empty:
	// the machine's own identity (its role, its service account).
	// +optional
	// +kubebuilder:validation:MaxItems=4
	// +kubebuilder:validation:XValidation:rule="self.all(c, c.materialization.mode == 'env' && has(c.materialization.envName) && c.materialization.envName in ['AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'AWS_SESSION_TOKEN', 'GOOGLE_STORE_KEY'])",message="each credential is env AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN or GOOGLE_STORE_KEY"
	Credentials []SecretSourceRef `json:"credentials,omitempty"`

	// MaxBytes is the most of the log saved; past it the rest is not, and
	// END.json says truncated. DefaultLogsMaxBytes (1 GiB) when unset.
	// +optional
	// +kubebuilder:validation:Minimum=1048576
	MaxBytes *int64 `json:"maxBytes,omitempty"`
}

// Max is the most of the log saved.
func (l *LogsSpec) Max() int64 {
	if l.MaxBytes == nil {
		return DefaultLogsMaxBytes
	}
	return *l.MaxBytes
}

// ServiceSpec is what a Service listens on.
type ServiceSpec struct {
	// Ports the process listens on, on every interface of its machine.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:XValidation:rule="self.all(p, self.exists_one(q, q.port == p.port))",message="each port appears once"
	Ports []ServicePort `json:"ports"`

	// StopAfterSeconds stops the Service once it has served this long,
	// from its first start (a re-run or a new machine does not move it):
	// a server nobody remembers does not run, and cost, forever. It ends
	// Cancelled, reason STOP_AFTER. spec.activeDeadlineSeconds, which
	// fails a job, does not apply to a Service.
	// +optional
	// +kubebuilder:validation:Minimum=1
	StopAfterSeconds *int64 `json:"stopAfterSeconds,omitempty"`
}

// ServicePort is one port a Service listens on. Not 9446 or 9447: the
// Zenthros agent holds them on the machine (ExposedPort).
// +kubebuilder:validation:XValidation:rule="self.port != 9446 && self.port != 9447",message="9446 and 9447 are the Zenthros agent's metrics and health ports on the machine; a Service cannot listen there"
type ServicePort struct {
	// Name names the port's endpoint in status.endpoints.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Port is the port number the process listens on.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`

	// Protocol is HTTP (the default) or TCP.
	// +optional
	// +kubebuilder:default=HTTP
	// +kubebuilder:validation:Enum=HTTP;TCP
	Protocol string `json:"protocol,omitempty"`
}

// Service port protocols.
const (
	ProtocolHTTP = "HTTP"
	ProtocolTCP  = "TCP"
)

// ManifestSpec is one namespaced Kubernetes object and the contract that says
// when it succeeded, failed or runs. Without a contract the object's
// status.conditions decide: Succeeded=True or Complete=True succeeds,
// Failed=True fails, Running=True (or status.active > 0) runs. That covers
// batch/v1 Jobs and the Kubeflow training jobs; other operators, such as
// Volcano, are read through phasePath.
// +kubebuilder:validation:XValidation:rule="!has(self.endpointFrom) || size(self.endpointFrom) == 0 || (has(self.lifecycle) && self.lifecycle == 'Service')",message="endpointFrom reads a Service's URLs; set lifecycle: Service"
type ManifestSpec struct {
	// Object is the object to apply, as written. Its namespace, if set, must
	// be the job's; its name is replaced by the job's.
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:EmbeddedResource
	Object runtime.RawExtension `json:"object"`

	// SuccessWhen lists conditions any of which means the object succeeded.
	// +optional
	SuccessWhen []ConditionMatch `json:"successWhen,omitempty"`

	// FailureWhen lists conditions any of which means the object failed.
	// +optional
	FailureWhen []ConditionMatch `json:"failureWhen,omitempty"`

	// RunningWhen lists conditions any of which means the object runs.
	// +optional
	RunningWhen []ConditionMatch `json:"runningWhen,omitempty"`

	// PhasePath reads a phase string instead of conditions.
	// +optional
	PhasePath *PhasePath `json:"phasePath,omitempty"`

	// LogSelector picks the pods whose logs are the job's logs. Without it,
	// the pods the object owns (through up to three owner levels) are read.
	// +optional
	LogSelector *metav1.LabelSelector `json:"logSelector,omitempty"`

	// Lifecycle is RunToCompletion (default) or Service, for an object that
	// runs until it is cancelled.
	// +optional
	// +kubebuilder:validation:Enum=RunToCompletion;Service
	Lifecycle string `json:"lifecycle,omitempty"`

	// EndpointFrom reads the URLs a Service object publishes in its own
	// status (an InferenceService's status.url) into status.endpoints, once
	// the object runs by its contract. Only with lifecycle Service.
	// +optional
	// +kubebuilder:validation:MaxItems=8
	// +listType=map
	// +listMapKey=name
	EndpointFrom []EndpointSource `json:"endpointFrom,omitempty"`
}

// EndpointSource is where a Manifest's object publishes one URL.
type EndpointSource struct {
	// Name names the endpoint in status.endpoints.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Path is the dotted path of a string field holding an absolute URL,
	// e.g. status.url.
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9_]+(\.[A-Za-z0-9_]+)*$`
	Path string `json:"path"`
}

// ConditionMatch matches one entry of the object's status.conditions.
type ConditionMatch struct {
	// Type is the condition type, e.g. Succeeded.
	// +kubebuilder:validation:MinLength=1
	Type string `json:"type"`

	// Status is the condition status that matches.
	// +optional
	// +kubebuilder:default="True"
	// +kubebuilder:validation:Enum="True";"False";"Unknown"
	Status string `json:"status,omitempty"`
}

// PhasePath reads the object's phase from a string field.
type PhasePath struct {
	// Path is the dotted path of the phase field, e.g. status.state.phase.
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9_]+(\.[A-Za-z0-9_]+)*$`
	Path string `json:"path"`

	// Succeeded lists phases that mean success.
	// +optional
	Succeeded []string `json:"succeeded,omitempty"`

	// Failed lists phases that mean failure.
	// +optional
	Failed []string `json:"failed,omitempty"`

	// Running lists phases that mean the object runs.
	// +optional
	Running []string `json:"running,omitempty"`
}

// ExistingObject is a standing object of the job's namespace the job runs
// on, as a RayJob runs on a RayCluster that stays: its API version, kind and
// name. Zenthros neither makes nor changes it; jobs that name the same object
// on the same backend queue on it, one at a time. The job's own object says
// it runs there (a RayJob's clusterSelector), and the agent checks the two
// agree.
type ExistingObject struct {
	// APIVersion is the object's group and version, e.g. ray.io/v1.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	APIVersion string `json:"apiVersion"`

	// Kind is the object's kind, e.g. RayCluster.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Kind string `json:"kind"`

	// Name is the object's name in the job's namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
}

// WorkerGroup sizes a group of worker nodes.
// +kubebuilder:validation:XValidation:rule="self.max >= self.min",message="max must be >= min"
type WorkerGroup struct {
	// Min replica count.
	// +kubebuilder:validation:Minimum=0
	Min int32 `json:"min"`

	// Max replica count.
	// +kubebuilder:validation:Minimum=0
	Max int32 `json:"max"`

	// ResourceClass is a coarse label the scheduler uses for placement.
	ResourceClass string `json:"resourceClass,omitempty"`

	// GPUsPerNode requested per worker.
	// +kubebuilder:validation:Minimum=0
	GPUsPerNode int32 `json:"gpusPerNode,omitempty"`

	// Interconnect preference, e.g. "nvlink" (intra-node, owned by the framework).
	Interconnect string `json:"interconnect,omitempty"`

	// CPU request per worker, e.g. "2".
	CPU string `json:"cpu,omitempty"`

	// Memory request per worker, e.g. "8Gi".
	Memory string `json:"memory,omitempty"`
}

// EnvVar is a plain environment variable.
type EnvVar struct {
	// Name is a POSIX environment variable name.
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^[A-Za-z_][A-Za-z0-9_]*$`
	Name  string `json:"name"`
	Value string `json:"value,omitempty"`
}

// RestartPolicy configures backend resilience. Zenthros sets it; the backend enforces it.
type RestartPolicy struct {
	// BackoffLimit is how many times the job's process is re-run after it
	// fails, on every target: a Kubernetes Job's own backoffLimit, and the
	// controller's on a machine (each re-run is a new unit,
	// zenthros-<id>-a<n>, with ZENTHROS_ATTEMPT set). A lost worker is not a
	// failure of the process and does not count. A Manifest restarts through
	// its own object, so it takes none.
	// +kubebuilder:validation:Minimum=0
	BackoffLimit int32 `json:"backoffLimit,omitempty"`
}

// Artifacts references object-storage locations for data and results.
type Artifacts struct {
	// Input URI, e.g. s3://bucket/dataset.
	Input string `json:"input,omitempty"`

	// Output URI, e.g. s3://bucket/models.
	Output string `json:"output,omitempty"`
}

// Source declares the origin of user code: one place, and beside inline code
// or a ref the code pythonPathRefs name.
// +kubebuilder:validation:XValidation:rule="(has(self.hostPath) ? 1 : 0) + (has(self.git) ? 1 : 0) + (has(self.s3) ? 1 : 0) + (has(self.inline) || has(self.ref) || has(self.pythonPathRefs) ? 1 : 0) <= 1 && !(has(self.inline) && has(self.ref))",message="source is one of hostPath, git, s3, inline or ref; pythonPathRefs goes beside inline or ref, or alone"
type Source struct {
	// HostPath mounts a node directory (dev/local, single-node only).
	HostPath string `json:"hostPath,omitempty"`

	// Git repository cloned into the workload (production). Use the SSH URL
	// (git@github.com:OWNER/REPO.git) when authenticating with a deploy key.
	Git string `json:"git,omitempty"`

	// S3 bundle (zip/tar) downloaded and mounted (production).
	S3 string `json:"s3,omitempty"`

	// Inline is a base64-encoded tarball of user code embedded in the submission.
	// It lives in the object, which etcd rewrites on every status write: the
	// controller admits 512 KiB by default and the API refuses more than 1 MiB.
	// Larger projects should use git or an artifact.
	// +kubebuilder:validation:MaxLength=1048576
	Inline string `json:"inline,omitempty"`

	// Ref names a ConfigMap in the job's namespace whose binaryData
	// "source.tar.gz" is a gzipped tarball of user code. It keeps the code out
	// of the ZenthrosJob, which etcd rewrites on every status write. The
	// Controller reads it at each Submit, so it must outlive the job's run;
	// zenthros-api creates it from a large inline source, content-addressed
	// and owned by the job.
	// +kubebuilder:validation:MaxLength=253
	Ref string `json:"ref,omitempty"`

	// PythonPathRefs name code bundles in the job's namespace, as ref does,
	// that are the same on many calls: the SDK's core, the same on every
	// one, and a call's project where it has no bucket. The machine keeps
	// each once, by its SHA-256 (the name's), read-only, and puts them first
	// on the job's PYTHONPATH, in order; the work directory holds the job's
	// own code alone. The controller does not read them: the machine's agent
	// asks the hub for each the first time.
	// +kubebuilder:validation:MaxItems=2
	// +kubebuilder:validation:items:Pattern=`^zenthros-src-[0-9a-f]{64}$`
	// +listType=atomic
	PythonPathRefs []string `json:"pythonPathRefs,omitempty"`

	// GitRef is the branch/tag/hash to check out (default: HEAD of the default branch).
	GitRef string `json:"gitRef,omitempty"`

	// GitSecretRef names an opaque Secret (keys: ssh, known_hosts) for SSH auth.
	// Empty means a public repo (no auth). Referenced by name only, never read here.
	GitSecretRef string `json:"gitSecretRef,omitempty"`
}

// OwnWorkDir reports a source a machine's job runs in a work directory of
// its own for: code unpacked or cloned there, or only the code
// pythonPathRefs name, beside a call that brings its own from the store and
// unpacks it there.
func (s Source) OwnWorkDir() bool {
	return s.Git != "" || s.Inline != "" || len(s.PythonPathRefs) > 0
}

// SourceRefKey is the ConfigMap binaryData key a source.ref bundle is read from.
const SourceRefKey = "source.tar.gz"

// SourceBundlePrefix starts a code bundle's name; the rest is the hex
// SHA-256 of its bytes (pkg/sourcebundle Name), which a machine checks the
// bytes it is given against.
const SourceBundlePrefix = "zenthros-src-"
