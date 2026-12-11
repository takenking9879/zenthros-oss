// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
)

func TestExclusiveIdleUnit(t *testing.T) {
	cases := []struct {
		name       string
		typ        string
		ownership  string
		sharedPool bool
		want       bool
	}{
		{name: "dedicated vm", typ: v1.BackendKindVM, ownership: "External", want: true},
		{name: "managed slot", typ: v1.BackendKindVM, ownership: OwnershipManaged, want: true},
		{name: "dedicated container", typ: v1.BackendKindContainer, ownership: "External", want: true},
		{name: "managed without type", typ: "", ownership: OwnershipManaged, want: true},
		{name: "shared k8s ray cluster", typ: v1.BackendKindK8s, ownership: "External", sharedPool: true, want: false},
		{name: "ephemeral per-job raycluster", typ: v1.BackendKindK8s, ownership: OwnershipManaged, sharedPool: true, want: false},
		{name: "shared rayClusterRef pool", typ: v1.BackendKindVM, ownership: "External", sharedPool: true, want: false},
		{name: "k8s rayClusterRef", typ: v1.BackendKindK8s, sharedPool: false, want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ExclusiveIdleUnit(tc.typ, tc.ownership, tc.sharedPool)
			if got != tc.want {
				t.Fatalf("ExclusiveIdleUnit(%q,%q,%v) = %v, want %v", tc.typ, tc.ownership, tc.sharedPool, got, tc.want)
			}
		})
	}
}

func TestIdleCollectorEmitsOnlyExclusiveUnits(t *testing.T) {
	collector := NewIdleCollector(func() []IdleSnapshot {
		return []IdleSnapshot{
			{ID: "vm-01", Type: v1.BackendKindVM, Ownership: "External", RunningJobs: 0},
			{ID: "slot-a", Type: v1.BackendKindVM, Ownership: OwnershipManaged, RunningJobs: 0},
			{ID: "cluster-b", Type: v1.BackendKindK8s, Ownership: "External", SharedPool: true, RunningJobs: 0},
			{ID: "ray-shared", Type: v1.BackendKindK8s, Ownership: OwnershipManaged, RunningJobs: 0, SharedPool: true},
			{ID: "busy-vm", Type: v1.BackendKindVM, Ownership: "External", RunningJobs: 1},
		}
	})
	fixed := time.Date(2026, 8, 17, 12, 0, 10, 0, time.UTC)
	collector.now = func() time.Time { return fixed }
	collector.idleSince["vm-01"] = fixed.Add(-10 * time.Second)
	collector.idleSince["slot-a"] = fixed.Add(-4 * time.Second)

	want := `
# HELP zenthros_controller_backend_idle_seconds Seconds an exclusive durable unit (dedicated VM, managed slot, or shared unit) has been idle. Shared pools and a job's own cluster are never emitted.
# TYPE zenthros_controller_backend_idle_seconds gauge
zenthros_controller_backend_idle_seconds{backend_id="slot-a"} 4
zenthros_controller_backend_idle_seconds{backend_id="vm-01"} 10
`
	if err := testutil.CollectAndCompare(collector, strings.NewReader(want)); err != nil {
		t.Errorf("idle collector: %v", err)
	}
}

// sharedJobs are what the controller feeds the metric on each scrape: the
// jobs that have not ended (jobindex.NonTerminal), never an ended one.
func sharedJobs(jobs ...v1.ZenthrosJob) func() []IdleSnapshot {
	return func() []IdleSnapshot {
		var live []v1.ZenthrosJob
		for _, job := range jobs {
			if !job.Status.Phase.Terminal() {
				live = append(live, job)
			}
		}
		return IdleSnapshotsOfSharedUnits(live, leaseBackend)
	}
}

// A shared unit a job holds is occupied; one only queued on, or held by no
// job, is idle; a job that brings its own cluster is no unit.
func TestIdleSnapshotsOfSharedUnits(t *testing.T) {
	held := rayRef("hold", "rc-a")
	held.Annotations = map[string]string{v1.AnnotationExclusiveHold: "object/x"}
	queued := rayRef("queued", "rc-b")
	ephemeral := v1.ZenthrosJob{
		ObjectMeta: metav1.ObjectMeta{Name: "ephemeral", Namespace: "tenant-default"},
		Spec:       v1.ZenthrosJobSpec{Target: v1.Target{Backends: []string{"cluster-b"}}, Workload: v1.Workload{Template: v1.WorkloadTemplate{Entrypoint: "echo"}}},
		Status:     v1.ZenthrosJobStatus{Phase: v1.PhaseRunning},
	}
	got := IdleSnapshotsOfSharedUnits([]v1.ZenthrosJob{held, queued, ephemeral}, leaseBackend)
	if len(got) != 2 {
		t.Fatalf("snapshots = %d, want 2 shared units: %+v", len(got), got)
	}
	byID := map[string]IdleSnapshot{}
	for _, snap := range got {
		byID[snap.ID] = snap
		if !ExclusiveIdleUnit(snap.Type, snap.Ownership, snap.SharedPool) {
			t.Errorf("%s must be an exclusive unit, got %+v", snap.ID, snap)
		}
	}
	if byID[unitID(held)].RunningJobs != 1 {
		t.Errorf("held cluster running = %d, want 1", byID[unitID(held)].RunningJobs)
	}
	if byID[unitID(queued)].RunningJobs != 0 {
		t.Errorf("queued-only cluster running = %d, want 0 (idle)", byID[unitID(queued)].RunningJobs)
	}
}

// A standing object a running Service job keeps (a Manifest's RayCluster)
// stays seen after the last job on it ends, and its idle time grows from
// that end. The scrape sees only the jobs that have not ended, as in
// production: the ended job is gone from them, and the unit with it, but for
// the Service job.
func TestIdleUnitStaysSeenAfterItsLastJobEnds(t *testing.T) {
	cluster := v1.ZenthrosJob{
		ObjectMeta: metav1.ObjectMeta{Name: "rc-a", Namespace: "tenant-default"},
		Spec: v1.ZenthrosJobSpec{Target: v1.Target{Backends: []string{"cluster-b"}},
			Workload: v1.Workload{Kind: v1.WorkloadKindManifest, Template: v1.WorkloadTemplate{Manifest: &v1.ManifestSpec{
				Object:    runtime.RawExtension{Raw: []byte(`{"apiVersion":"ray.io/v1","kind":"RayCluster","metadata":{}}`)},
				Lifecycle: "Service"}}}},
		Status: v1.ZenthrosJobStatus{Phase: v1.PhaseRunning, BackendJobName: "manifest:ray.io/v1/RayCluster/tenant-default/rc-a",
			Lease: &v1.JobLease{BackendID: "cluster-b", Generation: 1}},
	}
	work := rayRef("work", "rc-a")
	work.Status = v1.ZenthrosJobStatus{Phase: v1.PhaseRunning, BackendJobName: "work"}
	jobs := []v1.ZenthrosJob{cluster, work}
	collector := NewIdleCollector(func() []IdleSnapshot { return sharedJobs(jobs...)() })
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	collector.now = func() time.Time { return now }
	id := unitID(work)

	if n := testutil.CollectAndCount(collector); n != 0 {
		t.Fatalf("a busy unit emits %d idle series, want none", n)
	}
	jobs[1].Status.Phase = v1.PhaseSucceeded
	testutil.CollectAndCount(collector)
	now = now.Add(30 * time.Second)
	want := `
# HELP zenthros_controller_backend_idle_seconds Seconds an exclusive durable unit (dedicated VM, managed slot, or shared unit) has been idle. Shared pools and a job's own cluster are never emitted.
# TYPE zenthros_controller_backend_idle_seconds gauge
zenthros_controller_backend_idle_seconds{backend_id="` + id + `"} 30
`
	if err := testutil.CollectAndCompare(collector, strings.NewReader(want)); err != nil {
		t.Errorf("30 s after its last job ended: %v", err)
	}
}

// leaseBackend stands for seats.RunsOn, the hub's: the backend of a job
// that was sent there.
func leaseBackend(job *v1.ZenthrosJob) string {
	if job.Status.BackendJobName == "" || job.Status.Lease == nil {
		return ""
	}
	return job.Status.Lease.BackendID
}

// rayRef is a pending Manifest job on the existing RayCluster cluster, on
// cluster-b.
func rayRef(name, cluster string) v1.ZenthrosJob {
	return v1.ZenthrosJob{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "tenant-default"},
		Spec: v1.ZenthrosJobSpec{Workload: v1.Workload{Kind: v1.WorkloadKindManifest},
			Target: v1.Target{Backends: []string{"cluster-b"},
				Existing: &v1.ExistingObject{APIVersion: "ray.io/v1", Kind: "RayCluster", Name: cluster}}},
		Status: v1.ZenthrosJobStatus{Phase: v1.PhasePending},
	}
}

func unitID(job v1.ZenthrosJob) string {
	unit, _ := v1.SharedUnitOf(&job)
	return unit.ID()
}

func TestIdleCollectorEmitsASharedUnit(t *testing.T) {
	id := unitID(rayRef("job", "rc-a"))
	collector := NewIdleCollector(func() []IdleSnapshot {
		return []IdleSnapshot{
			{ID: id, Type: v1.BackendKindK8s, RunningJobs: 0},
			{ID: "cluster-b", Type: v1.BackendKindK8s, SharedPool: true, RunningJobs: 0},
		}
	})
	fixed := time.Date(2026, 8, 17, 12, 0, 10, 0, time.UTC)
	collector.now = func() time.Time { return fixed }
	collector.idleSince[id] = fixed.Add(-7 * time.Second)

	want := `
# HELP zenthros_controller_backend_idle_seconds Seconds an exclusive durable unit (dedicated VM, managed slot, or shared unit) has been idle. Shared pools and a job's own cluster are never emitted.
# TYPE zenthros_controller_backend_idle_seconds gauge
zenthros_controller_backend_idle_seconds{backend_id="` + id + `"} 7
`
	if err := testutil.CollectAndCompare(collector, strings.NewReader(want)); err != nil {
		t.Errorf("idle collector shared unit: %v", err)
	}
}

func TestObservePendingAndBackendBusy(t *testing.T) {
	before := testutil.ToFloat64(backendBusyTotal)
	ObservePending(3 * time.Second)
	RecordBackendBusy()
	if testutil.CollectAndCount(pendingSeconds) == 0 {
		t.Fatal("pending histogram emitted no samples")
	}
	if got := testutil.ToFloat64(backendBusyTotal) - before; got != 1 {
		t.Fatalf("backend_busy = %v, want +1", got)
	}
}

// Each wait of a one-job unit's queue is counted under its reason, so a slow
// turn shows why it was slow.
func TestRecordExclusiveWaitCountsByReason(t *testing.T) {
	before := testutil.ToFloat64(exclusiveWaitsTotal.WithLabelValues("conflict"))
	occupied := testutil.ToFloat64(exclusiveWaitsTotal.WithLabelValues("occupied"))
	RecordExclusiveWait("conflict")
	if got := testutil.ToFloat64(exclusiveWaitsTotal.WithLabelValues("conflict")) - before; got != 1 {
		t.Fatalf("conflict counted %v times, want 1", got)
	}
	if got := testutil.ToFloat64(exclusiveWaitsTotal.WithLabelValues("occupied")); got != occupied {
		t.Fatalf("a conflict also counted as occupied: %v -> %v", occupied, got)
	}
}
