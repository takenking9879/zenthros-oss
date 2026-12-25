// SPDX-License-Identifier: Apache-2.0

package kuberay

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/takenking9879/zenthros-oss/operator/internal/testutil"
	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/fault"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework"
	"github.com/takenking9879/zenthros-oss/operator/pkg/framework/logsourcetest"
)

// dashboard is a Ray dashboard's Jobs API for one job: GET .../logs the
// whole log, the websocket .../logs/tail the log from its start, then what
// comes, closed when the job ends.
type dashboard struct {
	server  *httptest.Server
	mu      sync.Mutex
	text    string
	ended   bool
	changed chan struct{}
	gets    atomic.Int32
	status  int
}

const rayJobID = "rayjob-1-abcde"

func newDashboard(t *testing.T) *dashboard {
	d := &dashboard{changed: make(chan struct{}), status: http.StatusOK}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/jobs/{id}/logs", func(w http.ResponseWriter, r *http.Request) {
		d.gets.Add(1)
		d.mu.Lock()
		text, status := d.text, d.status
		d.mu.Unlock()
		if r.PathValue("id") != rayJobID {
			http.NotFound(w, r)
			return
		}
		if status != http.StatusOK {
			http.Error(w, "the job agent is not up", status)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"logs": text})
	})
	mux.HandleFunc("GET /api/jobs/{id}/logs/tail", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		sent := 0
		for {
			d.mu.Lock()
			text, ended, changed := d.text, d.ended, d.changed
			d.mu.Unlock()
			if sent < len(text) {
				if conn.Write(r.Context(), websocket.MessageText, []byte(text[sent:])) != nil {
					return
				}
				sent = len(text)
			}
			if ended {
				_ = conn.Close(websocket.StatusNormalClosure, "the job ended")
				return
			}
			select {
			case <-changed:
			case <-r.Context().Done():
				return
			}
		}
	})
	d.server = httptest.NewServer(mux)
	t.Cleanup(func() {
		d.End()
		d.server.Close()
	})
	return d
}

func (d *dashboard) update(f func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	f()
	close(d.changed)
	d.changed = make(chan struct{})
}

func (d *dashboard) Write(text string) { d.update(func() { d.text += text }) }
func (d *dashboard) End()              { d.update(func() { d.ended = true }) }
func (d *dashboard) Down()             { d.server.CloseClientConnections(); d.server.Close() }
func (d *dashboard) Line(text string) string {
	return text
}

func (d *dashboard) Input() framework.LogInput {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("ray.io/v1")
	obj.SetKind("RayJob")
	obj.SetNamespace("tenant-a")
	obj.SetName("rj")
	return framework.LogInput{
		Object: obj,
		// KubeRay writes the dashboard as host:port.
		Params: map[string]string{"dashboard": strings.TrimPrefix(d.server.URL, "http://"), "job": rayJobID},
		Logger: logr.Discard(),
	}
}

func testJobsAPI() jobsAPI {
	return jobsAPI{client: &http.Client{Timeout: 5 * time.Second}, retry: 50 * time.Millisecond, patience: time.Second}
}

func TestTheJobsAPIKeepsTheLogSourceContract(t *testing.T) {
	logsourcetest.Contract(t, testJobsAPI(), func(t *testing.T) logsourcetest.World { return newDashboard(t) })
}

// The Jobs API answers the whole log in one document, however long: a
// driver that wrote more than any cap still reads to its end.
func TestALongRayLogStillReads(t *testing.T) {
	d := newDashboard(t)
	line := strings.Repeat("x", 1023) + "\n"
	d.Write(strings.Repeat(line, 9*1024))
	chunks, err := testJobsAPI().Logs(context.Background(), d.Input(), backend.LogRequest{TailLines: 1})
	if err != nil {
		t.Fatalf("a 9 MiB log: %v", err)
	}
	var got strings.Builder
	for chunk := range chunks {
		got.Write(chunk.Data)
	}
	if got.String() != line {
		t.Fatalf("the last line of a 9 MiB log read %d bytes", got.Len())
	}
}

// A read that follows asks for the log there is once and then takes what
// comes from the tail: it does not download the whole log again and again.
func TestAFollowAsksForTheWholeLogOnce(t *testing.T) {
	d := newDashboard(t)
	d.Write("one\n")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	chunks, err := testJobsAPI().Logs(ctx, d.Input(), backend.LogRequest{Follow: true, TailLines: -1})
	if err != nil {
		t.Fatal(err)
	}
	<-chunks
	for i := range 5 {
		d.Write(strings.Repeat("y", i+1) + "\n")
		<-chunks
	}
	d.End()
	for range chunks {
	}
	if n := d.gets.Load(); n != 1 {
		t.Fatalf("a follow fetched the whole log %d times", n)
	}
}

// A dashboard's error answer is classified by its status, as every third
// party's is: a 503 is asked again, a 404 is not.
func TestADashboardsAnswerIsClassifiedByItsStatus(t *testing.T) {
	d := newDashboard(t)
	d.update(func() { d.status = http.StatusServiceUnavailable })
	_, err := testJobsAPI().Logs(context.Background(), d.Input(), backend.LogRequest{TailLines: -1})
	if fault.Of(err) != fault.Transient {
		t.Fatalf("a 503: %v is %v, want Transient", err, fault.Of(err))
	}
	in := d.Input()
	in.Params["job"] = "another"
	_, err = testJobsAPI().Logs(context.Background(), in, backend.LogRequest{TailLines: -1})
	if fault.Of(err) != fault.Absent {
		t.Fatalf("a 404: %v is %v, want Absent", err, fault.Of(err))
	}
}

// submitterWorld is a RayJob whose submitter Job has one pod.
type submitterWorld struct {
	*logsourcetest.Container
	reader client.Reader
}

const rayJobUID = types.UID("uid-rj")

func newSubmitterWorld(t *testing.T, objects ...client.Object) submitterWorld {
	scheme := testutil.Scheme(t, corev1.AddToScheme, batchv1.AddToScheme)
	controller := true
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "rj", Namespace: "tenant-a", UID: "uid-submitter",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "ray.io/v1", Kind: "RayJob", Name: "rj", UID: rayJobUID, Controller: &controller}}}}
	older := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "rj-old", Namespace: "tenant-a", CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
		Labels: map[string]string{batchv1.ControllerUidLabel: "uid-submitter"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "old"}}}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "rj-abc", Namespace: "tenant-a", CreationTimestamp: metav1.Now(),
		Labels: map[string]string{batchv1.ControllerUidLabel: "uid-submitter"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-job-submitter"}}}}
	if objects == nil {
		objects = []client.Object{job, older, pod}
	}
	return submitterWorld{Container: logsourcetest.NewContainer(), reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()}
}

func (w submitterWorld) Input() framework.LogInput {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("ray.io/v1")
	obj.SetKind("RayJob")
	obj.SetNamespace("tenant-a")
	obj.SetName("rj")
	obj.SetUID(rayJobUID)
	return framework.LogInput{Object: obj, Reader: w.reader, Logger: logr.Discard(),
		PodLogs: func(ctx context.Context, pod *corev1.Pod, container string, req backend.LogRequest) (<-chan backend.LogChunk, error) {
			// The newest pod's own container: the one that runs.
			if pod.Name != "rj-abc" || container != "ray-job-submitter" {
				return nil, errors.New("read the wrong submitter " + pod.Name + "/" + container)
			}
			return w.PodLogs(ctx, pod, container, req)
		}}
}

func (submitterWorld) Line(text string) string { return text }

func TestTheSubmitterKeepsTheLogSourceContract(t *testing.T) {
	logsourcetest.Contract(t, submitter{}, func(t *testing.T) logsourcetest.World { return newSubmitterWorld(t) })
}

// A Job of the RayJob's name that another RayJob controls, or none, is not
// this RayJob's submitter: the next source is asked.
func TestASubmitterOfAnotherRayJobIsNotHere(t *testing.T) {
	controller := true
	foreign := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "rj", Namespace: "tenant-a", UID: "uid-other",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "ray.io/v1", Kind: "RayJob", Name: "rj", UID: "uid-earlier", Controller: &controller}}}}
	for name, w := range map[string]submitterWorld{
		"another's": newSubmitterWorld(t, foreign),
		"none":      newSubmitterWorld(t, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "tenant-a"}}),
	} {
		if _, err := (submitter{}).Logs(context.Background(), w.Input(), backend.LogRequest{TailLines: -1}); !errors.Is(err, framework.ErrNotHere) {
			t.Errorf("%s: err = %v, want ErrNotHere", name, err)
		}
	}
}
