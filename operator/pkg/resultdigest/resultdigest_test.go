// SPDX-License-Identifier: Apache-2.0

package resultdigest

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"

	v1 "github.com/takenking9879/zenthros-oss/operator/api/v1"
)

func sum(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

func TestFromPayloadReadsOnlyAWellFormedResult(t *testing.T) {
	good := fmt.Sprintf(`{"zenthros.result":{"uri":"s3://b/run/result.pkl","sha256":%q}}`, sum("a"))
	if d, ok := FromPayload([]byte(good)); !ok || d.URI != "s3://b/run/result.pkl" || d.SHA256 != sum("a") {
		t.Fatalf("FromPayload(%s) = %+v, %v", good, d, ok)
	}
	for _, bad := range []string{
		`{"loss":0.1}`,
		`{"zenthros.result":"s3://b/x"}`,
		`{"zenthros.result":{"uri":"","sha256":"` + sum("a") + `"}}`,
		`{"zenthros.result":{"uri":"s3://b/x","sha256":"ABC"}}`,
		`{"zenthros.result":{"uri":"s3://b/x","sha256":"` + strings.ToUpper(sum("a")) + `"}}`,
		`{"zenthros.result":{"uri":"` + strings.Repeat("x", MaxURI+1) + `","sha256":"` + sum("a") + `"}}`,
		`not json`,
	} {
		if d, ok := FromPayload([]byte(bad)); ok {
			t.Fatalf("FromPayload(%.80s) = %+v, want refused", bad, d)
		}
	}
}

// Every attempt's digest is the job's word, but the status is bounded: a
// URI keeps its last PerURI digests and the list its last Max.
func TestAddKeepsEachDigestOnceWithinBounds(t *testing.T) {
	var list []v1.ResultDigest
	var changed bool
	a := v1.ResultDigest{URI: "u", SHA256: sum("1")}
	if list, changed = Add(list, a); !changed || len(list) != 1 {
		t.Fatalf("first add: %v %v", list, changed)
	}
	if list, changed = Add(list, a); changed || len(list) != 1 {
		t.Fatalf("repeat add changed the list: %v", list)
	}
	for i := 2; i <= PerURI+2; i++ {
		list, _ = Add(list, v1.ResultDigest{URI: "u", SHA256: sum(fmt.Sprint(i))})
	}
	if len(list) != PerURI || list[len(list)-1].SHA256 != sum(fmt.Sprint(PerURI+2)) {
		t.Fatalf("per-URI bound: %d entries, last %v", len(list), list[len(list)-1])
	}
	list = nil
	for i := 0; i < Max+5; i++ {
		list, _ = Add(list, v1.ResultDigest{URI: fmt.Sprintf("u%d", i), SHA256: sum("x")})
	}
	if len(list) != Max || list[0].URI != "u5" {
		t.Fatalf("bound: %d entries, first %s", len(list), list[0].URI)
	}
}

// Pin is what the SDK's runner computes over what it read: the latest
// digest of each URI, sorted by URI, one "uri sha256\n" line each.
func TestPinIsTheLatestDigestPerURISorted(t *testing.T) {
	list := []v1.ResultDigest{
		{URI: "s3://b/r/results/1.pkl", SHA256: sum("old")},
		{URI: "s3://b/r/results/0.pkl", SHA256: sum("zero")},
		{URI: "s3://b/r/results/1.pkl", SHA256: sum("new")},
	}
	want := sha256.Sum256([]byte("s3://b/r/results/0.pkl " + sum("zero") + "\n" + "s3://b/r/results/1.pkl " + sum("new") + "\n"))
	if got := Pin(list); got != hex.EncodeToString(want[:]) {
		t.Fatalf("Pin = %s, want %s", got, hex.EncodeToString(want[:]))
	}
	if Pin(nil) != "" {
		t.Fatal("Pin of nothing is not empty")
	}
	if n := URIs(list); n != 2 {
		t.Fatalf("URIs = %d, want 2", n)
	}
}

// The SDK's zenthros.Artifact reports in this form (sdk/python/tests/test_cache.py
// reads the same file): what it says besides the URI and digest does not
// change what the controller keeps.
func TestTheSDKsArtifactIsAResultDigest(t *testing.T) {
	sample, err := os.ReadFile("testdata/artifact.json")
	if err != nil {
		t.Fatal(err)
	}
	got, ok := FromPayload(sample)
	if !ok {
		t.Fatalf("an Artifact is not read as a result digest: %s", sample)
	}
	want := v1.ResultDigest{URI: "gs://b/churn-train-7c1d/result.pkl",
		SHA256: "9f2c6d0a5b3e4c7d8e1f0a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d"}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

// The jobs a job reads results of: those its status pins, and those its env
// pins (a task's, a spawned child's, made from a job that pinned them).
func TestAJobReadsTheResultsItsStatusOrItsEnvPins(t *testing.T) {
	job := &v1.ZenthrosJob{}
	job.Status.UpstreamResults = map[string]string{"prep": "p"}
	job.Spec.Workload.Template.Env = []v1.EnvVar{{Name: "A", Value: `{"no":"x"}`},
		{Name: EnvUpstreamResults, Value: `{"load":"l","prep":"p"}`}}
	if got := Upstreams(job); strings.Join(got, ",") != "load,prep" {
		t.Fatalf("Upstreams = %v, want load,prep", got)
	}
	if got := Upstreams(&v1.ZenthrosJob{}); len(got) != 0 {
		t.Fatalf("a job pinning nothing reads %v", got)
	}
}

// A result report carries the result's bytes only for its own URI, and only
// when the runner put them there.
func TestAReportCarriesTheBytesOfItsOwnResult(t *testing.T) {
	payload := []byte(`{"zenthros.result":{"uri":"s3://b/x/result.pkl","sha256":"` + strings.Repeat("0", 64) + `","bytes":"dmFsdWU="}}`)
	if data, ok := Carried(payload, "s3://b/x/result.pkl"); !ok || string(data) != "value" {
		t.Fatalf("Carried = %q %v, want value", data, ok)
	}
	for name, c := range map[string]struct {
		payload []byte
		uri     string
	}{
		"another uri":   {payload, "s3://b/y/result.pkl"},
		"no bytes":      {[]byte(`{"zenthros.result":{"uri":"s3://b/x/result.pkl","sha256":"` + strings.Repeat("0", 64) + `"}}`), "s3://b/x/result.pkl"},
		"not a result":  {[]byte(`{"progress":1}`), "s3://b/x/result.pkl"},
		"not even JSON": {[]byte(`nope`), "s3://b/x/result.pkl"},
	} {
		if data, ok := Carried(c.payload, c.uri); ok {
			t.Fatalf("%s: Carried = %q", name, data)
		}
	}
}

// A result report's producer names the run it saved (the runner's
// zenthros-result-g<gen>[-<item>]): a lost machine's job is judged on the
// results of its run in force only.
func TestGenerationOfReadsTheRunnersProducer(t *testing.T) {
	for producer, want := range map[string]int64{
		"zenthros-result-g1":          1,
		"zenthros-result-g12-3":       12,
		"zenthros-result-g0":          0,
		"zenthros-result":             0,
		"zenthros-result-g2-x":        0,
		"zenthros-result-g1-contract": 0,
		"worker-0":                    0,
	} {
		if got := GenerationOf(producer); got != want {
			t.Errorf("GenerationOf(%q) = %d, want %d", producer, got, want)
		}
	}
}

// done is the runner's word that the run saved all it had to.
func TestFromPayloadReadsDone(t *testing.T) {
	payload := fmt.Sprintf(`{"zenthros.result":{"uri":"s3://b/r.pkl","sha256":%q,"done":true}}`, sum("a"))
	if d, ok := FromPayload([]byte(payload)); !ok || !d.Done {
		t.Fatalf("FromPayload(%s) = %+v, %v; want done", payload, d, ok)
	}
}

// A runner's report of the threads its function left running, said on the
// job for zenthros jobs and the caller's next call.
func TestThreadsLeftAreReadAndSaid(t *testing.T) {
	threads, ok := ThreadsLeftOf([]byte(`{"zenthros.threads":{"threads":["send_metrics"]}}`))
	if !ok || ThreadsText(threads) != "1 thread left: send_metrics" {
		t.Fatalf("ThreadsLeftOf = %v %v; said %q", threads, ok, ThreadsText(threads))
	}
	if got := ThreadsText([]string{"a", "b", "c", "d", "e", "f", "g"}); got != "7 threads left: a, b, c, d, e and 2 more" {
		t.Fatalf("ThreadsText = %q", got)
	}
	for _, payload := range []string{`{"zenthros.threads":{"threads":[]}}`, `{"zenthros.result":{}}`, `{"zenthros.threads":"x"}`, `no`} {
		if threads, ok := ThreadsLeftOf([]byte(payload)); ok {
			t.Fatalf("ThreadsLeftOf(%s) = %v", payload, threads)
		}
	}
}
