// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/takenking9879/zenthros-oss/operator/pkg/capability"
	"github.com/takenking9879/zenthros-oss/operator/pkg/cloudmeta"
)

func noCommand(context.Context, string, ...string) (string, error) {
	return "", errors.New("not found")
}

// The metadata service places the host; ZENTHROS_TOPOLOGY_* overrides it
// field by field.
func TestHostFactsTopologyFromMetadataAndEnv(t *testing.T) {
	cloud := cloudmeta.Facts{NetworkID: "vpc-1", Zone: "us-east-2a", Region: "us-east-2", Provider: "aws"}
	host, complete := placed(capability.Host{}, true, cloud)
	if host.NetworkID != "vpc-1" || host.Zone != "us-east-2a" || host.Region != "us-east-2" || host.Provider != "aws" || !complete {
		t.Fatalf("from metadata: %+v complete=%v", host, complete)
	}
	if _, complete := placed(capability.Host{}, true, cloudmeta.Facts{}); complete {
		t.Fatal("a host no provider names is complete")
	}
	t.Setenv("ZENTHROS_TOPOLOGY_ZONE", "rack-7")
	t.Setenv("ZENTHROS_TOPOLOGY_PROVIDER", "onprem")
	host, _ = placed(capability.Host{}, true, cloud)
	if host.Zone != "rack-7" || host.Provider != "onprem" || host.Region != "us-east-2" {
		t.Fatalf("env overrides: %+v", host)
	}
}

// cloudAt answers each ask with the next of answers, once let through.
type cloudAt struct {
	answers chan cloudmeta.Facts
	asked   chan struct{}
}

func newCloud() *cloudAt {
	return &cloudAt{answers: make(chan cloudmeta.Facts, 4), asked: make(chan struct{}, 4)}
}

func (c *cloudAt) ask() cloudmeta.Facts {
	c.asked <- struct{}{}
	return <-c.answers
}

// The metadata service is asked while the host itself is read, each on its
// own deadline: a first nvidia-smi that hung while the driver loaded spent
// the one budget, and the metadata service got none. Such a read is
// incomplete, to be made again.
func TestASlowSourceDoesNotStarveTheOthers(t *testing.T) {
	defer func(d time.Duration) { sourceTimeout = d }(sourceTimeout)
	sourceTimeout = 50 * time.Millisecond
	hung := func(ctx context.Context, name string, _ ...string) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	cloud := newCloud()
	cloud.answers <- cloudmeta.Facts{Provider: "aws", Zone: "us-east-2a"}
	c := &factsCache{now: time.Now, firstWait: time.Second, cloud: cloud.ask,
		local: func() (capability.Host, bool) { return readHostFacts(hostSources{command: hung}) }}
	host := c.get()
	if host.Provider != "aws" || host.Zone != "us-east-2a" {
		t.Fatalf("the metadata service had no time left: %+v", host)
	}
	if c.complete {
		t.Fatal("a read whose nvidia-smi did not answer is complete")
	}
}

// Off every cloud no metadata service answers: the agent registered 1.5 s
// late, waiting for one (lab, 2026-12-06). The first read waits for it at
// most firstWait once the host is read; an answer after that is there for
// the next heartbeat, with no factsRetry to wait.
func TestTheFirstReadWaitsForTheCloudOnlySoLong(t *testing.T) {
	now := time.Unix(0, 0)
	cloud := newCloud()
	c := &factsCache{now: func() time.Time { return now }, firstWait: 20 * time.Millisecond, cloud: cloud.ask,
		local: func() (capability.Host, bool) { return capability.Host{CPU: 4}, true }}
	started := time.Now()
	if host := c.get(); host.Provider != "" || host.CPU != 4 {
		t.Fatalf("first read: %+v", host)
	}
	if took := time.Since(started); took > time.Second {
		t.Fatalf("the first read waited %s for a cloud that does not answer", took)
	}
	cloud.answers <- cloudmeta.Facts{Provider: "gcp", Zone: "us-central1-a"}
	deadline := time.Now().Add(5 * time.Second)
	for c.get().Provider != "gcp" {
		if time.Now().After(deadline) {
			t.Fatal("the late answer never landed")
		}
		time.Sleep(time.Millisecond)
	}
	if host := c.get(); host.Zone != "us-central1-a" || host.CPU != 4 {
		t.Fatalf("after the late answer: %+v", host)
	}
	if len(cloud.asked) != 1 {
		t.Fatalf("asked %d times", len(cloud.asked))
	}

	// On a cloud its answer comes at once: the first read has it.
	cloud = newCloud()
	cloud.answers <- cloudmeta.Facts{Provider: "aws"}
	c = &factsCache{now: time.Now, firstWait: time.Second, cloud: cloud.ask,
		local: func() (capability.Host, bool) { return capability.Host{}, true }}
	if host := c.get(); host.Provider != "aws" || !c.complete {
		t.Fatalf("a cloud that answers: %+v complete=%v", host, c.complete)
	}
}

// An incomplete read is made again, in the background, every factsRetry;
// a complete one is kept.
func TestIncompleteHostFactsAreReadAgain(t *testing.T) {
	now := time.Unix(0, 0)
	cloud := newCloud()
	cloud.answers <- cloudmeta.Facts{}
	c := &factsCache{now: func() time.Time { return now }, firstWait: time.Second, cloud: cloud.ask,
		local: func() (capability.Host, bool) { return capability.Host{}, true }}
	if c.get().Provider != "" {
		t.Fatal("first read")
	}
	<-cloud.asked
	if c.get(); len(cloud.asked) != 0 {
		t.Fatal("read again before factsRetry")
	}
	now = now.Add(factsRetry)
	cloud.answers <- cloudmeta.Facts{Provider: "aws"}
	c.get()
	<-cloud.asked
	deadline := time.Now().Add(5 * time.Second)
	for c.get().Provider != "aws" {
		if time.Now().After(deadline) {
			t.Fatal("the second read never landed")
		}
		time.Sleep(time.Millisecond)
	}
	now = now.Add(10 * factsRetry)
	c.get()
	time.Sleep(10 * time.Millisecond)
	if len(cloud.asked) != 0 {
		t.Fatal("a complete read was made again")
	}
}

// A public address the first read did not get is asked for again, on its
// own deadline whatever the caller's context: every endpoint read Private
// until a restart.
func TestAPublicAddressIsAskedForUntilKnown(t *testing.T) {
	now := time.Unix(0, 0)
	answers := []string{"", "203.0.113.7"}
	asked := 0
	c := &addressCache{now: func() time.Time { return now }, detect: func(ctx context.Context) string {
		if ctx.Err() != nil {
			return ""
		}
		asked++
		ip := answers[0]
		answers = answers[1:]
		return ip
	}}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if c.get(cancelled) != "" || c.get(cancelled) != "" || asked != 1 {
		t.Fatalf("asked %d times before addressRetry", asked)
	}
	now = now.Add(addressRetry)
	if got := c.get(cancelled); got != "203.0.113.7" {
		t.Fatalf("after addressRetry: %q", got)
	}
	now = now.Add(time.Hour)
	if c.get(cancelled); asked != 2 {
		t.Fatalf("a known address was asked for again (%d)", asked)
	}
}

// gpuHost lists two GPUs and answers python's ask of CUDA with cuda.
func gpuHost(cuda string, err error) func(context.Context, string, ...string) (string, error) {
	return func(_ context.Context, name string, _ ...string) (string, error) {
		switch name {
		case "nvidia-smi":
			return "NVIDIA A100-SXM4-80GB\nNVIDIA A100-SXM4-80GB\n", nil
		case "python3":
			return cuda, err
		}
		return "", exec.ErrNotFound
	}
}

// A GPU nvidia-smi lists but CUDA does not start on is not offered, and the
// agent says why; the read is incomplete, so a GPU that starts later (a
// fabric manager that came up) is offered then.
func TestAGPUWhoseCUDADoesNotStartIsNotOffered(t *testing.T) {
	t.Setenv("ZENTHROS_TOPOLOGY_PROVIDER", "onprem")
	var said []string
	say := func(msg string) { said = append(said, msg) }
	host, complete := readHostFacts(hostSources{command: gpuHost("cuInit 999 CUDA_ERROR_UNKNOWN\n", nil), say: say})
	if host.GPUCount != 0 || host.GPUModel != "" || host.GPUVendor != "" || complete {
		t.Fatalf("offered a GPU that does not start: %+v complete=%v", host, complete)
	}
	if len(said) != 1 || !strings.Contains(said[0], "the GPU does not start: cuInit returned 999 (CUDA_ERROR_UNKNOWN)") ||
		!strings.Contains(said[0], "NVIDIA A100-SXM4-80GB") {
		t.Fatalf("said %q", said)
	}

	said = nil
	host, complete = readHostFacts(hostSources{command: gpuHost("cuInit 0 CUDA_SUCCESS\n", nil), say: say})
	if host.GPUCount != 2 || !complete || len(said) != 0 {
		t.Fatalf("a GPU that starts: %+v complete=%v said %q", host, complete, said)
	}

	// Without a python to ask with, the GPU is what nvidia-smi lists.
	host, complete = readHostFacts(hostSources{command: gpuHost("", exec.ErrNotFound), say: say})
	if host.GPUCount != 2 || !complete || len(said) != 1 || !strings.Contains(said[0], "cannot ask whether the GPU starts") {
		t.Fatalf("no python: %+v complete=%v said %q", host, complete, said)
	}
}
