// SPDX-License-Identifier: Apache-2.0

package v1

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// TestWallEndIsTheSharedTable holds WallEnd, how a job past its time limit
// ends wherever the limit is kept, to wire.json's wall_end, from which the
// SDK's fake agent answers.
func TestWallEndIsTheSharedTable(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "pkg", "jobcli", "testdata", "wire.json"))
	if err != nil {
		t.Fatal(err)
	}
	type end struct {
		ActiveDeadlineSeconds int64  `json:"activeDeadlineSeconds"`
		StopAfterSeconds      int64  `json:"stopAfterSeconds"`
		Phase                 Phase  `json:"phase"`
		Reason                string `json:"reason"`
		Detail                string `json:"detail"`
	}
	var wire struct {
		WallEnd struct{ Job, Service end } `json:"wall_end"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	job := &ZenthrosJob{}
	job.Spec.ActiveDeadlineSeconds = &wire.WallEnd.Job.ActiveDeadlineSeconds
	service := &ZenthrosJob{}
	service.Spec.Workload.Template.Service = &ServiceSpec{StopAfterSeconds: &wire.WallEnd.Service.StopAfterSeconds}
	for name, c := range map[string]struct {
		job  *ZenthrosJob
		want end
	}{"job": {job, wire.WallEnd.Job}, "service": {service, wire.WallEnd.Service}} {
		phase, reason, detail := c.job.WallEnd()
		if phase != c.want.Phase || reason != c.want.Reason || detail != c.want.Detail {
			t.Errorf("%s: WallEnd %s %q %q, wire.json %s %q %q", name, phase, reason, detail, c.want.Phase, c.want.Reason, c.want.Detail)
		}
	}
}
