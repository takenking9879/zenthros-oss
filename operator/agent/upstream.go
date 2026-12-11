// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"time"

	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
)

// upstreamAskTimeout bounds one ask for an upstream's result: a live read of
// the job and of the upstream's reports behind the gateway.
const upstreamAskTimeout = 45 * time.Second

// UpstreamResult asks the controller for the result at uri of upstream, a
// job that job jobID reads, which came back in upstream's report instead of
// the store (a small call's): the job's runner takes it as an argument. The
// caller checked the job's token.
func (a *Agent) UpstreamResult(ctx context.Context, jobID, upstream, uri string) (*agentpb.UpstreamResultAck, error) {
	return a.upstreams.ask(ctx, func(id string) *agentpb.RegisterRequest {
		return &agentpb.RegisterRequest{UpstreamResult: &agentpb.UpstreamResultRequest{
			JobId: jobID, Upstream: upstream, Uri: uri, RequestId: id}}
	})
}
