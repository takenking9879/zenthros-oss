// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
	"github.com/takenking9879/zenthros-oss/operator/pkg/owner"
)

// InstalledJobs lists this backend's workloads that have not ended, of every
// kind it has a profile of (a Job's batch/v1 Job among them), so an agent
// that restarts tracks the work that outlived it and its first heartbeat
// does not report an idle cluster. Another agent's in the same cluster are
// not its own to track or to stop.
func (e *Executor) InstalledJobs(ctx context.Context, backendID string) ([]backend.InstalledJob, error) {
	return e.workloads(ctx, backendID, false)
}

// EndedJobs lists the workloads of this backend that ended, as InstalledJobs:
// each keeps its pods and Secrets until its Cancel.
func (e *Executor) EndedJobs(ctx context.Context, backendID string) ([]backend.InstalledJob, error) {
	return e.workloads(ctx, backendID, true)
}

// workloads lists this backend's objects of the kinds it has a profile of,
// at the version the cluster prefers, that have ended or not. A kind the
// cluster does not serve has none. A Manifest of any other kind the
// controller's Status reads. A kind it could not list or read (custom RBAC,
// an outage) is in the error, and the others' workloads are still returned.
func (e *Executor) workloads(ctx context.Context, backendID string, ended bool) ([]backend.InstalledJob, error) {
	var jobs []backend.InstalledJob
	var errs []error
	for _, gk := range e.frameworks.GroupKinds() {
		mapping, err := e.client.RESTMapper().RESTMapping(gk)
		if meta.IsNoMatchError(err) {
			continue
		} else if err != nil {
			errs = append(errs, fmt.Errorf("installed %s: %w", gk, err))
			continue
		}
		gvk := mapping.GroupVersionKind
		var installed unstructured.UnstructuredList
		installed.SetGroupVersionKind(gvk.GroupVersion().WithKind(gvk.Kind + "List"))
		if err := e.client.List(ctx, &installed, client.MatchingLabels{owner.LabelBackendID: backendID}, client.InNamespace(e.discovery.namespace)); err != nil {
			if !meta.IsNoMatchError(err) {
				errs = append(errs, fmt.Errorf("list installed %s: %w", gk, err))
			}
			continue
		}
		for _, item := range installed.Items {
			r := ref{gvk: gvk, namespace: item.GetNamespace(), name: item.GetName()}
			_, state, err := e.read(ctx, e.client, r)
			if err != nil {
				errs = append(errs, fmt.Errorf("read installed %s: %w", r, err))
				continue
			}
			if state.Phase.Terminal() != ended {
				continue
			}
			jobs = append(jobs, backend.InstalledJob{JobID: item.GetLabels()[owner.LabelJobID], Handle: handleOf(r)})
		}
	}
	return jobs, errors.Join(errs...)
}
