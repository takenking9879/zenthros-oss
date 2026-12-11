// SPDX-License-Identifier: Apache-2.0

package fault

import (
	"context"
	"time"
)

// CleanupTimeout bounds a compensating action.
const CleanupTimeout = 10 * time.Second

// Cleanup is the context a compensating action runs with (undo a half-made
// create, delete what a failed submit left): it outlives the caller's
// cancellation, which is often why the compensation is needed, and is
// bounded on its own.
func Cleanup(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), CleanupTimeout)
}
