// SPDX-License-Identifier: Apache-2.0

package k8sagent

import (
	"context"
	"sync"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// objectChanges tells those waiting on an object (watch) of each change the
// status cache's informers see of it.
type objectChanges struct {
	mu      sync.Mutex
	waiters map[objectKey]map[chan struct{}]struct{}
}

type objectKey struct {
	kind            schema.GroupKind
	namespace, name string
}

// watchObjects has the informers of objects, the agent's own kinds, tell c
// of their changes.
func (c *objectChanges) watchObjects(ctx context.Context, informers cache.Informers, objects []client.Object) error {
	for _, object := range objects {
		kind := object.(*unstructured.Unstructured).GroupVersionKind().GroupKind()
		informer, err := informers.GetInformer(ctx, object)
		if err != nil {
			return err
		}
		changed := func(obj any) {
			if tombstone, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
				obj = tombstone.Obj
			}
			if accessor, err := meta.Accessor(obj); err == nil {
				c.changed(objectKey{kind, accessor.GetNamespace(), accessor.GetName()})
			}
		}
		if _, err := informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
			AddFunc:    changed,
			UpdateFunc: func(_, obj any) { changed(obj) },
			DeleteFunc: changed,
		}); err != nil {
			return err
		}
	}
	return nil
}

// watch is a channel told of each change of r's object from now on, and
// the stop of the watch.
func (c *objectChanges) watch(r ref) (<-chan struct{}, func()) {
	key := objectKey{r.gvk.GroupKind(), r.namespace, r.name}
	changes := make(chan struct{}, 1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waiters == nil {
		c.waiters = map[objectKey]map[chan struct{}]struct{}{}
	}
	if c.waiters[key] == nil {
		c.waiters[key] = map[chan struct{}]struct{}{}
	}
	c.waiters[key][changes] = struct{}{}
	return changes, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.waiters[key], changes)
		if len(c.waiters[key]) == 0 {
			delete(c.waiters, key)
		}
	}
}

func (c *objectChanges) changed(key objectKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for changes := range c.waiters[key] {
		select {
		case changes <- struct{}{}:
		default:
		}
	}
}

// Ended is closed once the job's object says it ended, its profile's state
// terminal, read from the status cache at each change the cache sees of the
// object: the status watcher pushes the end then, not at its next tick (2 s).
// What its pods and events add to the end is the poll's (status), which the
// end wakes. It asks the apiserver nothing. nil without a status cache.
func (e *Executor) Ended(ctx context.Context, handle string) <-chan struct{} {
	r, err := parseHandle(handle)
	if e.changes == nil || err != nil {
		return nil
	}
	// Watched before the first look: a change between the two is not lost.
	changed, stop := e.changes.watch(r)
	ended := make(chan struct{})
	go func() {
		defer stop()
		for !e.objectEnded(ctx, r) {
			select {
			case <-ctx.Done():
				return
			case <-changed:
			}
		}
		close(ended)
	}()
	return ended
}

// objectEnded reports whether the status cache shows r's object ended.
func (e *Executor) objectEnded(ctx context.Context, r ref) bool {
	obj := objectFor(r)
	if err := e.StatusCache.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		return false
	}
	return e.frameworks.State(obj, readOverride(obj)).Phase.Terminal()
}
