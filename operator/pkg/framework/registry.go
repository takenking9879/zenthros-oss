// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/takenking9879/zenthros-oss/operator/pkg/backend"
)

// EnvDir names the folder the agent reads its profiles from: the chart
// mounts its frameworks/ there.
const EnvDir = "ZENTHROS_FRAMEWORKS_DIR"

// StatusAdapter reads an object's status where rules cannot: a framework
// that keeps its state as a history, say.
type StatusAdapter interface {
	State(obj *unstructured.Unstructured) backend.JobState
}

// Adapters are the code a profile may name, by name. A profile that names
// one the agent does not have is refused when it is loaded.
type Adapters struct {
	Status map[string]StatusAdapter
	Logs   map[string]LogSource
}

// Registry is the profiles an agent knows, by group and kind, and the
// adapters they name.
type Registry struct {
	profiles map[schema.GroupKind]*Profile
	adapters Adapters
}

// NewRegistry holds profiles over adapters. Two profiles of one group and
// kind, or a profile that names an adapter not in adapters, is an error.
func NewRegistry(adapters Adapters, profiles ...*Profile) (*Registry, error) {
	r := &Registry{profiles: map[schema.GroupKind]*Profile{}, adapters: adapters}
	for _, p := range profiles {
		if other, ok := r.profiles[p.GroupKind()]; ok {
			return nil, fmt.Errorf("profiles %s and %s are both of %s", other.file, p.file, p.GroupKind())
		}
		if name := p.Status.Adapter; name != "" && adapters.Status[name] == nil {
			return nil, fmt.Errorf("profile %s names status adapter %q, which this agent does not have", p.file, name)
		}
		for _, l := range p.Logs {
			if l.Source != PodsSource && adapters.Logs[l.Source] == nil {
				return nil, fmt.Errorf("profile %s names log source %q, which this agent does not have", p.file, l.Source)
			}
		}
		r.profiles[p.GroupKind()] = p
	}
	return r, nil
}

// Load reads every *.yaml of dir as a profile.
func Load(dir string, adapters Adapters) (*Registry, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, err
	}
	profiles := make([]*Profile, 0, len(files))
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		p, err := Parse(filepath.Base(file), data)
		if err != nil {
			return nil, err
		}
		profiles = append(profiles, p)
	}
	return NewRegistry(adapters, profiles...)
}

// Of is the profile of a group and kind; nil for none.
func (r *Registry) Of(gk schema.GroupKind) *Profile {
	return r.profiles[gk]
}

// GroupKinds are the kinds the registry has a profile of, sorted.
func (r *Registry) GroupKinds() []schema.GroupKind {
	kinds := make([]schema.GroupKind, 0, len(r.profiles))
	for gk := range r.profiles {
		kinds = append(kinds, gk)
	}
	slices.SortFunc(kinds, func(a, b schema.GroupKind) int { return cmp.Compare(a.String(), b.String()) })
	return kinds
}
