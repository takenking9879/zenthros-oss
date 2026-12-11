// SPDX-License-Identifier: Apache-2.0

package framework

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// Path is where a value sits in an object: fields joined by dots, and after
// a field a bracket that picks from it: [*] every item of a list or every
// value of a map, [N] a list's Nth, [key] a map's key that holds dots or
// slashes
// (spec.clusterSelector[ray.io/cluster]).
type Path struct {
	text  string
	steps []step
}

type stepKind int

const (
	field stepKind = iota
	every
	index
)

type step struct {
	kind stepKind
	name string
	at   int
}

// ParsePath reads a path. An empty one, an empty field or an unclosed
// bracket is an error.
func ParsePath(text string) (Path, error) {
	p := Path{text: text}
	rest := text
	for rest != "" {
		name := rest
		if i := strings.IndexAny(rest, ".["); i >= 0 {
			name = rest[:i]
		}
		if name == "" {
			return Path{}, fmt.Errorf("path %q: empty field", text)
		}
		p.steps = append(p.steps, step{kind: field, name: name})
		rest = rest[len(name):]
		for strings.HasPrefix(rest, "[") {
			end := strings.IndexByte(rest, ']')
			if end < 0 {
				return Path{}, fmt.Errorf("path %q: unclosed [", text)
			}
			inside := rest[1:end]
			switch n, err := strconv.Atoi(inside); {
			case inside == "*":
				p.steps = append(p.steps, step{kind: every})
			case err == nil && n >= 0:
				p.steps = append(p.steps, step{kind: index, at: n})
			case inside == "":
				return Path{}, fmt.Errorf("path %q: empty []", text)
			default:
				p.steps = append(p.steps, step{kind: field, name: inside})
			}
			rest = rest[end+1:]
		}
		switch {
		case rest == "":
		case strings.HasPrefix(rest, "."):
			rest = rest[1:]
			if rest == "" {
				return Path{}, fmt.Errorf("path %q: ends in a dot", text)
			}
		default:
			return Path{}, fmt.Errorf("path %q: %q after a bracket", text, rest)
		}
	}
	if len(p.steps) == 0 {
		return Path{}, fmt.Errorf("empty path")
	}
	return p, nil
}

// MustPath is ParsePath for a path written in code.
func MustPath(text string) Path {
	p, err := ParsePath(text)
	if err != nil {
		panic(err)
	}
	return p
}

func (p Path) String() string { return p.text }

// Values are every value the path reaches in obj, in order. A field that is
// not there reaches nothing.
func (p Path) Values(obj map[string]any) []any {
	values := []any{obj}
	for _, s := range p.steps {
		var next []any
		for _, v := range values {
			switch s.kind {
			case field:
				if m, ok := v.(map[string]any); ok {
					if got, ok := m[s.name]; ok {
						next = append(next, got)
					}
				}
			case every:
				switch v := v.(type) {
				case []any:
					next = append(next, v...)
				case map[string]any:
					// A map's values, in the order of their keys.
					for _, k := range slices.Sorted(maps.Keys(v)) {
						next = append(next, v[k])
					}
				}
			case index:
				if list, ok := v.([]any); ok && s.at < len(list) {
					next = append(next, list[s.at])
				}
			}
		}
		values = next
	}
	return values
}

// Make is the object at a path of fields only, made with every object on
// the way that is not there yet; false for a path that picks from a list or
// a map's values, or crosses a value that is not an object.
func (p Path) Make(obj map[string]any) (map[string]any, bool) {
	for _, s := range p.steps {
		if s.kind != field {
			return nil, false
		}
		next, ok := obj[s.name]
		if !ok {
			next = map[string]any{}
			obj[s.name] = next
		}
		if obj, ok = next.(map[string]any); !ok {
			return nil, false
		}
	}
	return obj, true
}

// fieldsOnly says the path picks nothing from a list or a map's values.
func (p Path) fieldsOnly() bool {
	return !slices.ContainsFunc(p.steps, func(s step) bool { return s.kind != field })
}

// Maps are the values the path reaches that are objects: where a pod
// template is, to write into.
func (p Path) Maps(obj map[string]any) []map[string]any {
	var maps []map[string]any
	for _, v := range p.Values(obj) {
		if m, ok := v.(map[string]any); ok {
			maps = append(maps, m)
		}
	}
	return maps
}

// Text is the first value the path reaches, as text: a string as it is, a
// number or a boolean written out. "" when it reaches none.
func (p Path) Text(obj map[string]any) string {
	for _, v := range p.Values(obj) {
		switch v := v.(type) {
		case string:
			return v
		case int64, int32, int, float64, bool:
			return fmt.Sprint(v)
		}
	}
	return ""
}
