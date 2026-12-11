// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Paths into the config may be written two ways:
//
//	mesh.enabled                        dotted JSON field names
//	/extensions/com.example.launcher    RFC 6901 JSON Pointer (needed when a key contains '.')
//
// Array elements are addressed by index; "-" appends (Set only).

// ErrPathNotFound means a path does not name an existing value.
var ErrPathNotFound = errors.New("config path not found")

// Get returns the JSON value at path. An empty path returns the whole config.
func (c *Config) Get(path string) (any, error) {
	root, err := toGeneric(c)
	if err != nil {
		return nil, err
	}
	segs, err := splitPath(path)
	if err != nil {
		return nil, err
	}
	cur := root
	for i, s := range segs {
		switch node := cur.(type) {
		case map[string]any:
			v, ok := node[s]
			if !ok {
				return nil, fmt.Errorf("%w: %s", ErrPathNotFound, strings.Join(segs[:i+1], "."))
			}
			cur = v
		case []any:
			idx, err := strconv.Atoi(s)
			if err != nil || idx < 0 || idx >= len(node) {
				return nil, fmt.Errorf("%w: %s", ErrPathNotFound, strings.Join(segs[:i+1], "."))
			}
			cur = node[idx]
		default:
			return nil, fmt.Errorf("%w: %s", ErrPathNotFound, strings.Join(segs[:i+1], "."))
		}
	}
	return cur, nil
}

// Set returns a copy of c with the JSON value at path replaced, re-decoded
// strictly and validated. c itself is not modified.
func (c *Config) Set(path string, value json.RawMessage) (*Config, error) {
	var v any
	if err := json.Unmarshal(value, &v); err != nil {
		return nil, fmt.Errorf("value is not valid JSON: %w", err)
	}
	return c.edit(path, func(parent any, key string) (any, error) {
		switch p := parent.(type) {
		case map[string]any:
			p[key] = v
			return p, nil
		case []any:
			if key == "-" {
				return append(p, v), nil
			}
			idx, err := strconv.Atoi(key)
			if err != nil || idx < 0 || idx >= len(p) {
				return nil, fmt.Errorf("%w: index %q", ErrPathNotFound, key)
			}
			p[idx] = v
			return p, nil
		}
		return nil, fmt.Errorf("%w: cannot set %q on a scalar", ErrPathNotFound, key)
	})
}

// Unset returns a copy of c with the map key or array element at path removed.
// Removing a required field fails validation.
func (c *Config) Unset(path string) (*Config, error) {
	return c.edit(path, func(parent any, key string) (any, error) {
		switch p := parent.(type) {
		case map[string]any:
			if _, ok := p[key]; !ok {
				return nil, fmt.Errorf("%w: %q", ErrPathNotFound, key)
			}
			delete(p, key)
			return p, nil
		case []any:
			idx, err := strconv.Atoi(key)
			if err != nil || idx < 0 || idx >= len(p) {
				return nil, fmt.Errorf("%w: index %q", ErrPathNotFound, key)
			}
			return append(p[:idx], p[idx+1:]...), nil
		}
		return nil, fmt.Errorf("%w: %q", ErrPathNotFound, key)
	})
}

// edit applies fn to the parent container of path's last segment, writing the
// (possibly reallocated) container back into its own parent.
func (c *Config) edit(path string, fn func(parent any, key string) (any, error)) (*Config, error) {
	segs, err := splitPath(path)
	if err != nil {
		return nil, err
	}
	if len(segs) == 0 {
		return nil, errors.New("empty config path")
	}
	root, err := toGeneric(c)
	if err != nil {
		return nil, err
	}
	newRoot, err := editAt(root, segs, fn)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(newRoot)
	if err != nil {
		return nil, err
	}
	out, err := decodeStrict(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if err := out.Validate(); err != nil {
		return nil, err
	}
	return out, nil
}

func editAt(node any, segs []string, fn func(parent any, key string) (any, error)) (any, error) {
	if len(segs) == 1 {
		return fn(node, segs[0])
	}
	switch n := node.(type) {
	case map[string]any:
		child, ok := n[segs[0]]
		if !ok {
			// Allow creating intermediate objects inside free-form maps (extensions).
			child = map[string]any{}
		}
		nc, err := editAt(child, segs[1:], fn)
		if err != nil {
			return nil, err
		}
		n[segs[0]] = nc
		return n, nil
	case []any:
		idx, err := strconv.Atoi(segs[0])
		if err != nil || idx < 0 || idx >= len(n) {
			return nil, fmt.Errorf("%w: index %q", ErrPathNotFound, segs[0])
		}
		nc, err := editAt(n[idx], segs[1:], fn)
		if err != nil {
			return nil, err
		}
		n[idx] = nc
		return n, nil
	}
	return nil, fmt.Errorf("%w: %q", ErrPathNotFound, segs[0])
}

func splitPath(path string) ([]string, error) {
	switch {
	case path == "" || path == ".":
		return nil, nil
	case strings.HasPrefix(path, "/"):
		parts := strings.Split(path[1:], "/")
		for i, p := range parts {
			parts[i] = strings.ReplaceAll(strings.ReplaceAll(p, "~1", "/"), "~0", "~")
		}
		return parts, nil
	default:
		parts := strings.Split(path, ".")
		for _, p := range parts {
			if p == "" {
				return nil, fmt.Errorf("invalid config path %q", path)
			}
		}
		return parts, nil
	}
}

func toGeneric(c *Config) (any, error) {
	data, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	var v any
	err = json.Unmarshal(data, &v)
	return v, err
}
