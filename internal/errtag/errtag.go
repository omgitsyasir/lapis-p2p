// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package errtag attaches a sentinel to an error without changing its text.
package errtag

type tagged struct {
	err error
	tag error
}

func (t *tagged) Error() string   { return t.err.Error() }
func (t *tagged) Unwrap() []error { return []error{t.err, t.tag} }

// Tag returns an error whose Error() is err.Error() verbatim and for which
// errors.Is(result, tag) holds. Tag(nil, tag) is nil.
func Tag(err, tag error) error {
	if err == nil {
		return nil
	}
	return &tagged{err: err, tag: tag}
}
