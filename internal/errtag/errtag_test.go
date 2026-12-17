// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package errtag

import (
	"errors"
	"fmt"
	"io"
	"testing"
)

func TestTagKeepsMessage(t *testing.T) {
	sentinel := errors.New("sentinel")
	cause := fmt.Errorf("outer: %w", io.EOF)
	got := Tag(cause, sentinel)
	if got.Error() != cause.Error() {
		t.Fatalf("message changed: %q", got.Error())
	}
	if !errors.Is(got, sentinel) || !errors.Is(got, io.EOF) {
		t.Fatalf("Is lost a link: %v", got)
	}
	if Tag(nil, sentinel) != nil {
		t.Fatal("Tag(nil) must be nil")
	}
}
