// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package lapis_test

import (
	"context"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/lapis"
)

func TestLapisTransferRoutesAndGet(t *testing.T) {
	n := open(t, t.TempDir(), "alice")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	peer, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()

	set, err := n.SetTransferRoute(ctx, lapis.TransferRoute{Tag: "t.a", Directory: dir, AutoAccept: true, FromPeers: []lapis.DeviceID{peer.DeviceID()}})
	if err != nil || set.Tag != "t.a" || set.Directory != dir || !set.AutoAccept || len(set.FromPeers) != 1 {
		t.Fatalf("set: %+v, %v", set, err)
	}
	list, err := n.TransferRoutes(ctx)
	if err != nil || len(list) != 1 || list[0].Tag != "t.a" {
		t.Fatalf("list: %+v, %v", list, err)
	}
	if err := n.RemoveTransferRoute(ctx, "t.a"); err != nil {
		t.Fatal(err)
	}
	if list, err = n.TransferRoutes(ctx); err != nil || len(list) != 0 {
		t.Fatalf("after remove: %+v, %v", list, err)
	}
	if err := n.RemoveTransferRoute(ctx, "t.a"); lapis.ReasonOf(err) != "not-found" {
		t.Fatalf("remove unknown: %v", err)
	}
	if _, err := n.GetTransfer(ctx, "nope"); lapis.ReasonOf(err) != "not-found" {
		t.Fatalf("get unknown: %v", err)
	}
	if _, err := n.WaitTransfer(ctx, "nope"); lapis.ReasonOf(err) != "not-found" {
		t.Fatalf("wait unknown: %v", err)
	}
	got, err := n.ListTransfers(ctx, lapis.TransferFilter{Direction: "in"})
	if err != nil || len(got) != 0 {
		t.Fatalf("list transfers: %+v, %v", got, err)
	}
}
