// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package lapis_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/lapis"
)

// TestAppQueueEmbedded drives the app message queue through pkg/lapis only.
func TestAppQueueEmbedded(t *testing.T) {
	dir := t.TempDir()
	alice := open(t, dir, "alice")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	// Bob only lends his identity; he is offline.
	bob := open(t, filepath.Join(dir, "other"), "bob")
	bobID := bob.ID()
	bob.Close()
	if _, err := alice.AddPeer(ctx, lapis.PeerSpec{ID: bobID, Name: "bob", Addresses: []string{"quic://127.0.0.1:1"}}); err != nil {
		t.Fatal(err)
	}
	if err := alice.UpdateConfig(ctx, func(c *lapis.Config) error {
		c.App.Queue.MaxMessagesPerPeer = 1
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	res, err := alice.SendApp(ctx, "bob", "com.example.app", 1, lapis.AppConnectTimeout(0), lapis.AppQueue(time.Hour))
	if err != nil || res.State != "queued" {
		t.Fatalf("SendApp: %+v, %v", res, err)
	}
	list, err := alice.AppPending(ctx, "bob")
	if err != nil || len(list) != 1 || list[0].ID != res.ID || list[0].Peer != bobID || !list[0].ExpiresAt.Equal(list[0].CreatedAt.Add(time.Hour)) {
		t.Fatalf("AppPending: %+v, %v", list, err)
	}
	_, err = alice.SendApp(ctx, "bob", "com.example.app", 2, lapis.AppConnectTimeout(0), lapis.AppQueue(time.Hour))
	if lapis.ReasonOf(err) != "queue-full" {
		t.Fatalf("over the limit: %v (reason %q)", err, lapis.ReasonOf(err))
	}
	if err := alice.CancelApp(ctx, res.ID); err != nil {
		t.Fatal(err)
	}
	if list, err := alice.AppPending(ctx, ""); err != nil || len(list) != 0 {
		t.Fatalf("after cancel: %+v, %v", list, err)
	}
	if err := alice.CancelApp(ctx, res.ID); lapis.ReasonOf(err) != "not-found" {
		t.Fatalf("second cancel: %v", err)
	}
	_, err = alice.SendApp(ctx, "bob", "com.example.app", 3, lapis.AppConnectTimeout(0), lapis.AppQueue(8*24*time.Hour))
	if lapis.ReasonOf(err) != "invalid" {
		t.Fatalf("ttl over 7 days: %v", err)
	}
}
