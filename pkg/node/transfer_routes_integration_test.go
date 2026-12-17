// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

// joinPeer makes sender and receiver trust each other (restricted, no
// auto-accept); sender dials the receiver.
func joinPeer(t *testing.T, sender *daemon, name string, receiver *daemon) {
	t.Helper()
	sender.addPeerNamed(t, receiver, "bob", receiver.addr("quic"))
	receiver.addPeerNamed(t, sender, name)
}

func (d *daemon) setRoute(t *testing.T, p TransferRouteSetParams) TransferRouteEditResult {
	t.Helper()
	var res TransferRouteEditResult
	if err := d.c.Call(t.Context(), "v1.transfer.routes.set", p, &res); err != nil {
		t.Fatalf("routes.set %s: %v", p.Tag, err)
	}
	return res
}

func (d *daemon) sendTagged(t *testing.T, peer, path, tag string) transfer.Status {
	t.Helper()
	var st transfer.Status
	if err := d.c.Call(t.Context(), "v1.transfer.send", TransferSendParams{Peer: peer, Path: path, Tag: tag}, &st); err != nil {
		t.Fatalf("send %s: %v", tag, err)
	}
	return st
}

func (d *daemon) list(t *testing.T, params any) []transfer.Status {
	t.Helper()
	var l []transfer.Status
	if err := d.c.Call(t.Context(), "v1.transfer.list", params, &l); err != nil {
		t.Fatalf("list %+v: %v", params, err)
	}
	return l
}

func (d *daemon) get(id string) (transfer.Status, error) {
	var st transfer.Status
	err := d.c.Call(context.Background(), "v1.transfer.get", TransferIDParams{ID: id}, &st)
	return st, err
}

func (d *daemon) offered(t *testing.T, id string) events.TransferOfferedData {
	t.Helper()
	return d.waitEvent(t, events.TransferOffered, func(e events.Event) bool {
		return e.Data.(events.TransferOfferedData).ID == id
	}).Data.(events.TransferOfferedData)
}

func (d *daemon) transferEvent(t *testing.T, typ events.Type, id string) events.TransferData {
	t.Helper()
	return d.waitEvent(t, typ, func(e events.Event) bool { return e.Data.(events.TransferData).ID == id }).Data.(events.TransferData)
}

func (d *daemon) approve(t *testing.T, id, dir string) {
	t.Helper()
	if err := d.c.Call(t.Context(), "v1.transfer.approve", TransferApproveParams{ID: id, Directory: dir}, nil); err != nil {
		t.Fatalf("approve: %v", err)
	}
}

func testFile(t *testing.T, name string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	randomFile(t, p, 2000)
	return p
}

func defaultDir(t *testing.T, d *daemon) string {
	t.Helper()
	dir, err := filepath.Abs(d.n.receiveDirectory())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// wantPending checks that an offer waits for approval with the default
// destination.
func wantPending(t *testing.T, d *daemon, id, tag string) {
	t.Helper()
	ev := d.offered(t, id)
	if ev.AutoAccept || ev.Tag != tag || ev.Directory != defaultDir(t, d) {
		t.Fatalf("offer: %+v", ev)
	}
	if st := d.waitTransfer(t, id, transfer.StatePending, 10*time.Second); st.Directory != defaultDir(t, d) || st.Tag != tag {
		t.Fatalf("pending: %+v", st)
	}
}

func TestTransferTagAndRoute(t *testing.T) {
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	carol := startDaemon(t, "carol", false, 0)
	mallory := startDaemon(t, "mallory", false, 0)
	joinPeer(t, alice, "alice", bob)
	joinPeer(t, carol, "carol", bob)
	mallory.addPeerNamed(t, bob, "bob", bob.addr("quic")) // bob never adds mallory

	blobs := filepath.Join(t.TempDir(), "blobs")
	bob.setRoute(t, TransferRouteSetParams{Tag: "t.blobs", Directory: blobs, AutoAccept: true,
		FromPeers: []identity.DeviceID{alice.id(), mallory.id()}}) // mallory is listed but not trusted

	unpaired := mallory.sendTagged(t, "bob", testFile(t, "mallory.bin"), "t.blobs")

	file := testFile(t, "a.bin")
	st := alice.sendTagged(t, "bob", file, "t.blobs")
	if st.Tag != "t.blobs" {
		t.Fatalf("send: %+v", st)
	}
	if ev := bob.offered(t, st.ID); ev.Tag != "t.blobs" || ev.Directory != blobs || !ev.AutoAccept {
		t.Fatalf("offer: %+v", ev)
	}
	if ev := bob.transferEvent(t, events.TransferCompleted, st.ID); ev.Tag != "t.blobs" || ev.Directory != blobs {
		t.Fatalf("completed: %+v", ev)
	}
	if ev := alice.transferEvent(t, events.TransferCompleted, st.ID); ev.Tag != "t.blobs" || ev.Directory != "" {
		t.Fatalf("alice completed: %+v", ev)
	}
	if got := alice.transfer(t, st.ID); got.Tag != "t.blobs" {
		t.Fatalf("alice status: %+v", got)
	}
	want, _ := os.ReadFile(file)
	if got, err := os.ReadFile(filepath.Join(blobs, "a.bin")); err != nil || !slices.Equal(got, want) {
		t.Fatalf("routed file: %v", err)
	}

	other := carol.sendTagged(t, "bob", testFile(t, "carol.bin"), "t.blobs")
	wantPending(t, bob, other.ID, "t.blobs")

	plain := alice.send(t, "bob", testFile(t, "plain.bin"))
	wantPending(t, bob, plain.ID, "")

	if got := bob.transfer(t, unpaired.ID); got.ID != "" {
		t.Fatalf("offer of an unpaired device was taken: %+v", got)
	}
	if exists(filepath.Join(blobs, "mallory.bin")) || exists(filepath.Join(blobs, "carol.bin")) {
		t.Fatal("a route took a file from a peer it does not list")
	}
}

func TestTransferRouteWithoutAutoAccept(t *testing.T) {
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	joinPeer(t, alice, "alice", bob)
	dir := filepath.Join(t.TempDir(), "review")
	route := TransferRouteSetParams{Tag: "t.review", Directory: dir, FromPeers: []identity.DeviceID{alice.id()}}
	bob.setRoute(t, route)

	offer := func(name string) transfer.Status {
		st := alice.sendTagged(t, "bob", testFile(t, name), "t.review")
		if ev := bob.offered(t, st.ID); ev.Tag != "t.review" || ev.Directory != dir || ev.AutoAccept {
			t.Fatalf("offer: %+v", ev)
		}
		if got := bob.waitTransfer(t, st.ID, transfer.StatePending, 10*time.Second); got.Directory != dir {
			t.Fatalf("pending: %+v", got)
		}
		return st
	}

	first := offer("one.bin")
	bob.approve(t, first.ID, "")
	bob.waitTransfer(t, first.ID, transfer.StateCompleted, 20*time.Second)
	if !exists(filepath.Join(dir, "one.bin")) {
		t.Fatal("approval without a directory did not use the route's")
	}

	second := offer("two.bin")
	chosen := t.TempDir()
	bob.approve(t, second.ID, chosen)
	if got := bob.waitTransfer(t, second.ID, transfer.StateCompleted, 20*time.Second); got.Directory != chosen {
		t.Fatalf("explicit directory: %+v", got)
	}
	if !exists(filepath.Join(chosen, "two.bin")) || exists(filepath.Join(dir, "two.bin")) {
		t.Fatal("the explicit directory did not win")
	}

	// An explicit deny on the peer beats the route's autoAccept.
	deny := false
	if err := bob.c.Call(t.Context(), "v1.peer.set", PeerSetParams{Peer: "alice", Overrides: map[string]*bool{"autoAcceptTransfers": &deny}}, nil); err != nil {
		t.Fatal(err)
	}
	route.AutoAccept = true
	bob.setRoute(t, route)
	offer("three.bin")
}

func TestTransferRouteProtectedDirectory(t *testing.T) {
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	joinPeer(t, alice, "alice", bob)

	before := bob.n.ConfigVersion()
	for _, dir := range []string{bob.n.paths.ConfigDir, filepath.Join(bob.n.paths.StateDir, "transfers"), filepath.Join("relative", "dir")} {
		err := bob.c.Call(t.Context(), "v1.transfer.routes.set", TransferRouteSetParams{Tag: "t.bad", Directory: dir, AutoAccept: true, AllowAllTrusted: true}, nil)
		wantReason(t, dir, err, control.CodeInvalidParams, control.ReasonInvalid)
	}
	if bob.n.ConfigVersion() != before {
		t.Fatal("a rejected route changed the config")
	}

	planted := filepath.Join(bob.n.paths.ConfigDir, "planted")
	value, err := json.Marshal([]config.TransferRouteConfig{{Tag: "t.bad", Directory: planted, AutoAccept: true, AllowAllTrusted: true}})
	if err != nil {
		t.Fatal(err)
	}
	if err := bob.c.Call(t.Context(), "v1.config.set", ConfigSetParams{Path: "transfer.routes", Value: value}, nil); err != nil {
		t.Fatal(err)
	}
	st := alice.sendTagged(t, "bob", testFile(t, "a.bin"), "t.bad")
	wantPending(t, bob, st.ID, "t.bad")
	if exists(planted) {
		t.Fatal("something was written in the profile")
	}
}

// TestTransferRouteRawOffers sends hand-made offers: an old-style one without
// a tag and one with an invalid tag are handled like untagged offers.
func TestTransferRouteRawOffers(t *testing.T) {
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	joinPeer(t, alice, "alice", bob)
	bob.setRoute(t, TransferRouteSetParams{Tag: "t.raw", Directory: t.TempDir(), AutoAccept: true, AllowAllTrusted: true})
	connected(t, alice, bob)
	conn, err := alice.n.Peers().WaitConn(t.Context(), bob.id())
	if err != nil {
		t.Fatal(err)
	}
	for id, tag := range map[string]any{"rawoffer01": nil, "rawoffer02": "T.RAW", "rawoffer03": "../t.raw"} {
		offer := map[string]any{"id": id, "name": id + ".bin", "files": 1, "bytes": 1, "manifest": transfer.HashOf([]byte(id))}
		if tag != nil {
			offer["tag"] = tag
		}
		if err := conn.Control().SendData("transfer.offer", 0, offer); err != nil {
			t.Fatal(err)
		}
		wantPending(t, bob, id, "")
	}
}

func TestTransferRoutesRPC(t *testing.T) {
	bob := startDaemon(t, "bob", false, 0)
	peer := newDeviceID(t)
	if got := bob.list(t, nil); len(got) != 0 {
		t.Fatalf("list: %+v", got)
	}
	routes := func() []config.TransferRouteConfig {
		var l []config.TransferRouteConfig
		if err := bob.c.Call(t.Context(), "v1.transfer.routes.list", nil, &l); err != nil {
			t.Fatal(err)
		}
		return l
	}
	version := func() string {
		var s Status
		if err := bob.c.Call(t.Context(), "v1.status", nil, &s); err != nil {
			t.Fatal(err)
		}
		return s.ConfigVersion
	}
	if l := routes(); l == nil || len(l) != 0 {
		t.Fatalf("no routes: %#v", l)
	}

	p := TransferRouteSetParams{Tag: "t.a", Directory: t.TempDir(), FromPeers: []identity.DeviceID{peer}}
	res := bob.setRoute(t, p)
	if res.Tag != p.Tag || res.Directory != p.Directory || !slices.Equal(res.FromPeers, p.FromPeers) || res.ConfigVersion != version() {
		t.Fatalf("set: %+v", res)
	}
	bob.waitEvent(t, events.ConfigChanged, func(e events.Event) bool {
		d := e.Data.(events.ConfigChangedData)
		return d.Source == events.ConfigSourceRPC && d.Version == res.ConfigVersion
	})
	stale := res.ConfigVersion

	p.AutoAccept, p.Directory, p.IfVersion = true, t.TempDir(), stale
	res = bob.setRoute(t, p)
	if l := routes(); len(l) != 1 || !l[0].AutoAccept || l[0].Directory != p.Directory {
		t.Fatalf("replaced: %+v", l)
	}

	for what, err := range map[string]error{
		"set":    bob.c.Call(t.Context(), "v1.transfer.routes.set", p, nil),
		"remove": bob.c.Call(t.Context(), "v1.transfer.routes.remove", TransferRouteRemoveParams{Tag: "t.a", ConfigCAS: ConfigCAS{IfVersion: stale}}, nil),
	} {
		wantReason(t, "stale "+what, err, control.CodeConflict, control.ReasonVersionMismatch)
		var re *control.Error
		if !errors.As(err, &re) {
			t.Fatalf("stale %s: %v", what, err)
		}
		if cur, _ := re.Detail("currentVersion"); cur != res.ConfigVersion {
			t.Fatalf("stale %s: currentVersion %v", what, cur)
		}
	}

	bad := func(mod func(*TransferRouteSetParams)) TransferRouteSetParams {
		q := TransferRouteSetParams{Tag: "t.b", Directory: p.Directory, FromPeers: []identity.DeviceID{peer}}
		mod(&q)
		return q
	}
	for what, q := range map[string]any{
		"bad tag":         bad(func(q *TransferRouteSetParams) { q.Tag = "Bad" }),
		"dotdot":          bad(func(q *TransferRouteSetParams) { q.Directory += string(filepath.Separator) + ".." }),
		"nobody":          bad(func(q *TransferRouteSetParams) { q.FromPeers = nil }),
		"empty device ID": map[string]any{"tag": "t.b", "directory": p.Directory, "fromPeers": []string{""}},
	} {
		wantReason(t, what, bob.c.Call(t.Context(), "v1.transfer.routes.set", q, nil), control.CodeInvalidParams, control.ReasonInvalid)
	}

	err := bob.c.Call(t.Context(), "v1.transfer.routes.remove", TransferRouteRemoveParams{Tag: "t.none"}, nil)
	wantReason(t, "remove unknown", err, control.CodeInvalidParams, control.ReasonNotFound)
	var ok EditOK
	if err := bob.c.Call(t.Context(), "v1.transfer.routes.remove", TransferRouteRemoveParams{Tag: "t.a"}, &ok); err != nil {
		t.Fatal(err)
	}
	if !ok.OK || ok.ConfigVersion != version() || len(routes()) != 0 {
		t.Fatalf("remove: %+v, %+v", ok, routes())
	}
}

// TestTransferRoutesRemoteAdmin: the new methods are for admins only, like
// config edits.
func TestTransferRoutesRemoteAdmin(t *testing.T) {
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	alice.addPeerNamed(t, bob, "bob")
	bob.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	connected(t, alice, bob)
	set := TransferRouteSetParams{Tag: "t.a", Directory: t.TempDir(), AllowAllTrusted: true}
	methods := map[string]any{
		"v1.transfer.routes.set":    set,
		"v1.transfer.routes.remove": TransferRouteRemoveParams{Tag: "t.a"},
		"v1.transfer.routes.list":   nil,
		"v1.transfer.get":           TransferIDParams{ID: "nosuchtransfer"},
		"v1.transfer.list":          TransferListParams{Limit: 1},
	}
	for _, role := range []string{config.RoleRestricted, config.RoleFull} {
		alice.setRole(t, bob, role)
		before := alice.n.ConfigVersion()
		for method, params := range methods {
			wantReason(t, role+" "+method, bob.remote(t, alice, method, params, nil), control.CodeForbidden, control.ReasonNotAdmin)
		}
		if alice.n.ConfigVersion() != before {
			t.Fatalf("a %s peer changed the config", role)
		}
	}

	alice.setRole(t, bob, config.RoleAdmin)
	var res TransferRouteEditResult
	if err := bob.remote(t, alice, "v1.transfer.routes.set", set, &res); err != nil || res.ConfigVersion != alice.n.ConfigVersion() {
		t.Fatalf("remote set: %+v %v", res, err)
	}
	alice.waitEvent(t, events.ConfigChanged, func(e events.Event) bool {
		d := e.Data.(events.ConfigChangedData)
		return d.Source == events.ConfigSourceRemotePrefix+bob.id().String() && d.Version == res.ConfigVersion
	})
	var l []config.TransferRouteConfig
	if err := bob.remote(t, alice, "v1.transfer.routes.list", nil, &l); err != nil || len(l) != 1 {
		t.Fatalf("remote list: %+v %v", l, err)
	}
	if err := bob.remote(t, alice, "v1.transfer.routes.remove", TransferRouteRemoveParams{Tag: "t.a"}, nil); err != nil {
		t.Fatal(err)
	}
	if len(alice.n.Config().Transfer.Routes) != 0 {
		t.Fatal("route not removed")
	}
}

func TestTransferPullTagEvents(t *testing.T) {
	shareDir := t.TempDir()
	randomFile(t, filepath.Join(shareDir, "maps", "arena.map"), 100<<10)
	alice, bob := pairTransfers(t, daemonOpts{mod: func(c *config.Config) {
		c.Shares = []config.ShareConfig{{Name: "content", Path: shareDir, AllowAllTrusted: true}}
	}}, daemonOpts{}, false)
	elsewhere := filepath.Join(t.TempDir(), "routed")
	bob.setRoute(t, TransferRouteSetParams{Tag: "t.pull", Directory: elsewhere, AutoAccept: true, FromPeers: []identity.DeviceID{alice.id()}})

	dest := t.TempDir()
	var st transfer.Status
	p := TransferPullParams{Peer: "alice", Share: "content/maps", Directory: dest, Tag: "Bad"}
	wantReason(t, "pull tag", bob.c.Call(t.Context(), "v1.transfer.pull", p, nil), control.CodeInvalidParams, control.ReasonInvalid)
	p.Tag = "t.pull"
	if err := bob.c.Call(t.Context(), "v1.transfer.pull", p, &st); err != nil {
		t.Fatal(err)
	}
	if st.Tag != "t.pull" || st.Directory != dest {
		t.Fatalf("pull: %+v", st)
	}
	for _, typ := range []events.Type{events.TransferAccepted, events.TransferCompleted} {
		if ev := bob.transferEvent(t, typ, st.ID); ev.Tag != "t.pull" || ev.Share != "content" || ev.Directory != dest {
			t.Fatalf("%s: %+v", typ, ev)
		}
	}
	alice.waitTransfer(t, st.ID, transfer.StateCompleted, 10*time.Second)
	if !exists(filepath.Join(dest, "maps", "arena.map")) || exists(elsewhere) {
		t.Fatal("the pull was re-routed")
	}
	for _, d := range []*daemon{alice, bob} {
		got, err := d.get(st.ID)
		if err != nil || !reflect.DeepEqual(got, d.transfer(t, st.ID)) {
			t.Fatalf("get %+v differs from the list: %v", got, err)
		}
	}
	if got := alice.transfer(t, st.ID); got.Share != "content" || got.Tag != "" {
		t.Fatalf("alice's record: %+v", got)
	}
}

// TestTransferDuplicatePull: a pull request that arrives twice (it is sent
// again when the connection comes up) is answered once and leaves the
// sharer's manifest in place.
func TestTransferDuplicatePull(t *testing.T) {
	shareDir := t.TempDir()
	randomFile(t, filepath.Join(shareDir, "a.bin"), 2000)
	alice, bob := pairTransfers(t, daemonOpts{mod: func(c *config.Config) {
		c.Shares = []config.ShareConfig{{Name: "content", Path: shareDir, AllowAllTrusted: true}}
	}}, daemonOpts{}, false)
	connected(t, alice, bob)
	conn, err := bob.n.Peers().WaitConn(t.Context(), alice.id())
	if err != nil {
		t.Fatal(err)
	}
	const id = "rawpull001"
	for range 2 {
		if err := conn.Control().SendData("transfer.pull", 0, map[string]string{"id": id, "share": "content"}); err != nil {
			t.Fatal(err)
		}
	}
	bob.waitTransfer(t, id, transfer.StatePending, 10*time.Second)
	time.Sleep(300 * time.Millisecond) // a second answer would arrive by now
	if !exists(filepath.Join(alice.n.paths.StateDir, "transfers", id+".manifest.json")) {
		t.Fatal("the sharer's manifest is gone")
	}
	bob.approve(t, id, "")
	bob.waitTransfer(t, id, transfer.StateCompleted, 20*time.Second)
	if l := alice.list(t, nil); len(l) != 1 {
		t.Fatalf("alice's transfers: %+v", l)
	}
}

func TestTransferGetAndListFilters(t *testing.T) {
	alice, bob := pairTransfers(t, daemonOpts{}, daemonOpts{}, false)
	carol := newDeviceID(t)
	if err := alice.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: carol, Name: "carol"}, nil); err != nil {
		t.Fatal(err)
	}
	file := testFile(t, "f.bin")
	wantReason(t, "send tag", alice.c.Call(t.Context(), "v1.transfer.send", TransferSendParams{Peer: "bob", Path: file, Tag: "Bad"}, nil), control.CodeInvalidParams, control.ReasonInvalid)
	var tagged []string
	for range 5 {
		tagged = append(tagged, alice.sendTagged(t, "bob", file, "t.a").ID)
	}
	var toCarol []string
	for range 3 {
		toCarol = append(toCarol, alice.send(t, "carol", file).ID)
	}
	ids := func(l []transfer.Status) []string {
		out := []string{}
		for _, s := range l {
			out = append(out, s.ID)
		}
		return out
	}
	all := alice.list(t, nil)
	if len(all) != 8 || !slices.Equal(ids(all), ids(alice.list(t, TransferListParams{}))) {
		t.Fatalf("full list: %+v", all)
	}

	var paged []string
	var sizes []int
	p := TransferListParams{Peer: "bob", Limit: 2}
	for {
		l := alice.list(t, p)
		if len(l) == 0 {
			break
		}
		sizes = append(sizes, len(l))
		paged = append(paged, ids(l)...)
		p.Cursor = l[len(l)-1].ID
	}
	wantPaged := ids(alice.list(t, TransferListParams{Peer: bob.id().String()}))
	if !slices.Equal(sizes, []int{2, 2, 1}) || !slices.Equal(paged, wantPaged) || len(paged) != len(tagged) {
		t.Fatalf("pages %v: %v, want %v", sizes, paged, wantPaged)
	}
	for _, id := range tagged {
		if !slices.Contains(paged, id) {
			t.Fatalf("%s missing from the pages", id)
		}
	}
	if got := alice.list(t, TransferListParams{Direction: "out", Tag: "t.a"}); len(got) != 5 {
		t.Fatalf("out+tag: %+v", got)
	}
	if got := alice.list(t, TransferListParams{Direction: "in"}); got == nil || len(got) != 0 {
		t.Fatalf("in: %#v", got)
	}

	if err := alice.c.Call(t.Context(), "v1.transfer.cancel", TransferIDParams{ID: toCarol[0]}, nil); err != nil {
		t.Fatal(err)
	}
	offered := alice.list(t, TransferListParams{State: []string{transfer.StateOffered}})
	if len(offered) != 7 || slices.Contains(ids(offered), toCarol[0]) {
		t.Fatalf("offered: %+v", offered)
	}
	if got := alice.list(t, TransferListParams{State: []string{transfer.StateOffered, transfer.StateCancelled}}); len(got) != 8 {
		t.Fatalf("two states: %+v", got)
	}
	if got := alice.list(t, TransferListParams{Since: time.Now().Add(time.Hour)}); got == nil || len(got) != 0 {
		t.Fatalf("since the future: %#v", got)
	}
	if got := alice.list(t, TransferListParams{Since: time.Now().Add(-time.Hour)}); len(got) != 8 {
		t.Fatalf("since an hour ago: %+v", got)
	}

	got, err := alice.get(tagged[0])
	if err != nil || got.ID != tagged[0] || got.Tag != "t.a" {
		t.Fatalf("get: %+v %v", got, err)
	}
	_, err = alice.get("nosuchtransfer")
	wantReason(t, "get unknown", err, control.CodeInvalidParams, control.ReasonNotFound)

	for what, q := range map[string]any{
		"limit":   TransferListParams{Limit: 1001},
		"neg":     TransferListParams{Limit: -1},
		"state":   TransferListParams{State: []string{"bogus"}},
		"dir":     TransferListParams{Direction: "up"},
		"tag":     TransferListParams{Tag: "Bad"},
		"cursor":  TransferListParams{Cursor: "nosuchtransfer"},
		"since":   map[string]any{"since": "yesterday"},
		"unknown": map[string]any{"colour": "red"},
	} {
		wantReason(t, what, alice.c.Call(t.Context(), "v1.transfer.list", q, nil), control.CodeInvalidParams, control.ReasonInvalid)
	}
	err = alice.c.Call(t.Context(), "v1.transfer.list", TransferListParams{Peer: "nobody"}, nil)
	wantReason(t, "peer", err, control.CodeInvalidParams, control.ReasonUnknownPeer)

	// A removed peer's transfers can still be listed by its DeviceID.
	if err := alice.c.Call(t.Context(), "v1.peers.remove", PeerRemoveParams{DeviceID: carol}, nil); err != nil {
		t.Fatal(err)
	}
	if got := alice.list(t, TransferListParams{Peer: carol.String()}); len(got) != 3 {
		t.Fatalf("removed peer: %+v", got)
	}
}

func TestTransferPrune(t *testing.T) {
	alice, bob := pairTransfers(t, daemonOpts{}, daemonOpts{transferKeep: time.Second, transferSweep: 100 * time.Millisecond}, false)
	waiting := alice.send(t, "bob", testFile(t, "waiting.bin"))
	bob.waitTransfer(t, waiting.ID, transfer.StatePending, 10*time.Second)
	done := alice.send(t, "bob", testFile(t, "done.bin"))
	bob.waitTransfer(t, done.ID, transfer.StatePending, 10*time.Second)
	bob.approve(t, done.ID, "")
	bob.transferEvent(t, events.TransferCompleted, done.ID)

	record := filepath.Join(bob.n.paths.StateDir, "transfers", done.ID+".json")
	eventually(t, "the finished transfer to be forgotten", 15*time.Second, func() bool {
		return bob.transfer(t, done.ID).ID == "" && !exists(record)
	})
	_, err := bob.get(done.ID)
	wantReason(t, "get pruned", err, control.CodeInvalidParams, control.ReasonNotFound)
	if got := bob.transfer(t, waiting.ID); got.State != transfer.StatePending {
		t.Fatalf("pending transfer: %+v", got)
	}
	var s Status
	if err := bob.c.Call(t.Context(), "v1.status", nil, &s); err != nil {
		t.Fatal(err)
	}
	if s.Transfers != 1 {
		t.Fatalf("status transfers = %d", s.Transfers)
	}
}
