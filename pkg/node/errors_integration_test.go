// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"errors"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

// wantReason checks code and data.reason of an error that crossed the
// control socket (so Data was JSON round-tripped).
func wantReason(t *testing.T, what string, err error, code int, reason string) {
	t.Helper()
	var re *control.Error
	if !errors.As(err, &re) {
		t.Errorf("%s: want *control.Error, got %v", what, err)
		return
	}
	if re.Code != code || re.Reason() != reason || re.Message == "" {
		t.Errorf("%s: got code %d reason %q message %q, want %d %q", what, re.Code, re.Reason(), re.Message, code, reason)
	}
	if want, ok := control.ReasonCode(reason); !ok || want != code {
		t.Errorf("%s: catalogue says %v/%v for %q, test expects code %d", what, want, ok, reason, code)
	}
}

func TestErrorReasons(t *testing.T) {
	ctx := t.Context()
	lb := daemonOpts{loopback: true}
	alice, bob := pairTransfers(t, lb, lb, false)
	stranger := mustTestID(t)
	call := func(d *daemon, method string, params any) error { return d.c.Call(ctx, method, params, nil) }

	// unknown-peer
	wantReason(t, "send to unknown id", call(alice, "v1.transfer.send", TransferSendParams{Peer: stranger.String(), Path: t.TempDir()}), control.CodeInvalidParams, control.ReasonUnknownPeer)
	wantReason(t, "send to unknown name", call(alice, "v1.transfer.send", TransferSendParams{Peer: "nobody", Path: t.TempDir()}), control.CodeInvalidParams, control.ReasonUnknownPeer)
	wantReason(t, "peer.role unknown", call(alice, "v1.peer.role", PeerRoleParams{Peer: "nobody", Role: "full"}), control.CodeInvalidParams, control.ReasonUnknownPeer)

	// invalid
	wantReason(t, "approve relative dir", call(bob, "v1.transfer.approve", TransferApproveParams{ID: "x", Directory: "rel"}), control.CodeInvalidParams, control.ReasonInvalid)
	wantReason(t, "send relative path", call(alice, "v1.transfer.send", TransferSendParams{Peer: "bob", Path: "relative/path"}), control.CodeInvalidParams, control.ReasonInvalid)
	wantReason(t, "pull bad share", call(alice, "v1.transfer.pull", TransferPullParams{Peer: "bob", Share: "Bad Share"}), control.CodeInvalidParams, control.ReasonInvalid)
	wantReason(t, "strict decode", call(bob, "v1.transfer.approve", map[string]any{"id": "x", "bogus": 1}), control.CodeInvalidParams, control.ReasonInvalid)
	wantReason(t, "pair.accept garbage", call(alice, "v1.pair.accept", PairAcceptParams{Code: "not a code"}), control.CodeInvalidParams, control.ReasonInvalid)
	wantReason(t, "pair.start ttl", call(alice, "v1.pair.start", PairStartParams{Mode: "invite", TTLSeconds: -1}), control.CodeInvalidParams, control.ReasonInvalid)
	wantReason(t, "pair.start mode", call(alice, "v1.pair.start", PairStartParams{Mode: "bogus"}), control.CodeInvalidParams, control.ReasonInvalid)
	wantReason(t, "peers.add duplicate", call(alice, "v1.peers.add", PeerAddParams{DeviceID: bob.id()}), control.CodeInvalidParams, control.ReasonPeerExists)
	unsupported := filepath.Join(t.TempDir(), "x"+transfer.TempSuffix)
	randomFile(t, unsupported, 10)
	wantReason(t, "send unsupported name", call(alice, "v1.transfer.send", TransferSendParams{Peer: "bob", Path: unsupported}), control.CodeInvalidParams, control.ReasonInvalid)

	// not-found
	for _, m := range []string{"approve", "reject", "cancel"} {
		var p any = TransferIDParams{ID: "doesnotexist"}
		if m == "approve" {
			p = TransferApproveParams{ID: "doesnotexist"}
		}
		wantReason(t, m+" unknown", call(bob, "v1.transfer."+m, p), control.CodeInvalidParams, control.ReasonNotFound)
	}
	wantReason(t, "sources unknown", call(bob, "v1.transfer.sources", TransferSourcesParams{ID: "doesnotexist", AutoSources: true}), control.CodeInvalidParams, control.ReasonNotFound)
	wantReason(t, "send missing path", call(alice, "v1.transfer.send", TransferSendParams{Peer: "bob", Path: filepath.Join(t.TempDir(), "missing")}), control.CodeInvalidParams, control.ReasonNotFound)
	wantReason(t, "pair.cancel unknown", call(alice, "v1.pair.cancel", PairCancelParams{SessionID: "nope"}), control.CodeInvalidParams, control.ReasonNotFound)
	wantReason(t, "disconnect unknown", call(alice, "v1.services.disconnect", DisconnectParams{ID: "127.0.0.1:1"}), control.CodeInvalidParams, control.ReasonNotFound)
	wantReason(t, "unexpose unknown", call(alice, "v1.services.unexpose", ServiceNameParams{Name: "nothing"}), control.CodeInvalidParams, control.ReasonNotFound)
	wantReason(t, "config.get path", call(alice, "v1.config.get", ConfigPathParams{Path: "mesh.nope"}), control.CodeInvalidParams, control.ReasonNotFound)

	// wrong-state: bob rejects, then every further transition is refused.
	f := filepath.Join(t.TempDir(), "x.bin")
	randomFile(t, f, 1000)
	st := alice.send(t, "bob", f)
	bob.waitTransfer(t, st.ID, transfer.StatePending, 10*time.Second)
	if err := call(bob, "v1.transfer.reject", TransferIDParams{ID: st.ID}); err != nil {
		t.Fatal(err)
	}
	alice.waitTransfer(t, st.ID, transfer.StateRejected, 10*time.Second)
	wantReason(t, "reject again", call(bob, "v1.transfer.reject", TransferIDParams{ID: st.ID}), control.CodeConflict, control.ReasonWrongState)
	wantReason(t, "approve rejected", call(bob, "v1.transfer.approve", TransferApproveParams{ID: st.ID}), control.CodeConflict, control.ReasonWrongState)
	wantReason(t, "cancel rejected", call(bob, "v1.transfer.cancel", TransferIDParams{ID: st.ID}), control.CodeConflict, control.ReasonWrongState)
	wantReason(t, "alice cancel rejected", call(alice, "v1.transfer.cancel", TransferIDParams{ID: st.ID}), control.CodeConflict, control.ReasonWrongState)

	// peer-not-connected: a trusted peer that never connects.
	if err := call(alice, "v1.peers.add", PeerAddParams{DeviceID: stranger, Name: "ghost"}); err != nil {
		t.Fatal(err)
	}
	wantReason(t, "ping ghost", call(alice, "v1.peers.ping", PeerParams{DeviceID: stranger}), control.CodeUnavailable, control.ReasonPeerNotConnected)

	// lan-disabled: LAN discovery is off in these daemons.
	wantReason(t, "pair.start code", call(alice, "v1.pair.start", PairStartParams{Mode: "code"}), control.CodeUnavailable, control.ReasonLANDisabled)
	wantReason(t, "pair.accept short code", call(alice, "v1.pair.accept", PairAcceptParams{Code: "1234-ABCD-EFGH"}), control.CodeUnavailable, control.ReasonLANDisabled)

	// Pairing outcomes with an untrusted third daemon.
	dave := startDaemonWith(t, "dave", lb)
	var info pairing.Info
	if err := alice.c.Call(ctx, "v1.pair.start", PairStartParams{Mode: "invite"}, &info); err != nil {
		t.Fatal(err)
	}
	inv, err := pairing.ParseInvite(info.URI)
	if err != nil {
		t.Fatal(err)
	}
	wrong := inv
	wrong.Secret = "ABCDEFGHJKMNPQRSTVWXYZ0123"
	wantReason(t, "wrong secret", call(dave, "v1.pair.accept", PairAcceptParams{Code: wrong.URI()}), control.CodeAuthFailed, control.ReasonWrongCode)
	if len(dave.n.Config().Peers) != 0 {
		t.Error("a failed pairing persisted a peer")
	}
	dead := inv
	dead.Addresses = []string{"tcp://127.0.0.1:1"}
	wantReason(t, "unreachable host", call(dave, "v1.pair.accept", PairAcceptParams{Code: dead.URI()}), control.CodeAuthFailed, control.ReasonHostUnreachable)
	// bob already trusts alice.
	wantReason(t, "already paired", call(bob, "v1.pair.accept", PairAcceptParams{Code: info.URI}), control.CodeConflict, control.ReasonAlreadyPaired)

	// address-in-use / bind-failed
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	port := busy.Addr().(*net.TCPAddr).Port
	listen := "127.0.0.1:" + strconv.Itoa(port)
	wantReason(t, "connect busy port", call(alice, "v1.services.connect", ConnectParams{Peer: "bob", Service: "x", Listen: listen}), control.CodeConflict, control.ReasonAddressInUse)
	wantReason(t, "connect busy port persisted", call(alice, "v1.services.connect", ConnectParams{Peer: "bob", Service: "x", Listen: listen, Persist: true}), control.CodeConflict, control.ReasonAddressInUse)
	var list ServicesList
	if err := alice.c.Call(ctx, "v1.services.list", nil, &list); err != nil {
		t.Fatal(err)
	}
	var persisted *services.ForwardStatus
	for i := range list.Forwards {
		if list.Forwards[i].Persisted {
			persisted = &list.Forwards[i]
		}
	}
	if persisted == nil || persisted.ErrorReason != control.ReasonAddressInUse || persisted.Error == "" {
		t.Fatalf("persisted forward status: %+v", persisted)
	}
	if err := call(alice, "v1.services.disconnect", DisconnectParams{ID: persisted.ID}); err != nil {
		t.Fatalf("disconnect persisted: %v", err)
	}

	// Remote admin: forbidden, admin-change-forbidden, not-admin.
	connected(t, alice, bob)
	alice.setRole(t, bob, config.RoleAdmin)
	wantReason(t, "remote admin grants admin", bob.remote(t, alice, "v1.peer.role", PeerRoleParams{Peer: bob.id().String(), Role: config.RoleAdmin}, nil), control.CodeForbidden, control.ReasonAdminChangeForbidden)
	wantReason(t, "remote chain", bob.remote(t, alice, "v1.peer.call", PeerCallParams{Peer: bob.id().String(), Method: "v1.status"}, nil), control.CodeForbidden, control.ReasonForbidden)
	alice.setRole(t, bob, config.RoleRestricted)
	wantReason(t, "demoted admin", bob.remote(t, alice, "v1.status", nil, nil), control.CodeForbidden, control.ReasonNotAdmin)

	// Every reason this test asserted is catalogued.
	if _, ok := control.ReasonCode(control.ReasonNotAdmin); !ok {
		t.Fatal("catalogue lost not-admin")
	}
}

// TestPairAcceptSaveFailureIsPairingFailed: errors from saving the paired
// peer (here: a name over 64 characters fails config validation) stay -32004
// pairing-failed instead of becoming invalid / peer-exists / not-found.
func TestPairAcceptSaveFailureIsPairingFailed(t *testing.T) {
	ctx := t.Context()
	lb := daemonOpts{loopback: true}
	alice := startDaemonWith(t, "alice", lb)
	dave := startDaemonWith(t, "dave", lb)
	var info pairing.Info
	if err := alice.c.Call(ctx, "v1.pair.start", PairStartParams{Mode: "invite"}, &info); err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("n", 80)
	err := dave.c.Call(ctx, "v1.pair.accept", PairAcceptParams{Code: info.URI, Name: long}, nil)
	wantReason(t, "over-long name", err, control.CodeAuthFailed, control.ReasonPairingFailed)
	if err == nil || !strings.Contains(err.Error(), "longer than 64 characters") {
		t.Errorf("over-long name: error %v does not carry the config validation text", err)
	}

	// The mapping helper itself, for the other save errors.
	for _, e := range []error{config.ErrPeerExists, config.ErrPeerNotFound, errors.Join(&config.FieldError{Path: "peers.0.name", Message: "too long"})} {
		re := pairAcceptErr(e)
		if control.ReasonOf(re) != control.ReasonPairingFailed || rpcCode(re) != control.CodeAuthFailed {
			t.Errorf("pairAcceptErr(%v) = %v", e, re)
		}
	}
	if control.ReasonOf(pairAcceptErr(pairing.ErrWrongCode)) != control.ReasonWrongCode {
		t.Error("wrong code lost its reason")
	}
}
