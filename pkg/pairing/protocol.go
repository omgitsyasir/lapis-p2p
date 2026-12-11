// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package pairing

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/schollz/pake/v3"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Handshake over the control stream of a fresh, not-yet-trusted connection
// (TLS has already authenticated both DeviceIDs, but neither trusts the
// other). The acceptor is the dialer.
//
//	acceptor → host  pair.hello   {v, mode, session, pake: X}
//	host → acceptor  pair.pake    {pake: Y}            (or pair.error)
//	acceptor → host  pair.confirm {mac: MAC_acceptor}
//	host → acceptor  pair.confirm {mac: MAC_host}      (or pair.error "wrong code")
//
// The PAKE (github.com/schollz/pake/v3, P-256) binds both DeviceIDs into its
// key. The MACs additionally bind the key to this TLS session through an RFC
// 9266-style exporter, so a machine-in-the-middle that terminates TLS
// separately towards each side (and therefore holds different exporter
// values) cannot produce a valid confirmation even if it relays PAKE
// messages. The host verifies the acceptor's MAC before revealing its own.
const (
	msgHello   = "pair.hello"
	msgPake    = "pair.pake"
	msgConfirm = "pair.confirm"
	msgError   = "pair.error"

	exporterLabel = "EXPORTER-lapis-p2p pair v1"
	pakeCurve     = "p256"
	protoVersion  = 1
)

// ErrWrongCode means the other side used a different code or secret (or
// someone in between tried to interfere).
var ErrWrongCode = errors.New("pairing: wrong code")

type helloData struct {
	V       int    `json:"v"`
	Mode    string `json:"mode"`
	Session string `json:"session"`
	Pake    []byte `json:"pake"`
}

type pakeData struct {
	Pake []byte `json:"pake"`
}

type confirmData struct {
	MAC []byte `json:"mac"`
}

type errorData struct {
	Reason string `json:"reason"`
	Wrong  bool   `json:"wrongCode,omitempty"`
}

func transcript(c *transport.Conn, mode, session string, acceptor, host identity.DeviceID) ([]byte, error) {
	ekm, err := c.ExportKeyingMaterial(exporterLabel, nil, 32)
	if err != nil {
		return nil, fmt.Errorf("pairing: channel binding: %w", err)
	}
	var t []byte
	for _, f := range [][]byte{[]byte("lapis-p2p pair transcript v1"), []byte(mode), []byte(session), acceptor[:], host[:], ekm} {
		t = binary.BigEndian.AppendUint32(t, uint32(len(f)))
		t = append(t, f...)
	}
	return t, nil
}

func confirmMAC(key []byte, role string, transcript []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte("lapis-p2p pair confirm v1|" + role + "|"))
	m.Write(transcript)
	return m.Sum(nil)
}

// receive reads the next control message, closing c if ctx ends first.
func receive(ctx context.Context, c *transport.Conn) (transport.Message, error) {
	stop := context.AfterFunc(ctx, func() { c.Close("pairing timed out") })
	defer stop()
	msg, err := c.Control().Receive()
	if err != nil && ctx.Err() != nil {
		return msg, ctx.Err()
	}
	return msg, err
}

func expect(ctx context.Context, c *transport.Conn, typ string, v any) error {
	msg, err := receive(ctx, c)
	if err != nil {
		return err
	}
	if msg.Type == msgError {
		var e errorData
		json.Unmarshal(msg.Data, &e)
		if e.Wrong {
			return ErrWrongCode
		}
		return fmt.Errorf("pairing: refused by the other device: %s", e.Reason)
	}
	if msg.Type != typ {
		return fmt.Errorf("pairing: expected %s, got %s", typ, msg.Type)
	}
	return json.Unmarshal(msg.Data, v)
}

func sendError(c *transport.Conn, reason string, wrong bool) {
	c.Control().SendData(msgError, 0, errorData{Reason: reason, Wrong: wrong})
}

// runAcceptor runs the acceptor (dialer) side.
func runAcceptor(ctx context.Context, c *transport.Conn, self identity.DeviceID, mode, session string, pw []byte) error {
	host := c.RemoteID()
	p, err := pake.InitCurveWithIdentities(pw, 0, pakeCurve, self[:], host[:])
	if err != nil {
		return err
	}
	if err := c.Control().SendData(msgHello, 0, helloData{V: protoVersion, Mode: mode, Session: session, Pake: p.Bytes()}); err != nil {
		return err
	}
	var pd pakeData
	if err := expect(ctx, c, msgPake, &pd); err != nil {
		return err
	}
	if err := p.Update(pd.Pake); err != nil {
		return fmt.Errorf("pairing: %w", err)
	}
	key, err := p.SessionKey()
	if err != nil {
		return err
	}
	tr, err := transcript(c, mode, session, self, host)
	if err != nil {
		return err
	}
	if err := c.Control().SendData(msgConfirm, 0, confirmData{MAC: confirmMAC(key, "acceptor", tr)}); err != nil {
		return err
	}
	var cd confirmData
	if err := expect(ctx, c, msgConfirm, &cd); err != nil {
		return err
	}
	if !hmac.Equal(cd.MAC, confirmMAC(key, "host", tr)) {
		return ErrWrongCode
	}
	return nil
}

// hostSession resolves an incoming hello to a session's password. It must
// return ok=false for unknown or expired sessions.
type hostSession func(mode, session string) (pw []byte, ok bool)

// runHost runs the host (listener) side. It returns the mode and session the
// acceptor asked for, even on failure. wrong, if set, runs when the acceptor
// proved the wrong code, *before* pair.error is sent: an acceptor that
// retries as soon as it reads the error must find the failure already
// counted and the session free again.
func runHost(ctx context.Context, c *transport.Conn, self identity.DeviceID, lookup hostSession, wrong func()) (mode, session string, err error) {
	var h helloData
	if err := expect(ctx, c, msgHello, &h); err != nil {
		return "", "", err
	}
	if h.V != protoVersion {
		sendError(c, "unsupported pairing version", false)
		return h.Mode, h.Session, fmt.Errorf("pairing: unsupported version %d", h.V)
	}
	pw, ok := lookup(h.Mode, h.Session)
	if !ok {
		sendError(c, "no such pairing session (expired, or a different code)", true)
		return h.Mode, h.Session, ErrWrongCode
	}
	acceptor := c.RemoteID()
	p, err := pake.InitCurveWithIdentities(pw, 1, pakeCurve, acceptor[:], self[:])
	if err != nil {
		return h.Mode, h.Session, err
	}
	if err := p.Update(h.Pake); err != nil {
		sendError(c, "bad PAKE message", false)
		return h.Mode, h.Session, fmt.Errorf("pairing: %w", err)
	}
	if err := c.Control().SendData(msgPake, 0, pakeData{Pake: p.Bytes()}); err != nil {
		return h.Mode, h.Session, err
	}
	key, err := p.SessionKey()
	if err != nil {
		return h.Mode, h.Session, err
	}
	tr, err := transcript(c, h.Mode, h.Session, acceptor, self)
	if err != nil {
		return h.Mode, h.Session, err
	}
	var cd confirmData
	if err := expect(ctx, c, msgConfirm, &cd); err != nil {
		return h.Mode, h.Session, err
	}
	if !hmac.Equal(cd.MAC, confirmMAC(key, "acceptor", tr)) {
		if wrong != nil {
			wrong()
		}
		sendError(c, "wrong code", true)
		return h.Mode, h.Session, ErrWrongCode
	}
	if err := c.Control().SendData(msgConfirm, 0, confirmData{MAC: confirmMAC(key, "host", tr)}); err != nil {
		return h.Mode, h.Session, err
	}
	return h.Mode, h.Session, nil
}
