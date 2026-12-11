// Copyright (C) 2015 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Adapted from syncthing/lib/relay/client (static.go, methods.go) for
// lapis-p2p, 2026: context-based API, no suture service, TLS 1.3 allowed,
// identity-pinned relay certificates via the URL's id parameter.

package relay

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

const (
	messageTimeout = 2 * time.Minute // strelaysrv pings about once a minute
	sessionTimeout = 10 * time.Second
)

// URL is a parsed relay:// address.
type URL struct {
	*url.URL
	ID    identity.DeviceID // empty: the relay's certificate is not checked
	Token string
}

// ParseURL parses relay://host:port/?id=<DeviceID>&token=<token>.
func ParseURL(s string) (URL, error) {
	u, err := url.Parse(s)
	if err != nil {
		return URL{}, err
	}
	if u.Scheme != "relay" {
		return URL{}, fmt.Errorf("relay: unsupported scheme %q", u.Scheme)
	}
	if _, _, err := net.SplitHostPort(u.Host); err != nil {
		return URL{}, fmt.Errorf("relay: %s: %w", s, err)
	}
	r := URL{URL: u, Token: u.Query().Get("token")}
	if id := u.Query().Get("id"); id != "" {
		if r.ID, err = identity.ParseDeviceID(id); err != nil {
			return URL{}, fmt.Errorf("relay: bad id in %s: %w", s, err)
		}
	}
	return r, nil
}

// Public returns the URL to give peers: the token is private, other
// parameters besides id are dropped.
func (u URL) Public() string {
	p := url.URL{Scheme: "relay", Host: u.Host, Path: "/"}
	if !u.ID.IsEmpty() {
		p.RawQuery = url.Values{"id": {u.ID.String()}}.Encode()
	}
	return p.String()
}

func tlsConfig(cert tls.Certificate, u URL) *tls.Config {
	return &tls.Config{
		Certificates:           []tls.Certificate{cert},
		NextProtos:             []string{ProtocolName},
		InsecureSkipVerify:     true, // relays are identified by DeviceID, checked below
		SessionTicketsDisabled: true,
		MinVersion:             tls.VersionTLS12,
		ServerName:             u.Hostname(),
	}
}

// dial connects to the relay's protocol port and validates it.
func dial(ctx context.Context, u URL, cert tls.Certificate) (*tls.Conn, error) {
	var d net.Dialer
	raw, err := d.DialContext(ctx, "tcp", u.Host)
	if err != nil {
		return nil, err
	}
	c := tls.Client(raw, tlsConfig(cert, u))
	if err := c.HandshakeContext(ctx); err != nil {
		raw.Close()
		return nil, err
	}
	cs := c.ConnectionState()
	if cs.NegotiatedProtocol != ProtocolName {
		c.Close()
		return nil, errors.New("relay: protocol negotiation failed")
	}
	if !u.ID.IsEmpty() {
		if len(cs.PeerCertificates) != 1 {
			c.Close()
			return nil, fmt.Errorf("relay: %d certificates presented", len(cs.PeerCertificates))
		}
		if got := identity.NewDeviceID(cs.PeerCertificates[0].Raw); got != u.ID {
			c.Close()
			return nil, fmt.Errorf("relay: id mismatch: expected %s, got %s", u.ID, got)
		}
	}
	return c, nil
}

// Join connects to the relay in permanent mode, making this device reachable
// through it, and calls onInvite for every session invitation until ctx is
// done or the connection fails. onJoined is called once the relay accepted us.
func Join(ctx context.Context, u URL, cert tls.Certificate, onJoined func(), onInvite func(SessionInvitation)) error {
	dctx, cancel := context.WithTimeout(ctx, sessionTimeout)
	c, err := dial(dctx, u, cert)
	cancel()
	if err != nil {
		return err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()

	c.SetDeadline(time.Now().Add(sessionTimeout))
	if err := WriteMessage(c, JoinRelayRequest{Token: u.Token}); err != nil {
		return err
	}
	msg, err := ReadMessage(c)
	if err != nil {
		return err
	}
	switch m := msg.(type) {
	case Response:
		if m.Code != 0 {
			return &ResponseError{m}
		}
	case RelayFull:
		return errors.New("relay: full")
	default:
		return fmt.Errorf("relay: expected a response, got %T", msg)
	}
	if onJoined != nil {
		onJoined()
	}

	for {
		c.SetDeadline(time.Now().Add(messageTimeout))
		msg, err := ReadMessage(c)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		switch m := msg.(type) {
		case Ping:
			if err := WriteMessage(c, Pong{}); err != nil {
				return err
			}
		case SessionInvitation:
			if ip := net.IP(m.Address); len(ip) == 0 || ip.IsUnspecified() {
				m.Address = remoteIP(c)
			}
			onInvite(m)
		case RelayFull:
			return errors.New("relay: full")
		default:
			return fmt.Errorf("relay: unexpected %T", msg)
		}
	}
}

// RequestInvitation asks the relay for a session with target (temporary
// mode). It fails with a *ResponseError (code 1) if target has not joined.
func RequestInvitation(ctx context.Context, u URL, cert tls.Certificate, target identity.DeviceID) (SessionInvitation, error) {
	ctx, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	c, err := dial(ctx, u, cert)
	if err != nil {
		return SessionInvitation{}, err
	}
	defer c.Close()
	if d, ok := ctx.Deadline(); ok {
		c.SetDeadline(d)
	}
	if err := WriteMessage(c, ConnectRequest{ID: target[:]}); err != nil {
		return SessionInvitation{}, err
	}
	msg, err := ReadMessage(c)
	if err != nil {
		return SessionInvitation{}, err
	}
	switch m := msg.(type) {
	case Response:
		return SessionInvitation{}, &ResponseError{m}
	case SessionInvitation:
		if ip := net.IP(m.Address); len(ip) == 0 || ip.IsUnspecified() {
			m.Address = remoteIP(c)
		}
		return m, nil
	default:
		return SessionInvitation{}, fmt.Errorf("relay: unexpected %T", msg)
	}
}

// JoinSession connects to the session in inv and returns the raw byte stream
// once the relay has joined both sides.
func JoinSession(ctx context.Context, inv SessionInvitation) (net.Conn, error) {
	addr := net.JoinHostPort(net.IP(inv.Address).String(), strconv.Itoa(int(inv.Port)))
	ctx, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	c.SetDeadline(time.Now().Add(sessionTimeout))
	if err := WriteMessage(c, JoinSessionRequest{Key: inv.Key}); err != nil {
		c.Close()
		return nil, err
	}
	msg, err := ReadMessage(c)
	if err != nil {
		c.Close()
		return nil, err
	}
	c.SetDeadline(time.Time{})
	if m, ok := msg.(Response); !ok || m.Code != 0 {
		c.Close()
		if ok {
			return nil, &ResponseError{m}
		}
		return nil, fmt.Errorf("relay: expected a response, got %T", msg)
	}
	return c, nil
}

func remoteIP(c net.Conn) []byte {
	if ta, ok := c.RemoteAddr().(*net.TCPAddr); ok {
		if v4 := ta.IP.To4(); v4 != nil {
			return v4
		}
		return ta.IP
	}
	return nil
}
