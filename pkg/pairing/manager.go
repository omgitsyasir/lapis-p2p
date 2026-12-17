// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package pairing establishes mutual trust between two devices that do not
// know each other's DeviceID yet, using a short code (LAN) or an invite URI
// (anywhere), a PAKE (github.com/schollz/pake/v3) and TLS channel binding.
// On success both sides add each other to their peer list.
package pairing

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/errtag"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Modes.
const (
	ModeCode   = "code"
	ModeInvite = "invite"
)

// Errors callers branch on.
var (
	ErrNoLAN         = errors.New("pairing: LAN discovery is disabled; use an invite instead")
	ErrNotFound      = errors.New("pairing: no device with this code was found on the LAN")
	ErrUnknown       = errors.New("pairing: no such session")
	ErrNoAddresses   = errors.New("pairing: this device has no reachable addresses for an invite")
	ErrInvalidCode   = errors.New("pairing: invalid code or invite")
	ErrAlreadyPaired = errors.New("pairing: already paired with this device")
	ErrInvalidMode   = errors.New("pairing: unknown mode")
	ErrSessionOpen   = errors.New("pairing: a code session is already open")
	ErrUnreachable   = errors.New("pairing: host not reachable")
)

func invalidCode(err error) error {
	return fmt.Errorf("%w: %s", ErrInvalidCode, strings.TrimPrefix(err.Error(), "pairing: "))
}

// Candidate is a device that may be hosting a session.
type Candidate struct {
	DeviceID  identity.DeviceID
	Addresses []string
}

// Options configures a Manager.
type Options struct {
	Self identity.DeviceID
	// Dial opens a pinned connection; the manager marks the target as
	// allowed (AllowDial) for the duration of the call.
	Dial func(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error)
	// LAN pairing: advertise a room tag ("" stops) and find hosts by tag.
	// Both nil when LAN discovery is disabled.
	Advertise func(tag string)
	FindLAN   func(tag string) []Candidate
	// Addresses returns this device's addresses for invites.
	Addresses func() []string
	// Name is this device's name, put into invites.
	Name func() string
	// IsTrusted reports existing peers; accepting an invite from one fails
	// with ErrAlreadyPaired instead of opening a second connection. Optional.
	IsTrusted func(identity.DeviceID) bool
	// Paired persists the new peer and takes over the connection. If it
	// fails, pairing fails and the connection is closed.
	Paired func(peer config.PeerConfig, c *transport.Conn) error
	Bus    *events.Bus
	Logger *slog.Logger

	MaxFailures      int           // per session, default 3
	HandshakeTimeout time.Duration // default 30s
	FindTimeout      time.Duration // LAN search, default 15s
}

// Info describes an open session.
type Info struct {
	SessionID string    `json:"sessionId"`
	Mode      string    `json:"mode" enum:"code,invite"`
	Code      string    `json:"code,omitempty" desc:"Short code to type on the other device (mode code)."`
	URI       string    `json:"uri,omitempty" desc:"lapis://pair invite to send to the other device (mode invite)."`
	ExpiresAt time.Time `json:"expiresAt"`
}

type session struct {
	info     Info
	tag      string // code: LAN room tag; invite: invite session id
	pw       []byte
	failures int
	busy     bool
	timer    *time.Timer
}

// Manager owns pairing sessions on the host side and runs the acceptor side.
type Manager struct {
	opts Options

	mu       sync.Mutex
	sessions map[string]*session // by SessionID
	dialing  map[identity.DeviceID]int
}

// New returns a pairing manager.
func New(opts Options) *Manager {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Bus == nil {
		opts.Bus = events.NewBus()
	}
	if opts.Name == nil {
		opts.Name = func() string { return "" }
	}
	if opts.IsTrusted == nil {
		opts.IsTrusted = func(identity.DeviceID) bool { return false }
	}
	opts.MaxFailures = cmp.Or(opts.MaxFailures, 3)
	opts.HandshakeTimeout = cmp.Or(opts.HandshakeTimeout, 30*time.Second)
	opts.FindTimeout = cmp.Or(opts.FindTimeout, 15*time.Second)
	return &Manager{opts: opts, sessions: map[string]*session{}, dialing: map[identity.DeviceID]int{}}
}

// Start opens a session of the given mode for ttl.
func (m *Manager) Start(mode string, ttl time.Duration) (Info, error) {
	return m.StartLimited(mode, ttl, 0)
}

// StartLimited is Start with a longest allowed invite URI in bytes (0: no
// limit). Addresses are dropped by priority until it fits; if none fits, no
// session is opened and the error is an *InviteTooLargeError. Code mode
// ignores maxBytes.
func (m *Manager) StartLimited(mode string, ttl time.Duration, maxBytes int) (Info, error) {
	ttl = cmp.Or(ttl, 10*time.Minute)
	s := &session{info: Info{SessionID: randomToken(10), Mode: mode, ExpiresAt: time.Now().Add(ttl).UTC().Truncate(time.Second)}}
	switch mode {
	case ModeCode:
		if m.opts.Advertise == nil {
			return Info{}, ErrNoLAN
		}
		code := NewCode()
		s.info.Code, s.tag, s.pw = code.String(), code.RoomTag(), code.password()
	case ModeInvite:
		addrs := m.opts.Addresses()
		if len(addrs) == 0 {
			return Info{}, ErrNoAddresses
		}
		inv := Invite{DeviceID: m.opts.Self, SessionID: s.info.SessionID, Secret: randomToken(inviteSecret), Name: m.opts.Name(), Addresses: addrs}
		inv, err := fitInvite(inv, maxBytes)
		if err != nil {
			return Info{}, err
		}
		s.info.URI, s.tag, s.pw = inv.URI(), inv.SessionID, inv.password()
	default:
		return Info{}, errtag.Tag(fmt.Errorf("pairing: unknown mode %q", mode), ErrInvalidMode)
	}
	m.mu.Lock()
	if mode == ModeCode {
		for _, o := range m.sessions {
			if o.info.Mode == ModeCode {
				m.mu.Unlock()
				return Info{}, errtag.Tag(errors.New("pairing: a code session is already open; cancel it first"), ErrSessionOpen)
			}
		}
	}
	m.sessions[s.info.SessionID] = s
	s.timer = time.AfterFunc(ttl, func() { m.end(s.info.SessionID, "expired") })
	m.mu.Unlock()
	if mode == ModeCode {
		m.opts.Advertise(s.tag)
	}
	m.opts.Logger.Info("pairing session started", "session", s.info.SessionID, "mode", mode, "expires", s.info.ExpiresAt)
	m.opts.Bus.Publish(events.PairStarted, events.PairStartedData{SessionID: s.info.SessionID, Mode: mode, ExpiresAt: s.info.ExpiresAt.Format(time.RFC3339)})
	return s.info, nil
}

// Cancel ends a session.
func (m *Manager) Cancel(id string) error {
	if !m.end(id, "cancelled") {
		return ErrUnknown
	}
	return nil
}

// end removes a session; a non-empty failure reason publishes pair.failed.
func (m *Manager) end(id, failure string) bool {
	m.mu.Lock()
	s, ok := m.sessions[id]
	if ok {
		delete(m.sessions, id)
		s.timer.Stop()
	}
	m.mu.Unlock()
	if !ok {
		return false
	}
	if s.info.Mode == ModeCode && m.opts.Advertise != nil {
		m.opts.Advertise("")
	}
	if failure != "" {
		m.opts.Logger.Info("pairing session ended", "session", id, "reason", failure)
		m.opts.Bus.Publish(events.PairFailed, events.PairFailedData{SessionID: id, Mode: s.info.Mode, Role: "host", Reason: failure, Final: true})
	}
	return true
}

// Sessions lists open sessions.
func (m *Manager) Sessions() []Info {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Info, 0, len(m.sessions))
	for _, s := range m.sessions {
		out = append(out, s.info)
	}
	slices.SortFunc(out, func(a, b Info) int { return a.ExpiresAt.Compare(b.ExpiresAt) })
	return out
}

// AllowInbound reports whether an untrusted device may complete a TLS
// handshake with us: only while a session is open, and the connection is
// then only usable for pairing (see HandleInbound).
func (m *Manager) AllowInbound() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sessions) > 0
}

// AllowDial reports whether we are dialing id to pair with it.
func (m *Manager) AllowDial(id identity.DeviceID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.dialing[id] > 0
}

// HandleInbound runs the host side on an untrusted inbound connection. The
// connection is closed unless pairing succeeds and Paired takes it over.
func (m *Manager) HandleInbound(c *transport.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), m.opts.HandshakeTimeout)
	defer cancel()
	var active *session
	release := func() {
		if active != nil {
			m.mu.Lock()
			active.busy = false
			m.mu.Unlock()
		}
	}
	defer release()
	lookup := func(mode, tag string) ([]byte, bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		for _, s := range m.sessions {
			if s.info.Mode == mode && s.tag == tag && !s.busy {
				s.busy, active = true, s
				return s.pw, true
			}
		}
		return nil, false
	}
	attemptFailed := func(info Info, err error) {
		m.opts.Logger.Info("pairing attempt failed", "session", info.SessionID, "device", c.RemoteID(), "err", err)
		m.opts.Bus.Publish(events.PairFailed, events.PairFailedData{SessionID: info.SessionID, DeviceID: c.RemoteID().String(), Mode: info.Mode, Role: "host", Reason: err.Error()})
	}
	// wrong counts a wrong code and frees the session before the acceptor
	// is told (see runHost), so a quick retry never finds it still busy.
	counted := false
	wrong := func() {
		sess, info := active, active.info
		m.mu.Lock()
		sess.failures++
		sess.busy = false
		over := sess.failures >= m.opts.MaxFailures
		m.mu.Unlock()
		active, counted = nil, true
		attemptFailed(info, ErrWrongCode)
		if over {
			m.end(info.SessionID, fmt.Sprintf("too many failed attempts (%d)", m.opts.MaxFailures))
		}
	}
	_, _, err := runHost(ctx, c, m.opts.Self, lookup, wrong)
	if counted {
		linger(c)
		c.Close("pairing failed")
		return
	}
	if active == nil {
		linger(c)
		c.Close("no matching pairing session")
		return
	}
	info := active.info
	if err != nil {
		release()
		active = nil
		attemptFailed(info, err)
		linger(c)
		c.Close("pairing failed")
		return
	}
	peer := config.PeerConfig{DeviceID: c.RemoteID(), Name: c.Hello().DeviceName, Addresses: []string{"dynamic"}}
	if err := m.opts.Paired(peer, c); err != nil {
		c.Close("pairing could not be saved")
		m.opts.Bus.Publish(events.PairFailed, events.PairFailedData{SessionID: info.SessionID, DeviceID: peer.DeviceID.String(), Mode: info.Mode, Role: "host", Reason: err.Error()})
		return
	}
	m.end(info.SessionID, "") // sessions are single-use
	m.opts.Logger.Info("paired", "device", peer.DeviceID, "name", peer.Name, "mode", info.Mode)
	m.opts.Bus.Publish(events.PairSucceeded, events.PairSucceededData{SessionID: info.SessionID, DeviceID: peer.DeviceID.String(), Name: peer.Name, Mode: info.Mode, Role: "host"})
}

// linger gives the other side time to read our pair.error before the
// connection closes (closing a QUIC connection discards unread stream
// data); the acceptor closes as soon as it has read it.
func linger(c *transport.Conn) {
	select {
	case <-c.Done():
	case <-time.After(2 * time.Second):
	}
}

// Accept pairs with the device that issued codeOrURI and returns the new
// peer. name overrides the name the other device announces.
func (m *Manager) Accept(ctx context.Context, codeOrURI, name string) (config.PeerConfig, error) {
	var mode, tag string
	var pw []byte
	var cands []Candidate
	if strings.HasPrefix(strings.TrimSpace(codeOrURI), "lapis:") {
		inv, err := ParseInvite(codeOrURI)
		if err != nil {
			return config.PeerConfig{}, invalidCode(err)
		}
		if inv.DeviceID == m.opts.Self {
			return config.PeerConfig{}, fmt.Errorf("%w: it was created by this device", ErrInvalidCode)
		}
		if m.opts.IsTrusted(inv.DeviceID) {
			return config.PeerConfig{}, fmt.Errorf("%w (%s)", ErrAlreadyPaired, inv.DeviceID.Short())
		}
		mode, tag, pw = ModeInvite, inv.SessionID, inv.password()
		cands = []Candidate{{DeviceID: inv.DeviceID, Addresses: inv.Addresses}}
		if name == "" {
			name = inv.Name
		}
	} else {
		code, err := ParseCode(codeOrURI)
		if err != nil {
			return config.PeerConfig{}, invalidCode(err)
		}
		if m.opts.FindLAN == nil {
			return config.PeerConfig{}, ErrNoLAN
		}
		mode, tag, pw = ModeCode, code.RoomTag(), code.password()
		cands, err = m.findLAN(ctx, tag)
		if err != nil {
			return config.PeerConfig{}, m.acceptFailed(mode, identity.DeviceID{}, err)
		}
	}

	var lastErr error = ErrNotFound
	for _, cand := range cands {
		peer, err := m.acceptOne(ctx, cand, mode, tag, pw, name)
		if err == nil {
			return peer, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			break
		}
	}
	var id identity.DeviceID
	if len(cands) == 1 {
		id = cands[0].DeviceID
	}
	return config.PeerConfig{}, m.acceptFailed(mode, id, lastErr)
}

func (m *Manager) acceptFailed(mode string, id identity.DeviceID, err error) error {
	d := events.PairFailedData{Mode: mode, Role: "acceptor", Reason: err.Error(), Final: true}
	if !id.IsEmpty() {
		d.DeviceID = id.String()
	}
	m.opts.Bus.Publish(events.PairFailed, d)
	return err
}

// findLAN polls LAN discovery for hosts advertising tag.
func (m *Manager) findLAN(ctx context.Context, tag string) ([]Candidate, error) {
	ctx, cancel := context.WithTimeout(ctx, m.opts.FindTimeout)
	defer cancel()
	for {
		var out []Candidate
		for _, c := range m.opts.FindLAN(tag) {
			if c.DeviceID != m.opts.Self && !m.opts.IsTrusted(c.DeviceID) {
				out = append(out, c)
			}
		}
		if len(out) > 0 {
			return out, nil
		}
		select {
		case <-ctx.Done():
			return nil, ErrNotFound
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (m *Manager) acceptOne(ctx context.Context, cand Candidate, mode, tag string, pw []byte, name string) (config.PeerConfig, error) {
	m.mu.Lock()
	m.dialing[cand.DeviceID]++
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		if m.dialing[cand.DeviceID]--; m.dialing[cand.DeviceID] <= 0 {
			delete(m.dialing, cand.DeviceID)
		}
		m.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(ctx, m.opts.HandshakeTimeout)
	defer cancel()

	var c *transport.Conn
	var errs []string
	for _, addr := range sortAddrs(cand.Addresses) {
		var err error
		if c, err = m.opts.Dial(ctx, addr, cand.DeviceID); err == nil {
			break
		}
		errs = append(errs, err.Error())
	}
	if c == nil {
		return config.PeerConfig{}, errtag.Tag(fmt.Errorf("pairing: could not reach %s: %s", cand.DeviceID.Short(), strings.Join(errs, "; ")), ErrUnreachable)
	}
	if err := runAcceptor(ctx, c, m.opts.Self, mode, tag, pw); err != nil {
		c.Close("pairing failed")
		return config.PeerConfig{}, err
	}
	peer := config.PeerConfig{DeviceID: cand.DeviceID, Name: cmp.Or(name, c.Hello().DeviceName), Addresses: mergeAddrs(cand.Addresses)}
	if err := m.opts.Paired(peer, c); err != nil {
		c.Close("pairing could not be saved")
		return config.PeerConfig{}, err
	}
	m.opts.Logger.Info("paired", "device", peer.DeviceID, "name", peer.Name, "mode", mode)
	m.opts.Bus.Publish(events.PairSucceeded, events.PairSucceededData{DeviceID: peer.DeviceID.String(), Name: peer.Name, Mode: mode, Role: "acceptor"})
	return peer, nil
}

// mergeAddrs keeps discovery dynamic and remembers the addresses that
// worked for pairing as static fallbacks.
func mergeAddrs(addrs []string) []string {
	out := []string{"dynamic"}
	for _, a := range addrs {
		if !slices.Contains(out, a) {
			out = append(out, a)
		}
	}
	return out
}

func sortAddrs(addrs []string) []string {
	rank := func(a string) int {
		switch {
		case strings.HasPrefix(a, "quic://"):
			return 0
		case strings.HasPrefix(a, "tcp://"):
			return 1
		default:
			return 2
		}
	}
	out := slices.Clone(addrs)
	slices.SortStableFunc(out, func(a, b string) int { return cmp.Compare(rank(a), rank(b)) })
	return out
}
