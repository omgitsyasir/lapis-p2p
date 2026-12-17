// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package pairing

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"net/netip"
	"net/url"
	"strings"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Short codes look like "4821-K7QM-9TZD": a 4-digit room number that only
// helps the two devices find each other on the LAN (it is broadcast, as a
// hash), and 8 Crockford base32 characters (40 bits) that never leave the
// devices except as PAKE input. An attacker gets at most MaxFailures online
// guesses per session, so 40 bits is far beyond reach.
const (
	roomDigits   = 4
	secretChars  = 8
	inviteSecret = 26 // base32 characters, 130 bits
)

var crockford = base32.NewEncoding("0123456789ABCDEFGHJKMNPQRSTVWXYZ").WithPadding(base32.NoPadding)

// Code is a LAN pairing code.
type Code struct {
	Room   string // 4 digits
	Secret string // 8 Crockford base32 characters
}

// NewCode returns a random code.
func NewCode() Code {
	n, _ := rand.Int(rand.Reader, big.NewInt(10000))
	b := make([]byte, 5)
	rand.Read(b)
	return Code{Room: fmt.Sprintf("%04d", n.Int64()), Secret: crockford.EncodeToString(b)[:secretChars]}
}

func (c Code) String() string {
	return c.Room + "-" + c.Secret[:4] + "-" + c.Secret[4:]
}

// ParseCode accepts codes as people type them: any case, spaces or dashes
// anywhere, and the Crockford substitutions O→0, I/L→1.
func ParseCode(s string) (Code, error) {
	norm := strings.NewReplacer("-", "", " ", "", "O", "0", "I", "1", "L", "1").Replace(strings.ToUpper(strings.TrimSpace(s)))
	if len(norm) != roomDigits+secretChars {
		return Code{}, fmt.Errorf("pairing: a code has %d characters (like 4821-K7QM-9TZD)", roomDigits+secretChars)
	}
	c := Code{Room: norm[:roomDigits], Secret: norm[roomDigits:]}
	for _, r := range c.Room {
		if r < '0' || r > '9' {
			return Code{}, errors.New("pairing: a code starts with 4 digits")
		}
	}
	if _, err := crockford.DecodeString(c.Secret); err != nil {
		return Code{}, errors.New("pairing: invalid characters in code")
	}
	return c, nil
}

// RoomTag is what the hosting device advertises on the LAN for this code.
func (c Code) RoomTag() string {
	h := sha256.Sum256([]byte("lapis-p2p pair room v1|" + c.Room))
	return hex.EncodeToString(h[:8])
}

// password is the PAKE input for a code.
func (c Code) password() []byte { return passwordFor("code", c.Room+c.Secret) }

func passwordFor(mode, secret string) []byte {
	// pake/v3 uses the password bytes as a curve scalar: hash to a fixed,
	// domain-separated 32 bytes instead of passing typed text.
	h := sha256.Sum256([]byte("lapis-p2p pair password v1|" + mode + "|" + secret))
	return h[:]
}

// Invite is an offline pairing invitation, shared as a lapis:// URI (text or
// QR). It names the host device, so the acceptor pins it in TLS, and
// carries a one-time high-entropy secret.
type Invite struct {
	DeviceID  identity.DeviceID
	SessionID string
	Secret    string
	Name      string
	Addresses []string
}

// URI encodes the invite as lapis://pair?v=1&id=…&k=…&s=…[&n=…][&a=…].
func (i Invite) URI() string {
	q := url.Values{"v": {"1"}, "id": {i.DeviceID.String()}, "k": {i.SessionID}, "s": {i.Secret}}
	if i.Name != "" {
		q.Set("n", i.Name)
	}
	for _, a := range i.Addresses {
		q.Add("a", a)
	}
	return (&url.URL{Scheme: "lapis", Host: "pair", RawQuery: q.Encode()}).String()
}

// ParseInvite decodes an invite URI.
func ParseInvite(s string) (Invite, error) {
	u, err := url.Parse(strings.TrimSpace(s))
	if err != nil || u.Scheme != "lapis" || u.Host != "pair" {
		return Invite{}, errors.New("pairing: not a lapis://pair invite")
	}
	q := u.Query()
	if q.Get("v") != "1" {
		return Invite{}, fmt.Errorf("pairing: unsupported invite version %q", q.Get("v"))
	}
	id, err := identity.ParseDeviceID(q.Get("id"))
	if err != nil {
		return Invite{}, fmt.Errorf("pairing: invite device id: %w", err)
	}
	inv := Invite{DeviceID: id, SessionID: q.Get("k"), Secret: q.Get("s"), Name: q.Get("n"), Addresses: q["a"]}
	if len(inv.Secret) != inviteSecret || inv.SessionID == "" {
		return Invite{}, errors.New("pairing: malformed invite")
	}
	if len(inv.Addresses) == 0 {
		return Invite{}, errors.New("pairing: invite has no addresses")
	}
	return inv, nil
}

// ErrInviteTooLarge matches an InviteTooLargeError.
var ErrInviteTooLarge = errors.New("pairing: the invite does not fit the size limit")

// InviteTooLargeError says that not even one address fits into the limit.
type InviteTooLargeError struct {
	MaxBytes int // the limit asked for
	MinBytes int // the smallest limit that would work
}

func (e *InviteTooLargeError) Error() string {
	return fmt.Sprintf("%v: %d bytes allowed, at least %d needed", ErrInviteTooLarge, e.MaxBytes, e.MinBytes)
}

// Is reports that the error is ErrInviteTooLarge.
func (e *InviteTooLargeError) Is(target error) bool { return target == ErrInviteTooLarge }

// fitInvite shortens inv until its URI has at most maxBytes (0 or less: no
// limit). Only addresses and the name are dropped, never the device ID, the
// session or the secret. Addresses are picked by priority (see addressClass),
// one of every class before a second of any; the name goes only if no address
// fits with it. The kept addresses stay in their original order.
func fitInvite(inv Invite, maxBytes int) (Invite, error) {
	if maxBytes <= 0 || len(inv.URI()) <= maxBytes {
		return inv, nil
	}
	var classes [addressClasses][]int
	for i, a := range inv.Addresses {
		c := addressClass(a)
		classes[c] = append(classes[c], i)
	}
	var priority []int
	for k := 0; len(priority) < len(inv.Addresses); k++ {
		for _, c := range classes {
			if k < len(c) {
				priority = append(priority, c[k])
			}
		}
	}
	for _, name := range []string{inv.Name, ""} {
		out, found := inv, false
		out.Name = name
		keep := make([]bool, len(inv.Addresses))
		kept := func() []string {
			var s []string
			for i, a := range inv.Addresses {
				if keep[i] {
					s = append(s, a)
				}
			}
			return s
		}
		for _, i := range priority {
			keep[i] = true
			out.Addresses = kept()
			if len(out.URI()) > maxBytes {
				keep[i] = false
			} else {
				found = true
			}
		}
		if found {
			out.Addresses = kept()
			return out, nil
		}
	}
	smallest := inv
	smallest.Name = ""
	minBytes := 0
	for _, a := range inv.Addresses {
		smallest.Addresses = []string{a}
		if n := len(smallest.URI()); minBytes == 0 || n < minBytes {
			minBytes = n
		}
	}
	return Invite{}, &InviteTooLargeError{MaxBytes: maxBytes, MinBytes: minBytes}
}

// addressClasses is the number of classes of addressClass.
const addressClasses = 9

var cgnat = netip.MustParsePrefix("100.64.0.0/10")

// addressClass ranks an invite address, lowest first: relay; QUIC to a public
// IPv4, private IPv4 or public IPv6 address; the same for TCP; then other QUIC
// and other TCP (ULA, CGNAT, link-local, loopback, host names, anything else).
func addressClass(a string) int {
	u, err := url.Parse(a)
	if err != nil {
		return 8
	}
	base, other := 1, 7
	switch u.Scheme {
	case transport.SchemeRelay:
		return 0
	case "quic":
	case "tcp":
		base, other = 4, 8
	default:
		return 8
	}
	ip, err := netip.ParseAddr(u.Hostname())
	if err != nil {
		return other
	}
	ip = ip.Unmap()
	switch {
	case !ip.IsGlobalUnicast() || cgnat.Contains(ip):
		return other
	case ip.Is4() && ip.IsPrivate():
		return base + 1
	case ip.Is4():
		return base
	case ip.IsPrivate():
		return other
	}
	return base + 2
}

func (i Invite) password() []byte { return passwordFor("invite", i.Secret) }

func randomToken(chars int) string {
	b := make([]byte, (chars*5+7)/8)
	rand.Read(b)
	return crockford.EncodeToString(b)[:chars]
}
