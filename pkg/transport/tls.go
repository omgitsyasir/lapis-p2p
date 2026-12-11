// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/version"
)

// ALPN is the only application protocol lapis-p2p speaks. A peer offering
// anything else (Syncthing's "bep/1.0", HTTP, ...) fails the handshake.
const ALPN = version.ALPN

// ErrWrongDevice means the peer's certificate does not hash to the DeviceID
// we dialed.
var ErrWrongDevice = errors.New("transport: peer presented a different device ID")

// tlsConfig builds a TLS 1.3 config that authenticates peers purely by
// certificate pinning: the SHA-256 of the peer's certificate is its DeviceID,
// and authorize decides whether that DeviceID may connect. CA chains and
// hostnames are not used.
//
// expect, if non-empty, is the DeviceID we dialed. Session tickets are disabled
// so a resumed session can never skip authorize (a peer removed from the trust
// list must not get back in by resuming).
func tlsConfig(id *identity.Identity, expect identity.DeviceID, inbound bool, authorize Authorizer, reject func(identity.DeviceID, string)) *tls.Config {
	verify := func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) != 1 {
			return fmt.Errorf("transport: expected exactly one peer certificate, got %d", len(rawCerts))
		}
		peerID := identity.NewDeviceID(rawCerts[0])
		cert, err := x509.ParseCertificate(rawCerts[0])
		if err != nil {
			return fmt.Errorf("transport: parse peer certificate: %w", err)
		}
		if _, ok := cert.PublicKey.(ed25519.PublicKey); !ok {
			reject(peerID, "certificate key is not Ed25519")
			return errors.New("transport: peer certificate key is not Ed25519")
		}
		if peerID == id.DeviceID() {
			reject(peerID, "connection to self")
			return errors.New("transport: refusing to connect to self")
		}
		if !expect.IsEmpty() && peerID != expect {
			reject(peerID, "device ID mismatch")
			return fmt.Errorf("%w: want %s, got %s", ErrWrongDevice, expect.Short(), peerID.Short())
		}
		if err := authorize(peerID, inbound); err != nil {
			reject(peerID, err.Error())
			return err
		}
		return nil
	}
	return &tls.Config{
		Certificates:           []tls.Certificate{id.TLSCertificate()},
		NextProtos:             []string{ALPN},
		MinVersion:             tls.VersionTLS13,
		ClientAuth:             tls.RequireAnyClientCert,
		InsecureSkipVerify:     true, // identity is checked by verify (DeviceID pinning), not by CA chains
		VerifyPeerCertificate:  verify,
		SessionTicketsDisabled: true,
	}
}

// peerDeviceID returns the DeviceID of a completed handshake and checks ALPN.
func peerDeviceID(cs tls.ConnectionState) (identity.DeviceID, error) {
	if cs.NegotiatedProtocol != ALPN {
		return identity.DeviceID{}, fmt.Errorf("transport: peer did not negotiate ALPN %q (got %q)", ALPN, cs.NegotiatedProtocol)
	}
	if len(cs.PeerCertificates) != 1 {
		return identity.DeviceID{}, errors.New("transport: no peer certificate")
	}
	return identity.NewDeviceID(cs.PeerCertificates[0].Raw), nil
}
