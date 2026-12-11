// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package identity

import (
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/sha256"
	"fmt"
	"regexp"
)

// Key derivation:
//
//	HKDF-SHA256(ikm = Ed25519 seed, salt = "lapis-p2p", info = "lapis-p2p/<purpose>/v1")
//
// The identity key is never reused directly in another protocol, and the
// Ed25519→X25519 birational map is deliberately not used. Derived public keys
// must be sent to peers over the mTLS-authenticated session; peers never
// compute them from the certificate.

const deriveSalt = "lapis-p2p"

// Well-known derivation purposes.
const (
	PurposeWireGuard = "wireguard"
)

var purposeRE = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{0,62}$`)

// DeriveKey derives length bytes of key material bound to purpose. purpose
// must match ^[a-z0-9][a-z0-9.-]{0,62}$ so labels cannot collide.
func (i *Identity) DeriveKey(purpose string, length int) ([]byte, error) {
	if !purposeRE.MatchString(purpose) {
		return nil, fmt.Errorf("identity: invalid derivation purpose %q", purpose)
	}
	if length <= 0 || length > 255*sha256.Size {
		return nil, fmt.Errorf("identity: invalid derived key length %d", length)
	}
	return hkdf.Key(sha256.New, i.key.Seed(), []byte(deriveSalt), "lapis-p2p/"+purpose+"/v1", length)
}

// DeriveX25519 derives a deterministic X25519 private key bound to purpose
// (for example PurposeWireGuard). Clamping is applied by the X25519 function.
func (i *Identity) DeriveX25519(purpose string) (*ecdh.PrivateKey, error) {
	b, err := i.DeriveKey(purpose, 32)
	if err != nil {
		return nil, err
	}
	return ecdh.X25519().NewPrivateKey(b)
}
