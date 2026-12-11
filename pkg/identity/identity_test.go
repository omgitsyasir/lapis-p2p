// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package identity

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// Test vectors taken from Syncthing's deviceid_test.go (check-digit forms only;
// lapis-p2p rejects the legacy 52-character form).
const formatted = "P56IOI7-MZJNU2Y-IQGDREY-DM2MGTI-MGL3BXN-PQ6W5BM-TBBZ4TJ-XZWICQ2"

func TestParseDeviceIDFormats(t *testing.T) {
	cases := []string{
		formatted,
		"P56IOI-7MZJNU2Y-IQGDR-EYDM2M-GTI-MGL3-BXNPQ6-W5BM-TBB-Z4TJXZ-WICQ2",
		"P56IOI7 MZJNU2Y IQGDREY DM2MGTI MGL3BXN PQ6W5BM TBBZ4TJ XZWICQ2",
		"P56IOI7MZJNU2YIQGDREYDM2MGTIMGL3BXNPQ6W5BMTBBZ4TJXZWICQ2",
		"P561017MZJNU2YIQGDREYDM2MGTIMGL3BXNPQ6W5BMT88Z4TJXZWICQ2",
		"p56ioi7mzjnu2yiqgdreydm2mgtimgl3bxnpq6w5bmtbbz4tjxzwicq2",
	}
	for _, tc := range cases {
		id, err := ParseDeviceID(tc)
		if err != nil {
			t.Fatalf("ParseDeviceID(%q): %v", tc, err)
		}
		if got := id.String(); got != formatted {
			t.Errorf("ParseDeviceID(%q) = %q, want %q", tc, got, formatted)
		}
	}
}

func TestParseDeviceIDRejects(t *testing.T) {
	for _, tc := range []string{
		"P56IOI7MZJNU2IQGDREYDM2MGTMGL3BXNPQ6W5BTBBZ4TJXZWICQ",            // legacy, no check digits
		"P56IOI7-MZJNU2Y-IQGDREY-DM2MGTI-MGL3BXN-PQ6W5BM-TBBZ4TJ-XZWICQ3", // bad check digit
		"P56IOI7-MZJNU2Y",
	} {
		if _, err := ParseDeviceID(tc); err == nil {
			t.Errorf("ParseDeviceID(%q) succeeded, want error", tc)
		}
	}
}

func TestDeviceIDJSON(t *testing.T) {
	id, _ := ParseDeviceID(formatted)
	b, err := json.Marshal(id)
	if err != nil {
		t.Fatal(err)
	}
	var back DeviceID
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if back != id {
		t.Fatalf("round trip mismatch: %v != %v", back, id)
	}
}

func TestLoadOrCreate(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")

	a, created, err := LoadOrCreate(cert, key)
	if err != nil || !created {
		t.Fatalf("first LoadOrCreate: created=%v err=%v", created, err)
	}
	b, created, err := LoadOrCreate(cert, key)
	if err != nil || created {
		t.Fatalf("second LoadOrCreate: created=%v err=%v", created, err)
	}
	if a.DeviceID() != b.DeviceID() {
		t.Fatal("DeviceID changed across reload")
	}
	if a.DeviceID() != NewDeviceID(a.TLSCertificate().Certificate[0]) {
		t.Fatal("DeviceID is not SHA-256 of the certificate")
	}
	if st, err := os.Stat(key); err != nil {
		t.Fatal(err)
	} else if perm := st.Mode().Perm(); perm&0o077 != 0 && !isWindows() {
		t.Fatalf("key file mode %v is group/world accessible", perm)
	}
}

func TestPartialIdentityRefused(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	if _, _, err := LoadOrCreate(cert, key); err != nil {
		t.Fatal(err)
	}
	os.Remove(key)
	if _, _, err := LoadOrCreate(cert, key); !errors.Is(err, ErrPartialIdentity) {
		t.Fatalf("got %v, want ErrPartialIdentity", err)
	}
}

func TestSaveRefusesOverwrite(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	a, _ := Generate()
	if err := a.Save(cert, key); err != nil {
		t.Fatal(err)
	}
	b, _ := Generate()
	if err := b.Save(cert, key); err == nil {
		t.Fatal("Save overwrote an existing identity")
	}
}

func TestLoadRejectsNonEd25519(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	id, _ := Generate()
	if err := os.WriteFile(cert, encodeCertPEM(id.certDER), 0o644); err != nil {
		t.Fatal(err)
	}
	ec, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	der, _ := x509.MarshalPKCS8PrivateKey(ec)
	if err := os.WriteFile(key, pem.EncodeToMemory(&pem.Block{Type: pemTypePrivateKey, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(cert, key); err == nil {
		t.Fatal("Load accepted an ECDSA key")
	}
}

func TestLoadRejectsMismatchedKey(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	a, _ := Generate()
	b, _ := Generate()
	keyPEM, _ := encodeKeyPEM(b.key)
	os.WriteFile(cert, encodeCertPEM(a.certDER), 0o644)
	os.WriteFile(key, keyPEM, 0o600)
	if _, err := Load(cert, key); err == nil {
		t.Fatal("Load accepted a key that does not match the certificate")
	}
}

func TestDeriveKey(t *testing.T) {
	a, _ := Generate()
	b, _ := Generate()

	k1, err := a.DeriveKey("wireguard", 32)
	if err != nil {
		t.Fatal(err)
	}
	k2, _ := a.DeriveKey("wireguard", 32)
	if !bytes.Equal(k1, k2) {
		t.Fatal("derivation is not deterministic")
	}
	k3, _ := a.DeriveKey("other", 32)
	if bytes.Equal(k1, k3) {
		t.Fatal("different purposes produced the same key")
	}
	k4, _ := b.DeriveKey("wireguard", 32)
	if bytes.Equal(k1, k4) {
		t.Fatal("different identities produced the same key")
	}
	if bytes.Equal(k1, a.key.Seed()) {
		t.Fatal("derived key equals the identity seed")
	}
	for _, bad := range []string{"", "Wire", "a/b", "../x", "-x"} {
		if _, err := a.DeriveKey(bad, 32); err == nil {
			t.Errorf("DeriveKey(%q) accepted an invalid purpose", bad)
		}
	}
}

func TestDeriveX25519(t *testing.T) {
	a, _ := Generate()
	k1, err := a.DeriveX25519(PurposeWireGuard)
	if err != nil {
		t.Fatal(err)
	}
	k2, _ := a.DeriveX25519(PurposeWireGuard)
	if !k1.Equal(k2) {
		t.Fatal("X25519 derivation is not deterministic")
	}
	b, _ := Generate()
	kb, _ := b.DeriveX25519(PurposeWireGuard)
	s1, _ := k1.ECDH(kb.PublicKey())
	s2, _ := kb.ECDH(k1.PublicKey())
	if !bytes.Equal(s1, s2) {
		t.Fatal("derived X25519 keys do not agree")
	}
}
