// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package identity manages a node's long-term Ed25519 certificate, its
// DeviceID (SHA-256 of the certificate) and keys derived from it.
package identity

import (
	"bytes"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// ErrPartialIdentity means only one of the certificate and key files exists.
// It is never resolved automatically: regenerating would silently change the DeviceID.
var ErrPartialIdentity = errors.New("identity: certificate and key must both exist or both be absent")

// Identity is a node's long-term TLS identity.
type Identity struct {
	certDER []byte
	leaf    *x509.Certificate
	key     ed25519.PrivateKey
	id      DeviceID
}

// Generate creates a new identity in memory.
func Generate() (*Identity, error) {
	der, key, err := generateCertificate(DefaultCommonName, time.Now())
	if err != nil {
		return nil, err
	}
	return fromParts(der, key)
}

func fromParts(der []byte, key ed25519.PrivateKey) (*Identity, error) {
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("identity: parse certificate: %w", err)
	}
	pub, ok := leaf.PublicKey.(ed25519.PublicKey)
	if !ok {
		return nil, fmt.Errorf("identity: certificate key is %T, want Ed25519", leaf.PublicKey)
	}
	if !bytes.Equal(pub, key.Public().(ed25519.PublicKey)) {
		return nil, errors.New("identity: private key does not match certificate")
	}
	return &Identity{certDER: der, leaf: leaf, key: key, id: NewDeviceID(der)}, nil
}

// Load reads an identity from PEM files.
func Load(certFile, keyFile string) (*Identity, error) {
	certPEM, err := os.ReadFile(certFile)
	if err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	keyPEM, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	cert, err := decodeCertPEM(certPEM)
	if err != nil {
		return nil, fmt.Errorf("identity: %s: %w", certFile, err)
	}
	key, err := decodeKeyPEM(keyPEM)
	if err != nil {
		return nil, fmt.Errorf("identity: %s: %w", keyFile, err)
	}
	return fromParts(cert.Raw, key)
}

// LoadOrCreate loads the identity if both files exist, or generates and saves
// a new one if neither does. created reports whether a new identity was made.
func LoadOrCreate(certFile, keyFile string) (id *Identity, created bool, err error) {
	certExists, err := exists(certFile)
	if err != nil {
		return nil, false, err
	}
	keyExists, err := exists(keyFile)
	if err != nil {
		return nil, false, err
	}
	switch {
	case certExists && keyExists:
		id, err = Load(certFile, keyFile)
		return id, false, err
	case certExists || keyExists:
		return nil, false, ErrPartialIdentity
	}
	id, err = Generate()
	if err != nil {
		return nil, false, err
	}
	if err := id.Save(certFile, keyFile); err != nil {
		return nil, false, err
	}
	return id, true, nil
}

// Save writes the identity to PEM files. It refuses to overwrite existing files.
// The key file is written with mode 0600.
func (i *Identity) Save(certFile, keyFile string) error {
	keyPEM, err := encodeKeyPEM(i.key)
	if err != nil {
		return err
	}
	if err := writeNew(keyFile, keyPEM, 0o600); err != nil {
		return err
	}
	if err := writeNew(certFile, encodeCertPEM(i.certDER), 0o644); err != nil {
		_ = os.Remove(keyFile)
		return err
	}
	return nil
}

// DeviceID returns the node's DeviceID.
func (i *Identity) DeviceID() DeviceID { return i.id }

// PublicKey returns the Ed25519 public key.
func (i *Identity) PublicKey() ed25519.PublicKey { return i.key.Public().(ed25519.PublicKey) }

// Certificate returns the parsed certificate.
func (i *Identity) Certificate() *x509.Certificate { return i.leaf }

// TLSCertificate returns the identity for use in a tls.Config.
func (i *Identity) TLSCertificate() tls.Certificate {
	return tls.Certificate{
		Certificate: [][]byte{i.certDER},
		PrivateKey:  i.key,
		Leaf:        i.leaf,
	}
}

func exists(path string) (bool, error) {
	_, err := os.Stat(path)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	default:
		return false, fmt.Errorf("identity: %w", err)
	}
}

func writeNew(path string, data []byte, perm os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("identity: %w", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return fmt.Errorf("identity: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(path)
		return fmt.Errorf("identity: write %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(path)
		return fmt.Errorf("identity: sync %s: %w", path, err)
	}
	return f.Close()
}
