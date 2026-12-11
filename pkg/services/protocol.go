// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package services exposes local TCP/UDP endpoints to trusted peers and
// forwards local loopback ports to peers' exposed services, over service
// streams (transport.ClassService) of the authenticated peer connection.
//
// Wire format of a service stream, after the class byte:
//
//	opener → peer  uint16 length + JSON openRequest
//	peer → opener  uint16 length + JSON openResponse
//	then TCP: raw bytes both ways, EOF = half close;
//	     UDP: uint16-length-prefixed datagrams both ways.
//
// A UDP opener may ask for datagram mode ("datagrams": true). If the
// connection has QUIC datagrams, the exposing side answers with a flow ID and
// payloads then travel as unreliable QUIC flow datagrams (transport.Flow), so
// a lost packet never delays later ones. The stream stays open for the
// session's lifetime and still carries framed payloads that exceed the
// current datagram limit. Peers that predate datagram mode ignore the field
// and answer without a flow; the stream framing is then used throughout.
package services

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

const (
	protoVersion   = 1
	maxHeader      = 4 << 10
	maxDatagram    = 65507
	headerTimeout  = 10 * time.Second
	controlType    = "services.manifest"
	errUnavailable = "service not available" // unknown and not-permitted look the same
)

type openRequest struct {
	V       int    `json:"v"`
	Service string `json:"service"`
	Proto   string `json:"proto"`
	Index   int    `json:"index,omitempty"` // port offset within the service's range
	// Datagrams asks for an unreliable QUIC datagram flow (udp only).
	Datagrams bool `json:"datagrams,omitempty"`
}

type openResponse struct {
	Error string `json:"error,omitempty"`
	// Flow is the datagram flow ID allocated by the exposing side, when
	// datagram mode was asked for and is available.
	Flow uint64 `json:"flow,omitempty"`
}

// ErrUnavailable is returned when the peer refuses a service: unknown, not
// permitted for this device, wrong protocol or port.
var ErrUnavailable = errors.New("services: " + errUnavailable)

func writeFrame(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) > maxHeader {
		return errors.New("services: header too large")
	}
	buf := binary.BigEndian.AppendUint16(make([]byte, 0, 2+len(b)), uint16(len(b)))
	_, err = w.Write(append(buf, b...))
	return err
}

func readFrame(r io.Reader, v any) error {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint16(hdr[:])
	if n > maxHeader {
		return errors.New("services: header too large")
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// writeDatagram frames one UDP payload.
func writeDatagram(w io.Writer, p []byte) error {
	if len(p) > maxDatagram {
		return fmt.Errorf("services: datagram of %d bytes too large", len(p))
	}
	buf := binary.BigEndian.AppendUint16(make([]byte, 0, 2+len(p)), uint16(len(p)))
	_, err := w.Write(append(buf, p...))
	return err
}

func readDatagram(r io.Reader, buf []byte) ([]byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint16(hdr[:]))
	if n > len(buf) {
		return nil, errors.New("services: datagram too large")
	}
	if _, err := io.ReadFull(r, buf[:n]); err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// sendUDP sends one payload on the flow, or framed on the stream when there
// is no flow or the payload exceeds the current datagram limit.
func sendUDP(st transport.Stream, flow *transport.Flow, p []byte) error {
	if flow != nil {
		err := flow.Send(p)
		if err == nil || !errors.Is(err, transport.ErrDatagramTooLarge) {
			return err
		}
	}
	return writeDatagram(st, p)
}

type halfCloser interface{ CloseWrite() error }

// pipe copies both ways between a and b. EOF in one direction half-closes
// the other side; an error tears both down. It returns when both are done.
func pipe(a, b io.ReadWriteCloser) {
	var wg sync.WaitGroup
	var once sync.Once
	closeBoth := func() {
		once.Do(func() { a.Close(); b.Close() })
	}
	half := func(dst, src io.ReadWriteCloser) {
		_, err := io.Copy(dst, src)
		if err != nil {
			closeBoth()
			return
		}
		if hc, ok := dst.(halfCloser); ok {
			if hc.CloseWrite() == nil {
				return
			}
		}
		closeBoth()
	}
	wg.Go(func() { half(a, b) })
	wg.Go(func() { half(b, a) })
	wg.Wait()
	closeBoth()
}

// udpTarget is what an exposed UDP service dials: one connected socket per
// stream (session), so replies come back to the right forwarded client.
func dialUDP(addr string, timeout time.Duration) (net.Conn, error) {
	d := net.Dialer{Timeout: timeout}
	return d.Dial("udp", addr)
}
