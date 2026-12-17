// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package nat

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeSockets reports listeners on all interfaces (mappable) without binding.
type fakeSockets struct{ addrs []string }

func (fakeSockets) QUICFamilies() []string           { return nil }
func (fakeSockets) PacketConn(string) net.PacketConn { return nil }
func (f fakeSockets) ListenAddrs() []string          { return f.addrs }

var mappable = fakeSockets{[]string{"quic://0.0.0.0:4000", "tcp://0.0.0.0:4001"}}

type pmpRequest struct {
	op                 byte
	internal, external uint16
	lifetime           uint32
}

// pmpGateway is a NAT-PMP server that maps internal port P to P+10000.
func pmpGateway(t *testing.T) (port int, reqs func() []pmpRequest) {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	var mu sync.Mutex
	var log []pmpRequest
	go func() {
		buf := make([]byte, 64)
		for {
			n, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if n < 2 || buf[0] != 0 {
				continue
			}
			op := buf[1]
			resp := make([]byte, 16)
			resp[1] = op | 0x80
			binary.BigEndian.PutUint32(resp[4:], 1234) // seconds since epoch
			switch op {
			case 0:
				copy(resp[8:12], []byte{203, 0, 113, 77})
				pc.WriteTo(resp[:12], from)
			case 1, 2:
				r := pmpRequest{op: op, internal: binary.BigEndian.Uint16(buf[4:]),
					external: binary.BigEndian.Uint16(buf[6:]), lifetime: binary.BigEndian.Uint32(buf[8:])}
				mu.Lock()
				log = append(log, r)
				mu.Unlock()
				ext := r.internal + 10000
				if r.lifetime == 0 {
					ext = 0
				}
				binary.BigEndian.PutUint16(resp[8:], r.internal)
				binary.BigEndian.PutUint16(resp[10:], ext)
				binary.BigEndian.PutUint32(resp[12:], r.lifetime)
				pc.WriteTo(resp, from)
			}
		}
	}()
	return pc.LocalAddr().(*net.UDPAddr).Port, func() []pmpRequest {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(log)
	}
}

func runService(t *testing.T, opts Options) (*Service, context.CancelFunc, chan struct{}) {
	t.Helper()
	svc := New(opts)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { svc.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return svc, cancel, done
}

func waitAddrs(t *testing.T, svc *Service, want []string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !slices.Equal(svc.ExternalAddresses(), want) {
		if time.Now().After(deadline) {
			t.Fatalf("external addresses %v, want %v", svc.ExternalAddresses(), want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestNATPMPMappingRenewAndDelete(t *testing.T) {
	port, reqs := pmpGateway(t)
	svc, cancel, done := runService(t, Options{
		Sockets: mappable, NATPMP: true, Lease: 2 * time.Second, minRenew: time.Millisecond,
		gateway: func() (netip.Addr, error) { return netip.MustParseAddr("127.0.0.1"), nil },
		pmpPort: port,
	})
	waitAddrs(t, svc, []string{"quic://203.0.113.77:14000", "tcp://203.0.113.77:14001"})
	if m := svc.Mappings(); len(m) != 2 || m[0].Method != "natpmp" || m[0].ExpiresAt == "" {
		t.Fatalf("mappings %+v", m)
	}
	// Renewed at half-life: several requests per protocol within a second.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var udp int
		for _, r := range reqs() {
			if r.op == 1 && r.lifetime > 0 {
				udp++
			}
		}
		if udp >= 3 {
			break
		}
		if time.Now().After(deadline.Add(3 * time.Second)) {
			t.Fatalf("lease not renewed: %+v", reqs())
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	<-done
	var deletes int
	for _, r := range reqs() {
		if r.lifetime == 0 {
			deletes++
		}
	}
	if deletes != 2 {
		t.Fatalf("expected 2 deletions on shutdown, got requests %+v", reqs())
	}
	if len(svc.ExternalAddresses()) != 0 {
		t.Fatal("addresses kept after unmapping")
	}
}

func TestMappingSkipsLoopbackListeners(t *testing.T) {
	port, reqs := pmpGateway(t)
	runService(t, Options{
		Sockets: fakeSockets{[]string{"quic://127.0.0.1:4000", "tcp://[::1]:4001"}}, NATPMP: true,
		gateway: func() (netip.Addr, error) { return netip.MustParseAddr("127.0.0.1"), nil },
		pmpPort: port,
	})
	time.Sleep(300 * time.Millisecond)
	if r := reqs(); len(r) != 0 {
		t.Fatalf("mapped loopback listeners: %+v", r)
	}
}

// upnpGateway serves an SSDP responder, a root description and a SOAP
// control endpoint that records port mappings.
func upnpGateway(t *testing.T, permanentOnly bool) (ssdp string, mappings func() map[string]string) {
	t.Helper()
	var mu sync.Mutex
	maps := map[string]string{} // "TCP/4001" → lease
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	mux.HandleFunc("/desc.xml", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `<?xml version="1.0"?><root xmlns="urn:schemas-upnp-org:device-1-0"><device>
<deviceType>urn:schemas-upnp-org:device:InternetGatewayDevice:1</deviceType><deviceList><device>
<deviceType>urn:schemas-upnp-org:device:WANDevice:1</deviceType><deviceList><device>
<deviceType>urn:schemas-upnp-org:device:WANConnectionDevice:1</deviceType><serviceList><service>
<serviceType>urn:schemas-upnp-org:service:WANIPConnection:1</serviceType><controlURL>/ctl</controlURL>
</service></serviceList></device></deviceList></device></deviceList></device></root>`)
	})
	field := func(body, name string) string {
		_, rest, _ := strings.Cut(body, "<"+name+">")
		v, _, _ := strings.Cut(rest, "</"+name+">")
		return v
	}
	mux.HandleFunc("/ctl", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		body := string(b)
		action := r.Header.Get("SOAPAction")
		switch {
		case strings.HasSuffix(action, `#GetExternalIPAddress"`):
			fmt.Fprint(w, `<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body><u:GetExternalIPAddressResponse xmlns:u="urn:schemas-upnp-org:service:WANIPConnection:1"><NewExternalIPAddress>198.51.100.20</NewExternalIPAddress></u:GetExternalIPAddressResponse></s:Body></s:Envelope>`)
		case strings.HasSuffix(action, `#AddPortMapping"`):
			lease := field(body, "NewLeaseDuration")
			if permanentOnly && lease != "0" {
				w.WriteHeader(http.StatusInternalServerError)
				fmt.Fprint(w, `<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body><s:Fault><detail><UPnPError xmlns="urn:schemas-upnp-org:control-1-0"><errorCode>725</errorCode><errorDescription>OnlyPermanentLeasesSupported</errorDescription></UPnPError></detail></s:Fault></s:Body></s:Envelope>`)
				return
			}
			if field(body, "NewInternalClient") != "127.0.0.1" {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			maps[field(body, "NewProtocol")+"/"+field(body, "NewExternalPort")] = lease
			mu.Unlock()
		case strings.HasSuffix(action, `#DeletePortMapping"`):
			mu.Lock()
			delete(maps, field(body, "NewProtocol")+"/"+field(body, "NewExternalPort"))
			mu.Unlock()
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	go func() {
		buf := make([]byte, 2048)
		for {
			n, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if strings.HasPrefix(string(buf[:n]), "M-SEARCH * HTTP/1.1") {
				pc.WriteTo([]byte("HTTP/1.1 200 OK\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\nLOCATION: "+srv.URL+"/desc.xml\r\n\r\n"), from)
			}
		}
	}()
	return pc.LocalAddr().String(), func() map[string]string {
		mu.Lock()
		defer mu.Unlock()
		out := map[string]string{}
		for k, v := range maps {
			out[k] = v
		}
		return out
	}
}

func TestUPnPMapping(t *testing.T) {
	for _, permanent := range []bool{false, true} {
		t.Run(fmt.Sprintf("permanentOnly=%v", permanent), func(t *testing.T) {
			ssdp, maps := upnpGateway(t, permanent)
			svc, cancel, done := runService(t, Options{Sockets: mappable, UPnP: true, ssdpAddr: ssdp, Lease: time.Hour})
			waitAddrs(t, svc, []string{"quic://198.51.100.20:4000", "tcp://198.51.100.20:4001"})
			wantLease := "3600"
			if permanent {
				wantLease = "0" // error 725 → retried as a permanent mapping
			}
			if m := maps(); m["UDP/4000"] != wantLease || m["TCP/4001"] != wantLease {
				t.Fatalf("gateway mappings %v", m)
			}
			cancel()
			<-done
			if m := maps(); len(m) != 0 {
				t.Fatalf("mappings left behind on shutdown: %v", m)
			}
		})
	}
}

func TestNATNoListenersIsInert(t *testing.T) {
	port, reqs := pmpGateway(t)
	svc, cancel, done := runService(t, Options{
		Sockets: fakeSockets{}, NATPMP: true, UPnP: true,
		gateway: func() (netip.Addr, error) { return netip.MustParseAddr("127.0.0.1"), nil },
		pmpPort: port,
	})
	time.Sleep(300 * time.Millisecond)
	if r := reqs(); len(r) != 0 {
		t.Fatalf("gateway contacted with no listeners: %+v", r)
	}
	if len(svc.ExternalAddresses()) != 0 || len(svc.PunchAddrs()) != 0 || len(svc.Mappings()) != 0 {
		t.Fatalf("not empty: %v %v %v", svc.ExternalAddresses(), svc.PunchAddrs(), svc.Mappings())
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
}
