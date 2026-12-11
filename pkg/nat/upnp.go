// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Adapted from syncthing/lib/upnp (upnp.go, igd_service.go) for lapis-p2p,
// 2026: IPv4 IGD port mappings only (no IPv6 pinholes), no lib/nat registry,
// context-based timeouts, an injectable SSDP address for tests.

package nat

import (
	"bufio"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

// ssdpIPv4 is the UPnP Device Architecture's own discovery group (UDA 1.1
// §1.1.2), not an infrastructure endpoint.
const ssdpIPv4 = "239.255.255.250:1900"

var igdURNs = []string{
	"urn:schemas-upnp-org:service:WANIPConnection:2",
	"urn:schemas-upnp-org:service:WANIPConnection:1",
	"urn:schemas-upnp-org:service:WANPPPConnection:1",
}

type upnpService struct {
	Type       string `xml:"serviceType"`
	ControlURL string `xml:"controlURL"`
}

type upnpDevice struct {
	DeviceType string        `xml:"deviceType"`
	Devices    []upnpDevice  `xml:"deviceList>device"`
	Services   []upnpService `xml:"serviceList>service"`
}

type upnpRoot struct {
	URLBase string     `xml:"URLBase"`
	Device  upnpDevice `xml:"device"`
}

// igd is one WAN connection service of an Internet Gateway Device.
type igd struct {
	controlURL string
	urn        string
	localIP    netip.Addr // our address on the gateway's network
}

// discoverIGDs sends an SSDP search to ssdpAddr (normally the multicast
// group) and returns the IGD services that answer within wait.
func discoverIGDs(ctx context.Context, ssdpAddr string, wait time.Duration) ([]*igd, error) {
	group, err := net.ResolveUDPAddr("udp4", ssdpAddr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	const st = "urn:schemas-upnp-org:device:InternetGatewayDevice:1"
	search := fmt.Sprintf("M-SEARCH * HTTP/1.1\r\nHOST: %s\r\nST: %s\r\nMAN: \"ssdp:discover\"\r\nMX: %d\r\nUSER-AGENT: lapis-p2p\r\n\r\n",
		ssdpIPv4, st, max(1, int(wait/time.Second)))
	if _, err := conn.WriteTo([]byte(search), group); err != nil {
		return nil, err
	}
	deadline := time.Now().Add(wait)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	conn.SetReadDeadline(deadline)
	var out []*igd
	seen := map[string]bool{}
	buf := make([]byte, 2048)
	for {
		n, _, err := conn.ReadFrom(buf)
		if err != nil {
			break
		}
		resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(buf[:n])), nil)
		if err != nil {
			continue
		}
		loc := resp.Header.Get("Location")
		resp.Body.Close()
		if loc == "" || seen[loc] {
			continue
		}
		seen[loc] = true
		devs, err := describeIGD(ctx, loc)
		if err == nil {
			out = append(out, devs...)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("nat: no UPnP gateway answered")
	}
	return out, nil
}

// describeIGD fetches a root description and returns its WAN connection
// services.
func describeIGD(ctx context.Context, location string) ([]*igd, error) {
	loc, err := url.Parse(location)
	if err != nil || (loc.Scheme != "http" && loc.Scheme != "https") {
		return nil, fmt.Errorf("nat: bad UPnP location %q", location)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var root upnpRoot
	if err := xml.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&root); err != nil {
		return nil, err
	}
	base := loc
	if root.URLBase != "" {
		if b, err := url.Parse(root.URLBase); err == nil {
			base = b
		}
	}
	localIP, err := localIPFor(loc.Hostname())
	if err != nil {
		return nil, err
	}
	var out []*igd
	var walk func(d upnpDevice)
	walk = func(d upnpDevice) {
		for _, s := range d.Services {
			for _, urn := range igdURNs {
				if s.Type == urn {
					if u, err := base.Parse(s.ControlURL); err == nil {
						out = append(out, &igd{controlURL: u.String(), urn: urn, localIP: localIP})
					}
				}
			}
		}
		for _, sub := range d.Devices {
			walk(sub)
		}
	}
	walk(root.Device)
	if len(out) == 0 {
		return nil, errors.New("nat: UPnP device has no WAN connection service")
	}
	return out, nil
}

// localIPFor returns the local IPv4 address used to reach host. No packet is
// sent: connecting a UDP socket only selects a route.
func localIPFor(host string) (netip.Addr, error) {
	c, err := net.Dial("udp4", net.JoinHostPort(host, "1900"))
	if err != nil {
		return netip.Addr{}, err
	}
	defer c.Close()
	ap, err := netip.ParseAddrPort(c.LocalAddr().String())
	if err != nil {
		return netip.Addr{}, err
	}
	return ap.Addr().Unmap(), nil
}

type soapFault struct {
	Code        int    `xml:"Body>Fault>detail>UPnPError>errorCode"`
	Description string `xml:"Body>Fault>detail>UPnPError>errorDescription"`
}

func (g *igd) soap(ctx context.Context, action, args string) ([]byte, error) {
	body := fmt.Sprintf(`<?xml version="1.0"?>
<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><u:%s xmlns:u="%s">%s</u:%s></s:Body></s:Envelope>`,
		action, g.urn, args, action)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.controlURL, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", `text/xml; charset="utf-8"`)
	req.Header["SOAPAction"] = []string{fmt.Sprintf(`"%s#%s"`, g.urn, action)} // some routers are case-sensitive
	req.Header.Set("Connection", "Close")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		var f soapFault
		if xml.Unmarshal(out, &f) == nil && f.Code != 0 {
			return out, &upnpError{code: f.Code, desc: f.Description}
		}
		return out, fmt.Errorf("nat: UPnP %s: %s", action, resp.Status)
	}
	return out, nil
}

type upnpError struct {
	code int
	desc string
}

func (e *upnpError) Error() string { return fmt.Sprintf("nat: UPnP error %d (%s)", e.code, e.desc) }

// ExternalAddress returns the gateway's public IPv4 address.
func (g *igd) ExternalAddress(ctx context.Context) (netip.Addr, error) {
	out, err := g.soap(ctx, "GetExternalIPAddress", "")
	if err != nil {
		return netip.Addr{}, err
	}
	var r struct {
		IP string `xml:"Body>GetExternalIPAddressResponse>NewExternalIPAddress"`
	}
	if err := xml.Unmarshal(out, &r); err != nil {
		return netip.Addr{}, err
	}
	ip, err := netip.ParseAddr(strings.TrimSpace(r.IP))
	if err != nil || !ip.Is4() || ip.IsUnspecified() {
		return netip.Addr{}, fmt.Errorf("nat: UPnP gateway reported external address %q", r.IP)
	}
	return ip, nil
}

// Map adds (or refreshes) a mapping external→localIP:internal. Gateways that
// only support permanent leases (error 725) get a lease of 0, which the
// caller must delete on shutdown.
func (g *igd) Map(ctx context.Context, protocol string, internal, external uint16, lease time.Duration) (time.Duration, error) {
	add := func(lease time.Duration) error {
		_, err := g.soap(ctx, "AddPortMapping", fmt.Sprintf(
			"<NewRemoteHost></NewRemoteHost><NewExternalPort>%d</NewExternalPort><NewProtocol>%s</NewProtocol>"+
				"<NewInternalPort>%d</NewInternalPort><NewInternalClient>%s</NewInternalClient><NewEnabled>1</NewEnabled>"+
				"<NewPortMappingDescription>lapis-p2p</NewPortMappingDescription><NewLeaseDuration>%d</NewLeaseDuration>",
			external, strings.ToUpper(protocol), internal, g.localIP, int(lease/time.Second)))
		return err
	}
	err := add(lease)
	if ue, ok := errors.AsType[*upnpError](err); ok && ue.code == 725 {
		return 0, add(0)
	}
	return lease, err
}

// Unmap deletes a mapping.
func (g *igd) Unmap(ctx context.Context, protocol string, external uint16) error {
	_, err := g.soap(ctx, "DeletePortMapping", fmt.Sprintf(
		"<NewRemoteHost></NewRemoteHost><NewExternalPort>%d</NewExternalPort><NewProtocol>%s</NewProtocol>",
		external, strings.ToUpper(protocol)))
	return err
}
