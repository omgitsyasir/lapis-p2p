// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"net/netip"

	"github.com/omgitsyasir/lapis-p2p/internal/netutil"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

// listenReason classifies a bind error. Order: address-in-use, then
// permission-denied, then address-family-unsupported (which includes
// EADDRNOTAVAIL on an IPv6 listen address: a host with IPv6 disabled answers
// that way), then other.
func listenReason(err error, a Addr) string {
	switch {
	case netutil.IsAddrInUse(err):
		return events.ListenReasonAddrInUse
	case netutil.IsPermissionDenied(err):
		return events.ListenReasonPermissionDenied
	case netutil.IsAddrFamilyUnsupported(err):
		return events.ListenReasonFamilyUnsupported
	case netutil.IsAddrNotAvailable(err) && isIPv6Host(a.Host):
		return events.ListenReasonFamilyUnsupported
	}
	return events.ListenReasonOther
}

// isIPv6Host reports whether host is an IPv6 literal (including "::").
func isIPv6Host(host string) bool {
	ip, err := netip.ParseAddr(host)
	return err == nil && !ip.Unmap().Is4()
}

// retryableOnEphemeral reports whether a different port could cure a bind
// failure with this reason.
func retryableOnEphemeral(reason string) bool {
	return reason == events.ListenReasonAddrInUse || reason == events.ListenReasonPermissionDenied
}
