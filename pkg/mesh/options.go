// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package mesh

import (
	"errors"
	"net/netip"
)

// MinMTU is the IPv6 minimum link MTU. Packets that exceed the current QUIC
// datagram limit are sent on the stream path instead of being dropped, so the
// virtual link never needs an MTU below this.
const MinMTU = 1280

// Options configures a Stack.
type Options struct {
	IPv6 netip.Addr // primary address (required)
	IPv4 netip.Addr // secondary address (optional)
	MTU  int        // 0 means MinMTU
}

func (o *Options) validate() error {
	if !o.IPv6.Is6() || o.IPv6.Is4In6() {
		return errors.New("mesh: an IPv6 address is required")
	}
	if o.IPv4.IsValid() && !o.IPv4.Is4() {
		return errors.New("mesh: IPv4 address is not IPv4")
	}
	if o.MTU == 0 {
		o.MTU = MinMTU
	}
	if o.MTU < MinMTU || o.MTU > 65535 {
		return errors.New("mesh: MTU out of range")
	}
	return nil
}
