// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
)

// initTestProfile initializes p for tests: loopback-only listeners (nothing
// reachable from the network, no firewall prompts) and, if lan is set, LAN
// discovery on a private random multicast port so tests never talk to real
// daemons on the default group.
func initTestProfile(t *testing.T, p *config.Paths, name string, lan bool, groupPort int) {
	t.Helper()
	if _, err := Init(p, InitOptions{DeviceName: name}); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Listen.Addresses = []string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0"}
	cfg.Discovery.Local.Enabled = lan
	if groupPort == 0 {
		groupPort = randomGroupPort()
	}
	cfg.Discovery.Local.IPv4Group = fmt.Sprintf("239.192.152.149:%d", groupPort)
	cfg.Discovery.Local.IPv6Group = fmt.Sprintf("[ff12::4c50:3250]:%d", groupPort)
	cfg.Discovery.Local.IntervalSeconds = 5
	// Never send SSDP or NAT-PMP to the real gateway from tests.
	cfg.NAT.UPnP, cfg.NAT.NATPMP = false, false
	if err := config.Save(p.ConfigFile, cfg); err != nil {
		t.Fatal(err)
	}
}

func randomGroupPort() int { return 30000 + rand.IntN(20000) }
