// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build mesh

package mesh

import (
	"context"
	"errors"
	"sync"
)

// Pump moves packets between the stack and a single peer link until ctx is
// done or either side fails. It is the point-to-point building block; routing
// across many peers by destination address arrives with the Phase 6 router.
// Send errors for individual packets are ignored, as a NIC would drop them.
func Pump(ctx context.Context, st *Stack, link PacketLink) error {
	ctx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			p, err := st.ReadOutbound(ctx)
			if err != nil {
				cancel(err)
				return
			}
			_ = link.SendPacket(p)
		}
	})
	wg.Go(func() {
		for {
			p, err := link.ReceivePacket(ctx)
			if err != nil {
				cancel(err)
				return
			}
			_ = st.InjectInbound(p)
		}
	})
	wg.Wait()
	err := context.Cause(ctx)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
