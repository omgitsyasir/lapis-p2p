# History, roadmap and next milestone

Moved from CLAUDE.md on 2026-12-17; CLAUDE.md links here. Settled: change only with the maintainer's agreement.

## Section 0 (original handoff, state as of 2026-12-11)

## 0. Start here (session handoff)

- **Repo:** module `github.com/omgitsyasir/lapis-p2p`, branch `dev` (default for work), license MPL-2.0. This file
  is the complete source of truth. A new session needs no earlier conversation: read it end to end, run the §10
  checklist to confirm a green tree, then pick up the next milestone in §14.
- **State as of 2026-12-11:** every milestone below is implemented and tested on Linux + Windows CI.
  v0.2.0 work is in progress on `dev`; items A1 (peer feature negotiation, §8.6), A7 (typed error reasons, §9) and A8 (listeners that
  never stop the daemon, §8.6), A9 (live `nat.stunServers` + the live/restart table, §8.7, §9) and A10 (`config set
  --value-stdin`/`--value-file`, §9) are implemented, and A2 (app messages, A2a, and their persistent queue, A2b;
  §8.10), A3 (peer lifecycle events, §8.12) and
  A5 (transfer tags, receiver routes, `transfer.get`, list filters and retention, §8.13).
  B7 (from R1b, release gate): incoming transfers never go through a link below the destination directory.
  1. Foundation: identity, config/profiles, events, JSON-RPC control socket + HTTP API, capabilities, CLI.
  2. Transport (QUIC + TLS/TCP/yamux) and LAN discovery, peer manager.
  3. WAN: STUN / NAT-PMP / UPnP, hole punching, global discovery client, relay fallback.
  4. PAKE pairing (LAN short codes, `lapis://pair` invites).
  5. Services milestone: service manifests + loopback port forwards (`expose`/`connect`), UDP broadcast bridge,
     mesh packet router, loopback SOCKS5/HTTP proxy.
  6. Core hardening & chunked transfer milestone: UDP forwards over unreliable QUIC datagram flows
     (`mode: datagram`), exposed services accepted on the mesh netstack, IPv4 mesh address negotiation with
     DeviceID tie-breaking, resumable FastCDC + BLAKE3 transfers (`pkg/transfer`, `send`/`pull`/shares).
  7. Roles & embedding milestone: peer roles (`restricted`/`full`/`admin`) + overrides, introducers, remote
     admin over the peer connection, peer-hosted discovery server and relay server (circuits), proxy exit node
     with remote DNS and LAN blocking, and the `pkg/lapis` embedding API (§8.9).
  8. Release-prep milestone: multi-source transfer swarming (§8.4), introducer removal propagation, aggregate
     per-peer relay rate caps, UDP through the exit node (SOCKS5 UDP ASSOCIATE), a security/concurrency audit
     with regression tests, the `docs/` split, and the tag-triggered release workflow (§11).

  **v0.1.0 is released** (tag on `release`, 654897a). Since 2026-12-16 the repo has its own orchestrator in the
  Lapis program: it commits through the §10 workflow and pushes to `dev`; tags only on the maintainer's word.
  `-race` runs happen in CI only (the Windows dev box has no C compiler).
- **Next milestone:** v0.2.0 (§14); its plan is `lapis-program/contracts/p2p-v0.2.0.md` in the Lapis program folder.
- **User docs** live in `README.md` (landing page) and `docs/` (architecture, CLI reference, configuration,
  embedding, deployment). Update them in the same change as any user-visible contract.
- **Where things are:** layout in §5, settled designs in §8, every public contract (RPC, events, CLI, config) in
  §9, conventions + CI in §10, platform gotchas in §12.
- **Hard rules in one line each:** never touch `_upstream/`; never run `gofmt -w .` (scope to `cmd pkg internal`);
  no hardcoded endpoints; `CGO_ENABLED=0`; go floor 1.26.0; keep the gVisor pin; ask before new dependencies;
  never rename RPC/event/config fields; commit only through the §10 workflow.

---

## 13. Roadmap

1. ✅ **Foundation:** version, identity, config/profiles/schema, events, control (socket/pipe + HTTP), capabilities,
   mesh addressing + netstack scaffold, node (init/run/RPC), CLI
   (`init`/`daemon`/`status`/`config`/`events`/`capabilities`/`schema`/`version`), CI, build script.
2. ✅ **Transport + LAN:** QUIC (datagrams on) / TCP+TLS(yamux) with ALPN `lapis-p2p/1` and DeviceID pinning,
   stream classes + priorities, datagram→stream packet fallback, multicast beacon (v4+v6), peer manager with
   backoff and duplicate tie-break, `peers` add/list/remove, peer events, `mesh.Pump` over a peer connection.
3. ✅ **Internet reachability:** STUN on the QUIC socket, UPnP/NAT-PMP, global discovery client, relay client and
   service, transport ranking + background upgrade, coordinated hole punching (relay/TCP → QUIC).
4. ✅ **Pairing** (delivered with Phase 3): LAN short codes, `lapis://pair` invites, PAKE + TLS channel binding,
   `pair`/`accept`, `v1.pair.*`. Internet short codes via rendezvous move to the extras.
5. ✅ **Transfer** (milestone 6): FastCDC + BLAKE3 manifests, `send`/`pull`/shares, resume, delta sync, bulk
   streams at low priority. ✅ multi-source swarming (milestone 8). Still to do: Bao verified streaming
   (sub-chunk verification), a separate low-priority connection if shared congestion control hurts game latency.
6. ✅ **Services milestone** (items 6 and 7 below were delivered together; see §8.8).
   **Mesh (`mesh`):** ✅ packet router (datagrams + stream fallback, anti-spoofing), ✅ port forwards
   (`expose`/`connect`, in core; ✅ datagram mode), ✅ broadcast/multicast bridge (core), ✅ IPv4 collision
   negotiation, ✅ services on the netstack. Still to do: per-game bridge profiles.
7. ✅ **Proxy (`proxy`):** loopback SOCKS5 / HTTP CONNECT into the mesh and services, ✅ exit through a peer
   (TCP + SOCKS5 UDP ASSOCIATE). Still to do: WebDAV/Range.
8. **Extras:** mDNS, WebRTC gateway (`webrtc`), privileged TUN mode, standard WireGuard endpoint (`wireguard`),
   firewall helper, internet rendezvous. (✅ tag-triggered release workflow, milestone 8.)
9. ✅ **Roles & embedding** (milestone 7, §8.9): roles/overrides, introducers, remote admin, peer-hosted
   discovery + relay servers, exit node, `pkg/lapis`.
10. ✅ **Release prep** (milestone 8): multi-source swarming, introducer removal propagation, aggregate per-peer
   relay rate caps, exit UDP, audit fixes (below), docs split, release workflow.
   Audit fixes worth knowing: QUIC stream close aborts blocked writers (§8.4); config RPC edits serialized
   through `editConfig`; peer callbacks read `n.snap`, never `n.Config()`; introducer/flow-reader goroutines
   are tracked and joined; manifest containment + offer binding; mapped-IPv6 mesh sources dropped;
   `ExitAllowed` handles NAT64, IPv4-compatible and site-local addresses.

---

## 14. Next milestone: v0.2.0 / v0.3.0 (planned 2026-12-16, under review)

The plan is `contracts/p2p-v0.2.0.md` in the Lapis program folder; its backlog is the program's
`handover/p2p-*.md` files. R1a = v0.2.0: peer features in `hello`, app messages, peer lifecycle events, presence
(`lastSeenAt`), transfer tags + receiver routes, config versions + compare-and-swap + typed shares, typed error
reasons. R1b = v0.3.0: pairing intent/roles, reusable persistent invites, advertised addresses, scoped roles,
introducer group join, peer expiry, transfer hygiene, share index. No new dependencies. Each item's settled design
moves into §8/§9 when it lands. The candidates below predate that plan and remain for later:


Milestones 6–8 are done; their decisions are in §8.2, §8.4, §8.8 and §8.9 and their contracts in §9. The tree is
ready for its first release. Candidates for the next milestone, to settle with the maintainer:

1. **Bao verified streaming** (`lukechampine.com/blake3/bao`) so multi-source can verify below chunk size, and
   a long-lived "seed" role (announce what a device can serve instead of probing).
2. **UDP sessions across upgrades:** move an open stream-mode UDP session onto datagrams when its peer
   connection is upgraded from TCP/relay to QUIC (today only new sessions get datagrams). Exit UDP
   associations could use datagram flows too.
3. **Persisted IPv4 attempt** so a device keeps its negotiated mesh IPv4 address across restarts.
4. Extras from §13: per-game bridge profiles, mDNS, TUN mode, WireGuard endpoint, WebRTC gateway, firewall
   helper, internet rendezvous, WebDAV/Range.

## Original CLAUDE.md preamble

Read this before you change anything in this repository. It holds the decisions that all sessions must keep.
Settled decisions are stated plainly. Change them only with the maintainer's agreement, and update this file in the
same change.
