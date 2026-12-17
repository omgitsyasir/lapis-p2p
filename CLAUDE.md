# CLAUDE.md — lapis-p2p

Read this before you change anything in this repository. It holds the decisions that all sessions must keep.
Settled decisions are stated plainly. Change them only with the maintainer's agreement, and update this file in the
same change.

---

## 0. Start here (session handoff)

- **Repo:** module `github.com/omgitsyasir/lapis-p2p`, branch `dev` (default for work), license MPL-2.0. This file
  is the complete source of truth. A new session needs no earlier conversation: read it end to end, run the §10
  checklist to confirm a green tree, then pick up the next milestone in §14.
- **State as of 2026-12-11:** every milestone below is implemented and tested on Linux + Windows CI.
  v0.2.0 work is in progress on `dev`; items A1 (peer feature negotiation, §8.6), A7 (typed error reasons, §9) and A8 (listeners that
  never stop the daemon, §8.6), A9 (live `nat.stunServers` + the live/restart table, §8.7, §9) and A10 (`config set
  --value-stdin`/`--value-file`, §9) are implemented, and A2a (app messages without the queue, §8.10); A2b (the
  persistent queue) is next.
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

## 1. What this project is

`lapis-p2p` is a standalone, open-source (**MPL-2.0**), cross-platform (**Linux/SteamOS + Windows**) peer-to-peer
networking engine. It ships three ways:

1. **Go library**: public packages under `pkg/`, importable by any project.
2. **Daemon**: a long-running process for one *profile* (identity + config + state), controlled over a local IPC socket.
3. **CLI**: the thin `cmd/lapis-p2p` binary. It is both a standalone tool and a client of the daemon.

It was built first for the **Lapis game launcher**. It must stay equally usable by **any third-party project**:
launchers, save syncers, co-op LAN tools, and self-hosted file or game servers.

### Non-negotiable principles

- **Decoupled and open.** No proprietary dependencies. **No hardcoded endpoints.** Discovery servers, relays, STUN
  servers and rendezvous servers all come from config, and every default list is **empty** (enforced by
  `TestDefaultIsValidAndHasNoEndpoints`). Never default to Syncthing Foundation infrastructure
  (`discovery.syncthing.net`, `relays.syncthing.net`, the STUN pool).
- **Embeddable.** A parent process must be able to drive everything without parsing human text. That means
  `--profile` isolation, a control socket, `--json` / NDJSON, `schema`, `capabilities --json`, and stable exit codes.
- **Coexists with Syncthing.** It never collides with a Syncthing instance on the same machine (§6).
- **`CGO_ENABLED=0` always.** Every release tier is a static, pure-Go binary.
- **Rootless by default.** No default-path feature may require root, admin, a kernel module or a driver. Privileged
  modes (a real TUN device) are opt-in extras.
- **No Syncthing folder model.** We reuse Syncthing's *networking* ideas only. Nothing from `lib/model`, `lib/db`,
  `lib/scanner`, `lib/fs`, or the BEP index/cluster-config messages.

---

## 2. License and attribution rules

- The project license is **MPL-2.0** (`LICENSE`). `NOTICE` lists upstream code and linked dependencies.
- **Code copied or adapted from Syncthing (MPL-2.0)** keeps its original per-file header
  (`Copyright (C) 2014 The Syncthing Authors.` plus the MPL boilerplate). Add an `// Adapted from <path> for
  lapis-p2p, 2026: <what changed>` line under it. Never strip upstream headers. List the file in `NOTICE`.
- **Code adapted from MIT/BSD/Apache sources** (wireguard-go, croc, pake, gvisor, quic-go, pion) carries an
  attribution comment with the copyright line. The project goes in `NOTICE`.
- **Every new direct dependency goes into `NOTICE` in the same change**, with its license.
- New original files start with:
  ```go
  // Copyright (C) 2026 The lapis-p2p Authors.
  //
  // This Source Code Form is subject to the terms of the Mozilla Public
  // License, v. 2.0. If a copy of the MPL was not distributed with this file,
  // You can obtain one at https://mozilla.org/MPL/2.0/.
  ```
- **`_upstream/` is reference material only** (Syncthing, wireguard-go, croc snapshots). It is git-ignored. **Never
  modify it, build in it, commit it, or point a `replace` directive at it.** Read it, copy from it with attribution,
  and leave it untouched. Do throwaway experiments in a scratch directory outside the repo.
  - ⚠️ **Never run tree-wide writers from the repo root.** `gofmt -w .` and `goimports -w .` also rewrite
    `_upstream/`. Always scope them: `gofmt -w cmd pkg internal`. (`go vet ./...` and `go test ./...` are safe:
    `_upstream/` subdirectories are separate modules, so `./...` skips them.)

---

## 3. Toolchain and dependencies

- `go.mod` declares **`go 1.26.0`**, so embedders aren't forced onto the newest Go. Dev toolchain: Go 1.27.4.
  The whole suite passes under a real `GOTOOLCHAIN=go1.26.0`. CI tests both 1.26.x and stable. Don't use stdlib APIs
  newer than 1.26.
- **gVisor is pinned** to `gvisor.dev/gvisor v0.0.0-20250503011706-39ed1f5ac29c` (wireguard-go's pin). gVisor
  publishes Go-buildable code only on its `go` branch, as pseudo-versions. The 2026-12 `go` branch changed
  `tcpip.Address` to `netip.Addr` and breaks code written against the pinned API.
  - Never run `go get -u ./...`. After any dependency change, check that `go.mod` still has the pin.
  - Watch for new dependencies that require a newer gvisor (anything that pulls in `tailscale.com`, or a newer
    wireguard-go). Minimum version selection would upgrade it silently.
  - We own our netstack glue (`pkg/mesh/stack.go`, adapted from wireguard-go `tun/netstack`), so a future gvisor
    bump is a contained change to one file plus its test.
- Do not take a module dependency on `github.com/syncthing/syncthing`. Its packages are coupled to `lib/config`,
  `lib/events`, suture, prometheus and slogutil, and the module pulls in the AWS SDK. Copy and adapt leaf packages
  (§7).
- **Current direct dependencies:** `github.com/alecthomas/kong` (CLI), `github.com/Microsoft/go-winio` (Windows
  pipes), `golang.org/x/sys`, `golang.org/x/net` (multicast `ipv4`/`ipv6`), `gvisor.dev/gvisor` (pinned),
  `github.com/quic-go/quic-go` (QUIC, MIT; requires go 1.26), `github.com/hashicorp/yamux` (MPL-2.0, stream
  multiplexing over TLS-over-TCP, zero dependencies; approved by the maintainer in Phase 2), and
  `github.com/schollz/pake/v3` (MIT; pulls in `filippo.io/edwards25519` and `github.com/tscholl2/siec`; Phase 3).
- **`pake/v3` is not CPace.** It is a SPAKE2-style balanced PAKE (Boneh–Shoup), used on P-256 with both DeviceIDs
  bound in (`InitCurveWithIdentities`). `schollz/pqpake` (the actual CPace + ML-KEM) was rejected in Phase 3: it
  requires go 1.27.4 and calls itself unaudited research software. Revisit if it stabilises and the go floor allows.
- Phase 3 needed **none** of `calmh/xdr`, `go-nat-pmp`, `goupnp` or `go-stun`: the relay XDR codec, NAT-PMP,
  UPnP IGD (adapted from Syncthing) and STUN are small and implemented in-tree.
- **Transfer milestone:** `lukechampine.com/blake3` v1.5.3 (MIT; pulls in only `github.com/klauspost/cpuid/v2`,
  MIT, for SIMD detection; pure Go + Go assembly, so `CGO_ENABLED=0` holds). Chosen over `zeebo/blake3`
  (also MIT, same cpuid dependency) because it was already approved and has Bao for verified streaming.
- **Approved, not yet used** (add to `NOTICE` when they land): `golang.zx2c4.com/wireguard` (`wireguard` tag only), `github.com/pion/webrtc/v4` (`webrtc` tag only). Also
  approved but made unnecessary by in-tree code: `github.com/calmh/xdr`, `github.com/jackpal/go-nat-pmp`,
  `github.com/huin/goupnp`, `github.com/ccding/go-stun`. The services milestone added **no** dependencies
  (`golang.org/x/net/proxy` used by a test is part of the existing `x/net`).
  Ask before adding anything else, especially anything with a large transitive tree.
- Prefer the stdlib where it suffices: `crypto/hkdf`, `crypto/ecdh` and `crypto/rand.Text` are already used.

---

## 4. Build tags and release tiers

| Binary | Tags | Tier name | Contents |
|---|---|---|---|
| `lapis-p2p-core` | *(none)* | `core` | identity, profiles/config, control socket + HTTP API, events, transport, LAN/global discovery, NAT, relay, pairing, service exposure + port forwards (stream + datagram mode), broadcast bridge, transfers, app messages, roles/introducers/remote admin, peer-hosted discovery + relay servers, `pkg/lapis` |
| `lapis-p2p` | `mesh,proxy` | `standard` | core + userspace mesh (gVisor netstack + router, services on mesh addresses, IPv4 negotiation), loopback SOCKS5/HTTP proxy to the mesh and through an exit peer, exit node; later WebDAV |
| `lapis-p2p-full` | `mesh,proxy,webrtc` | `full` | standard + WebRTC DataChannel gateway |

- `wireguard` is a separate optional tag (later) for a standard WireGuard UDP endpoint, so stock WireGuard clients
  can join. It is not part of any default tier. Any other tag combination reports tier `custom`.
- `webrtc` and `wireguard` are **reserved**: today they only register the tag in `pkg/capabilities`.
  Never list a feature in capabilities before it works. (`proxy` became real in the services milestone.)
- Port forwards and the bridge are in **core** (they need no gVisor): pure streams and UDP sockets.
- Every tagged feature has a `//go:build <tag>` implementation **and** a `//go:build !<tag>` stub with the **same
  exported method set**, returning `ErrNotCompiled`. Library users compile against every tier
  (`pkg/mesh/stack.go` / `stack_stub.go` is the pattern).
- `go build ./...` and `go test ./...` with **no tags** must always pass.
- `scripts/build.sh [core|standard|full ...]` builds tiers for `linux/amd64`, `linux/arm64` and `windows/amd64`
  into `dist/` with `SHA256SUMS`. It sets `pkg/version.{Version,Commit,BuildDate}` via `-ldflags`.

---

## 5. Directory layout

```
cmd/lapis-p2p/          thin CLI (kong): parsing, output, exit codes, daemon client. No business logic.
pkg/version/            build metadata; ALPN "lapis-p2p/1", ControlAPI "v1", EventsSchema 1
pkg/identity/           Ed25519 cert, DeviceID (SHA-256 of cert DER, Base32+Luhn), HKDF subkeys
pkg/config/             versioned config, defaults, validation, atomic store, migrations, profile paths, get/set
pkg/events/             event envelope + type registry, non-blocking bus, NDJSON encoder, JSON Schema
pkg/control/            JSON-RPC 2.0/NDJSON server+client, Unix socket / named pipe, loopback HTTP API; reasons.go = error reason catalogue
pkg/capabilities/       compiled-feature report and tier; tag_*.go register tagged features
pkg/mesh/               addressing, PacketLink (all tiers); gVisor netstack + Pump (mesh tag) + stubs
pkg/transport/          QUIC + TLS-over-TCP (yamux), DeviceID-pinned mTLS, stream classes, datagrams + flows, shared UDP socket
pkg/discovery/          LAN multicast discovery (beacon, cache, pair tags) + global stdiscosrv client (global.go)
pkg/discovery/discotest mock stdiscosrv for tests (importable)
pkg/peers/              trusted-peer manager: authorize, dial/backoff, rank + tie-break, upgrade loop, hole punch
pkg/nat/                STUN on the shared QUIC socket, NAT-PMP, UPnP IGD, default gateway, nat.changed
pkg/relay/              strelaysrv protocol (XDR), client (join/invite/session), Service (stay joined, failover)
pkg/relay/relaytest     mock strelaysrv for tests (importable)
pkg/pairing/            short codes, lapis://pair invites, PAKE + channel-bound confirmation, session manager
pkg/services/           exposed services, manifests, service streams + datagram flows, loopback forwards, on-demand dial, mesh listeners
pkg/bridge/             UDP broadcast/multicast discovery bridge (capture, inject, reply path, rate limits)
pkg/proxy/              loopback SOCKS5 + HTTP proxy to <peer>.lapis / mesh only (proxy tag; stub otherwise)
pkg/transfer/           FastCDC chunker, BLAKE3 manifests, offers/consent/shares, resumable receive, bulk-stream serving
pkg/appmsg/             app messages: send with ack/nack, receiver (rate limit, topic check, dedupe, counted publish)
pkg/node/               composition root for one profile: Init, Open, Run, RPC methods, RPCSchema;
                        access.go (roles, admin), host.go (offers, rendezvous, introductions), circuit.go, exit.go,
                        features.go (wire-feature registry, requirePeerFeature), errors.go (sentinel -> reason table, `fail`),
                        app.go (v1.app.* RPCs, Allowed closure)
pkg/lapis/              in-process embedding API over pkg/node (Open(profileDir, opts...), typed methods, Call)
internal/jsonschema/    reflection-based JSON Schema generator (desc:"" and enum:"" struct tags)
internal/apptopic/      app topic syntax and filter matching (shared by events, control, config, appmsg)
internal/lockfile/      per-profile exclusive lock (flock / LockFileEx)
internal/netutil/       bind-error predicates (in use, family unsupported, not available, permission) per OS; nettest/ = synthetic errors for tests
internal/errtag/        Tag(err, sentinel): attach a sentinel without changing the message
internal/docscheck/     tests: every RPC method, event type and top-level config key is named in docs/
scripts/build.sh        release builds
scripts/verify.sh       what CI runs, locally (`just verify`); scripts/check-test-names.sh (new tests ran by name)
justfile                verify, build, prompt-worker, prompt-auditor, ship-push
.lapis/                 Planner/Worker/Auditor files (plan.json, change.json, audit.json; git-ignored)
docs/                   user docs: architecture, cli-reference, configuration, embedding, deployment
.github/workflows/ci.yml       lint + test matrix + build (also callable: workflow_call)
.github/workflows/release.yml  on v* tags: ci.yml, then build and publish a GitHub Release
```
Future packages: `pkg/webrtc`.

---

## 6. Network contracts (must not collide with Syncthing or Tailscale)

| Item | Syncthing / Tailscale | lapis-p2p |
|---|---|---|
| Transport listen | ST `:22000` tcp+udp | `quic://0.0.0.0:P`, `tcp://0.0.0.0:P`. P is random in [20000,60000), chosen at `init` and persisted |
| LAN discovery v4 | ST broadcast `:21027` | multicast `239.192.152.149:24827` |
| LAN discovery v6 | ST `[ff12::8384]:21027` | `[ff12::4c50:3250]:24827` |
| ALPN (peer) | ST `bep/1.0` | `lapis-p2p/1` |
| ALPN (relay) | `bep-relay` | `bep-relay` (required by `strelaysrv`, which is protocol-agnostic) |
| Beacon | Syncthing magic | our own magic + version; ignore everything else |
| mDNS | — | `_lapis-p2p._udp` (later) |
| Mesh IPv6 | TS `fd7a:115c:a1e0::/48` | **`fd9d:fdd:6c0::/48`** = `fd` + first 40 bits of SHA-256("lapis-p2p mesh ula v1") |
| Mesh IPv4 | TS uses all of `100.64.0.0/10` | default `100.112.0.0/16`, configurable |

- `PickListenPort` never picks 21025-21027, 22000, 22067, 22070 or 24827. Validation rejects port 21027 for
  discovery groups and any mesh prefix overlapping Tailscale's ULA.
- **IPv4 caveat:** `100.112.0.0/16` is *inside* `100.64.0.0/10`, which Tailscale uses in full. In netstack mode
  that doesn't matter, because addresses never touch the OS routing table. A future TUN mode must detect overlap
  with existing interfaces and tell the user to pick another `mesh.ipv4Cidr`.
- **STUN must share the QUIC listener's UDP socket.** Use one `quic.Transport` per address family, and use it to
  listen, to dial, and to send STUN packets (Syncthing's `transportPacketConn` pattern). Outbound dials **must**
  reuse the listener's transport, or hole punching fails. Implemented: `Transport.PacketConn(family)`.
  quic-go **drops non-QUIC packets until `ReadNonQUICPacket` has been called once**, so the STUN reader must be
  running before the first request is sent.
- **Global discovery** is HTTPS + JSON with **mTLS**: the server derives the DeviceID from the client cert; there
  are no separate signatures. `POST /` announces, `GET /?device=<id>` looks up. Honour `Retry-After`.
- **Relays** carry TCP byte streams only. Over a relay there are no QUIC datagrams (see §8.2 for the fallback).

---

## 7. Syncthing adaptation map

Copy and adapt (keep the MPL headers). Do not import. ✅ = done.

| Upstream (`_upstream/syncthing/lib/...`) | Target | Notes |
|---|---|---|
| ✅ `protocol/deviceid.go`, `protocol/luhn.go` | `pkg/identity` | legacy 52-char form rejected; protobuf helpers dropped |
| ✅ `tlsutil/tlsutil.go` (cert generation) | `pkg/identity/cert.go` | Ed25519 only, 20-year lifetime |
| ✅ `relay/protocol`, `relay/client` | `pkg/relay` | swap suture/slogutil/osutil for `context` + `log/slog` |
| ✅ `beacon` | `pkg/discovery/beacon.go` | multicast v4 and v6, our groups |
| ✅ `discover/global.go`, `discover/local.go` | `pkg/discovery` | own local packet format/magic; the global client is JSON |
| ✅ `stun`, `pmp`, `upnp`, `nat` | `pkg/nat` | small option structs instead of `lib/config`; only `upnp.go` is adapted, STUN/NAT-PMP are original |
| ✅ `connections/quic_*.go` | `pkg/transport` | transport registry, STUN socket sharing, keepalive 15s, `EnableDatagrams` |

---

## 8. Architecture decisions (settled)

### 8.1 Identity
- One **Ed25519** self-signed cert per profile (20-year lifetime), stored as `cert.pem` + `key.pem` (PKCS#8,
  0600). `DeviceID = SHA-256(cert DER)`, shown Syncthing-style. Non-Ed25519 keys are rejected on load.
- If only one of cert/key exists, that is `ErrPartialIdentity`. It is never "repaired", because regenerating would
  silently change the DeviceID. `Save` refuses to overwrite.
- Peers are authorised **only** by DeviceID pinning: mTLS with `InsecureSkipVerify` plus `VerifyPeerCertificate`
  comparing SHA-256(peer cert) against the allow-list. No CAs, no hostnames.
- Subkeys: `HKDF-SHA256(ikm = Ed25519 seed, salt = "lapis-p2p", info = "lapis-p2p/<purpose>/v1")`, with purpose
  matching `^[a-z0-9][a-z0-9.-]{0,62}$` (`Identity.DeriveKey`, `Identity.DeriveX25519`). Never reuse the identity
  key in another protocol. Never use the Ed25519→X25519 birational map.
- When `wireguard` mode exists, its X25519 key is `DeriveX25519(PurposeWireGuard)`. The **public key is sent over
  the mTLS-authenticated session**; peers never compute it from the cert.

### 8.2 Mesh data plane
- **Raw IP packets over QUIC datagrams** on the existing authenticated peer connection go **straight into the
  gVisor netstack**. No WireGuard layer inside: QUIC/mTLS already encrypts end to end, including through relays.
- **Stream fallback:** a framed (length-prefixed) QUIC stream, or a framed stream over the relay's TCP session,
  carries packets when (a) the connection is relayed, or (b) a packet exceeds the current QUIC datagram limit.
  This is why the virtual link MTU can stay at **1280** (IPv6 minimum, enforced) even on paths where datagrams
  cap out near 1150 bytes.
- **Bulk vs realtime (Phase 2 decision):** one connection per peer, with RFC 9218 stream priorities instead of a
  second connection. Each stream starts with a class byte: control `1` (urgency 0), packets `2` (urgency 1,
  incremental), bulk `3` (urgency 5, incremental). Over TCP (yamux) there are no priorities; window limits keep
  control responsive (tested with 8 MiB bulk alongside control traffic). Revisit with a separate low-priority
  QUIC connection in Phase 5 if shared congestion control hurts game latency under real transfers.
- The netstack is **inside our process**. The OS and games **cannot see** mesh addresses. Apps reach peers
  through service forwards (`connect`), the broadcast bridge and the loopback proxy (§8.8). A privileged **TUN
  mode** (Wintun/`CAP_NET_ADMIN`) is a later opt-in.
- **Router** (`mesh.Router`, all tiers; runs when `mesh.enabled` and the mesh tag): one netstack per node with
  its own IPv6 + IPv4-candidate addresses; outbound packets go to the peer owning the destination, inbound
  packets are accepted only if the source belongs to the link's peer (anti-spoofing; IPv6 packets with an
  IPv4-mapped source are always dropped). Links attach on every
  `peers` OnConnected (including upgrades); packets to a peer without a link wake its dialer. Nothing listens on
  the netstack by default: embedders use `Node.MeshStack()`. The router consumes `Conn.ReceivePacket`, so
  don't also `mesh.Pump` a connection while the mesh is enabled.
- **Addressing:** the primary address is IPv6 ULA (`mesh.DeviceIPv6`): `/48` prefix, subnet 0, and a 64-bit IID
  from SHA-256("lapis-p2p mesh iid v1" ‖ DeviceID), so no coordination is needed. The secondary IPv4 address is
  `mesh.IPv4Candidate(cidr, id, attempt)`, a hash into the configured range that skips network/broadcast.
- **IPv4 negotiation (milestone 6):** every node with a running router sends control message
  `mesh.ipv4 {address}` on each connection and after each move. `Router.PeerIPv4` records it (announced
  addresses replace the attempt-0 guess used for peers that never announce, e.g. older versions or mesh off).
  If a peer claims *our* address and our DeviceID is larger, we move (`Router.MoveIPv4`: next attempt that no
  known peer uses; `Stack.SetIPv4` swaps the netstack address; connections on the old address break) and
  re-announce to every peer; the smaller DeviceID never moves. If two *other* peers claim one address, we send
  `mesh.ipv4.conflict {address}` to the larger one, which moves only if that is still its address. While a
  collision lasts the address routes to the smaller DeviceID. Event `mesh.ipv4.changed`; status shows
  `mesh.ipv4` (address in use) next to `ipv4Candidate` (attempt 0). Attempts are not persisted: a restart
  starts from attempt 0 and renegotiates.
- `wireguard-go` stays optional (later `wireguard` tag), solely for a standard WireGuard UDP endpoint.

### 8.3 Pairing (implemented in Phase 3, `pkg/pairing`)
- PAKE: `schollz/pake/v3` on P-256 with both DeviceIDs as identities (see §3: not CPace). The password is
  `SHA-256("lapis-p2p pair password v1|<mode>|<secret>")`, never raw text.
- The **host** opens a session (`v1.pair.start`); the **acceptor** dials it (`v1.pair.accept`). Modes:
  1. **LAN code** `RRRR-XXXX-XXXX`: 4-digit room + 40-bit Crockford base32 secret (input is case-insensitive,
     O→0, I/L→1, dashes/spaces ignored). The LAN announcement carries an optional `pair` field =
     `hex(SHA-256("lapis-p2p pair room v1|" + room)[:8])`; while a session is open the beacon interval drops to
     2s. Only the room tag is broadcast; the secret never leaves the devices except as PAKE input.
  2. **Invite URI** `lapis://pair?v=1&id=<DeviceID>&k=<session>&s=<26-char secret>&n=<name>&a=<addr>…`: no
     server; the acceptor pins `id` in TLS; `a` lists concrete LAN, external and relay addresses.
  3. **Internet short codes** via `config.rendezvous` (empty by default) are still to do (§13 extras).
- Handshake on the control stream of the pairing connection: `pair.hello {v, mode, session, pake}` →
  `pair.pake` → `pair.confirm` (acceptor MAC) → `pair.confirm` (host MAC) or `pair.error {reason, wrongCode}`.
  MAC = HMAC-SHA256(PAKE key, "lapis-p2p pair confirm v1|<role>|" ‖ transcript), transcript = length-prefixed
  label, mode, session, acceptor ID, host ID and **TLS exporter** `EXPORTER-lapis-p2p pair v1` (32 bytes;
  works over QUIC, TCP and relayed TLS). The host verifies the acceptor first, so a wrong guess learns nothing.
- Sessions are **single use**, expire (default 10 min, max 7 days), and end after **3 wrong attempts**; only one
  code session at a time. After sending `pair.error` the host waits (≤2s) for the acceptor to close, because
  closing a QUIC connection discards unread stream data.
- **Authorizer exception** (node): an untrusted device passes the TLS handshake only *inbound while a session is
  open*, or *outbound to the device we are dialing to pair*. Untrusted inbound connections go to
  `pairing.HandleInbound`, never to the peer manager. On success the peer is persisted (`addPairedPeer`,
  merging with an existing entry; addresses `["dynamic", …addresses that worked]`) and the pairing connection
  is handed to the peer manager.

### 8.4 Transfer (milestone 6, `pkg/transfer`, core)
- **Chunking:** FastCDC with normalized chunking level 2, **64 KiB / 256 KiB / 1 MiB** min/avg/max (the
  maintainer's milestone-6 brief; this replaced the earlier 16/64/256 KiB plan). Gear table = splitmix64 from
  seed `0x6c617069732d7032`, masks = top 20 / top 16 bits. Sizes, seed and masks are protocol: both sides chunk
  independently (delta sync), so they are pinned by `TestSplitBoundsAndDeterminism` and never change within
  manifest `v: 1`.
- **Hashes:** BLAKE3-256 per chunk (chunk ID) and over the whole file (`hash`); the manifest itself is
  identified by the BLAKE3 of its JSON bytes. Bao/verified streaming is not used (multi-source verifies whole chunks).
- **Manifest** `{v:1, name, files:[{path, size, modTime, exec?, hash, chunks:[{h, s}]}], dirs}`: slash paths
  relative to the destination, the sent directory's own name first. `ValidPath` rejects absolute paths, `..`,
  empty/`.` parts, backslashes, `:` (drive letters, ADS), NUL, trailing dots/spaces, reserved Windows names and
  `.lapis-tmp` names; duplicates are checked case-insensitively. Symlinks and special files are not sent.
  Every file and dir must be `name` itself or start with `name + "/"` (containment: a manifest can never write
  beside its own tree), and the receiver refuses a manifest whose name, file count or total size differ from
  the offer it approved (`manifest does not match the offer`). `modTime` is UTC truncated to the microsecond
  (NTFS keeps 100 ns, ext4 ns), so copies of a tree on different filesystems build the same manifest hash,
  which multi-source depends on.
- **Wire:** control messages `transfer.offer {id, name, files, bytes, manifest, share?}`, `transfer.accept`,
  `transfer.reject`, `transfer.cancel`, `transfer.done` (all `{id, reason?}`), `transfer.pull {id, share,
  path?}`. The **manifest goes over a bulk stream**, not control (deviation from the brief, for a reason: a
  large tree's manifest exceeds the 1 MiB control-message cap and would hold up pings at urgency 0). Bulk
  stream (class 3): `uint32 len + JSON {v:1, op: "manifest"|"chunks", id, file, want(bitmap, base64)}` →
  `uint32 len + JSON {error?}` → manifest blob, or per wanted chunk `uint32 index, uint32 size, data`, ended by
  `0xffffffff` (or `0xfffffffe` + message when the source no longer matches). One stream per file.
- **Pull model:** the receiver drives everything after consent: fetch manifest (checked against the offer's
  hash), then per file: re-verify chunks a previous attempt marked, copy chunks found in the existing
  destination file (delta sync, `localChunks`), request the rest with a bitmap, verify each chunk, `WriteAt`
  into `<path>.lapis-tmp`, verify the whole file, fsync, rename, set mtime. The sender re-hashes every chunk it
  reads and fails the transfer if the source changed since the offer.
- **State:** `<state>/transfers/<id>.json` (record: status, manifest hash, per-file done bitmap, per-file
  verified-chunk bitmaps, saved ≤1/s and per file) + `<id>.manifest.json`. Incoming `active` becomes `waiting`
  on load and on transient errors; `OnConnected` (or a new connection during a run: `kick`) resumes it.
  Errors are transient (connection) or permanent (`permanentError`: bad manifest/hash, source changed, disk
  errors) → `failed`. Finished records are kept 7 days. Staging files are removed on cancel/reject/failure.
- **Consent:** offers are `pending` until `v1.transfer.approve`, unless the sender has `autoAccept` in our peer
  list or we pulled it (`requested` → auto). Shares (`config.shares`) say what peers may pull; unknown and
  forbidden shares get the same `share not available`, and resolved paths must stay inside the share after
  `EvalSymlinks`.
- **Multi-source (milestone 8, `pkg/transfer/swarm.go`):** an *incoming* transfer may have up to 16 extra
  sources (`v1.transfer.pull {sources, autoSources}`, `v1.transfer.sources {id, sources, autoSources}`;
  spec `<peer>` = the pull's own share reference, or `<peer>=<share>[/<path>]`). A source is reached with a
  **seed request** on a bulk stream: `{v:1, op: "probe"|"chunks", share, manifest, file?, want?}` with no
  `id`. The seed resolves `share` exactly like a pull (`resolveShare`: permission re-checked on *every*
  request, same `share not available` refusal), builds or reuses (cache ≤32, invalidated by size/mtime) the
  manifest of the shared path, and answers `{error: "different content", manifest: <its hash>}` unless the
  hashes match; the receiver checks the returned hash as well. Probes run in parallel; states `active`,
  `unavailable` (not connected), `mismatch`, `refused`, `failed`, each published as `transfer.source` and
  listed in `Status.sources` (auto sources only while active). Per file, the missing chunks are cut into
  non-overlapping batches (missing/(4×sources), 1–32 chunks; one batch when there is one source) handed to idle sources, the
  primary included. A batch's unfinished chunks return to the queue when its source fails or stalls (no data
  for `StallTimeout`, 30s, only while another source exists); bad data bans the source for the run; a
  permanent error from the primary still fails the transfer. Every chunk is BLAKE3-verified whatever its
  source. Secondary sources keep a transfer going while the primary is offline (the run is retried while the
  connection lives); completion is reported to the primary when it returns (`record.Notified`).
- Bulk streams carry RFC 9218 urgency 5 on QUIC, so transfers never starve control, mesh or service traffic.
- **Stream close semantics (transport):** quic-go's `SendStream.Close` does not wake a `Write` blocked on flow
  control, so `quicStream.Close` aborts (`CancelWrite`) when a write is in progress and closes gracefully
  otherwise. Code that aborts a stream by closing it (serveBulk on shutdown, failover) relies on this.
  `Node.testTransferRate` (tests only) rate-limits received chunk data so a test can cut the link midway.

### 8.9 Roles, host modules, exit node and embedding (milestone 7)
- **Roles** (`peers[].role`, absent = `restricted`): `restricted` = only services/shares whose `allow` names the
  peer **or** that set `allowAllTrusted` (an explicit host decision, kept for compatibility), bridges as
  configured, transfers need approval (unless the legacy `autoAccept`); `full` = additionally every exposed
  service **and share**, auto-accepted transfers, and every *enabled* host module; `admin` = full + remote
  management. `overrides` (`canDiscover`, `canRelay`, `canExit`, `allowLAN`, `autoAcceptTransfers`, each
  optional) win over the role in both directions but can never enable a module that is off; `allowLAN` is false
  for every role unless overridden. Effective result: `config.Config.Permissions(id)` / `v1.peer.permissions`.
  Permission checks read an atomic config snapshot (`Node.snap`), never `n.Config()`, because services re-check
  while a config change is applied under the node lock.
- **Admin is granted and revoked only locally.** `setConfig(ctx, …)` refuses (`-32005` forbidden) any change
  from a remote caller where `config.SameAdmins(old, new)` is false: role edits, `config.set/unset/replace`,
  `peers.remove` of an admin, everything. Pairing never sets a role (re-pairing keeps role, overrides,
  introducer, autoAccept); new and introduced peers are restricted.
- **Remote admin** uses stream class `7` (`ClassAdmin`), not the control stream: a full NDJSON JSON-RPC session
  served by a copy of the node's mux (`admin.server`), so events subscriptions and concurrent requests work and
  large results don't hold up pings. Every request re-checks `perms(caller).Admin`, publishes `admin.request`,
  and `v1.peer.call` is refused for remote callers (no chaining). Demotion closes open admin sessions.
  Client: `Node.RemoteClient` / `v1.peer.call {peer, method, params}`.
- **Offers:** on every connection and config change each node sends `host.offer {discovery, relay, exit}` = what
  it offers *that* peer. Clients only use what is offered.
- **Discovery server** (`discoveryServer.enabled`, `canDiscover`): clients announce `rendezvous.announce
  {addresses}`; `rendezvous.lookup {deviceId}` (message ID) → `rendezvous.result {deviceId, addresses}` with the
  target's announced addresses plus, for QUIC, its observed address (= its NAT mapping); the host also sends the
  target `rendezvous.punch {deviceId, addresses}` so both dial at once. Answers only for targets that are
  connected *and* have `canDiscover` themselves; loopback addresses go only to requesters on the same host.
  Client side is a non-blocking lookup source for the peer manager (cache 5 min, ≤1 lookup per target per 15s,
  reset on a new offer). **Introductions** use the same permission: `introduce.request` → `introduce.peers`
  (the introducer's peer list with static addresses); the receiver adds unknown peers as restricted with
  `introducedBy`, never edits existing peers, and only while it marks the sender `introducer`.
  **Removals propagate (milestone 8):** `introduce.peers` carries `complete: true` when the list is whole (≤
  `maxIntroducedPeers`); the introducer re-sends it to every connection that asked (and may still discover)
  whenever its peer list changes. On a complete list the receiver removes peers it got from that introducer
  that are no longer listed, but only while they are still *unpinned* (`removableIntroduced`: `introducedBy`
  set, role restricted, no overrides, not `introducer`, not `autoAccept`); if another introducer's last
  complete list still has the peer, `introducedBy` moves to it instead. Event `peer.unintroduced`. Lists carry
  `seq` (per introducer process, assigned under the host lock in snapshot order); sends and handling are
  concurrent, so the receiver applies lists one at a time (`introMu`) and ignores one older than the last it
  applied from that introducer (unless that list's connection is gone: a restarted introducer counts anew). **Pinning:**
  `v1.peer.role`, `v1.peer.set` and re-pairing clear `introducedBy`, so a peer the user touched is never removed.
- **Relay server** (`relayServer.enabled`, `canRelay` on **both** ends, `maxCircuitsPerPeer` default 8 counted
  per peer as either end, optional `maxBytesPerSec` = an **aggregate cap per requesting peer and direction**,
  shared by all of that peer's circuits through one limiter, read live from config): circuits run over existing peer
  connections (stream class `5`, no new port, not the strelaysrv protocol). Frames `{v:1, target}` A→H,
  `{v:1, source}` H→B, `{error?}` replies, then H splices; A/B run normal pinned TLS+yamux over it
  (`Transport.DialRelayed/AcceptRelayed`), so the transport is `relay` (rank 0, state `relayed`) and the
  upgrade loop keeps trying direct paths. The target checks the nested TLS identity equals the claimed source.
  Candidates `circuit://<host DeviceID>` come from the lookup source for every host offering a relay, and may
  also be configured as peer addresses. Losing `canRelay` closes circuits.
- **Exit node** (`exitNode.enabled`, `canExit`, proxy tag; `pkg/proxy/exit*.go`): stream class `6`,
  `{v:1, host, port}` → `{error?, code?, address?}` → raw TCP. The client proxy sends every non-`.lapis`,
  non-mesh destination (SOCKS5 domain/IP, HTTP CONNECT, absolute-form http) to `proxy.exit` *unresolved*; the
  exit resolves it, filters with `proxy.ExitAllowed` and re-checks the dialed address in `net.Dialer.Control`.
  Always refused: unspecified, multicast, broadcast, 0/8, IPv4-compatible `::/96` (except `::1`). Refused
  unless `allowLAN`: loopback, RFC 1918, ULA, link-local, site-local `fec0::/10`, 100.64/10. IPv4-mapped
  (`::ffff:0:0/96`) and NAT64 (`64:ff9b::/96`, `64:ff9b:1::/48`) addresses are judged by their embedded IPv4.
  Changing `proxy.exit` drops the proxy's pooled keep-alive connections; losing
  `canExit` (or `allowLAN` for connections opened with it) closes exit connections. Without `proxy.exit` the
  proxy refuses as before.
- **UDP through the exit (milestone 8):** the exit request gains `proto` (`tcp` default, `udp`; `host`/`port`
  omitted for UDP). A UDP association is one exit stream: frames `uint16 len` + SOCKS5-style address (`atyp`
  1/3/4, addr, port) + payload (≤ `MaxExitDatagram`) both ways. The exit uses one UDP socket per association,
  resolves names itself (1 min cache), applies `ExitAllowed` to every destination, passes back only replies
  from endpoints the client has sent to, idles out after 2 min and reports `host.denied` once per destination.
  An exit that predates UDP fails the request (no host) → `ErrExitUDPUnsupported`. The proxy's **SOCKS5 UDP ASSOCIATE** binds
  a loopback relay socket, locks it to the client's IP (and port, once known), drops fragments and
  `.lapis`/mesh destinations, and ends with the TCP control connection. Embedders: `Node.OpenExitUDP`.
- **`pkg/lapis`**: `Open(profileDir, opts…)` = `ResolvePaths(parent, base)` (so the CLI's `--home/--profile`
  layout), init on first use, optional `WithConfig`, `node.Options.NoControlSocket` unless
  `WithControlSocket(true)`, returns when `daemon.started` fires. Typed wrappers call the node's own RPC
  handlers in-process (`Node.Call`), so there is one implementation of every operation. No new dependencies.

### 8.5 Discovery extras
- mDNS comes later. It overlaps the beacon, and port 5353 is shared with avahi and the Windows DNS client, so use
  SO_REUSEADDR/SO_REUSEPORT and never bind exclusively.


### 8.6 Transport, LAN discovery and peers (Phase 2)
- TLS 1.3 only, `RequireAnyClientCert`, Ed25519-only peer certs, self-connections refused, and
  **session tickets disabled** so resumption can never skip the pinning callback. ALPN is checked after the
  handshake on both QUIC and TCP. The `Authorizer` callback is the single point where pairing adds its
  temporary exception (§8.3); otherwise only configured peers pass, in both directions.
- Stream classes: control `1`, packets `2`, bulk `3`, service `4`, circuit `5`, exit `6`, admin `7`
  (`Conn.OpenStream/AcceptStream` for 5–7; QUIC urgency 2 like services; all count in `ActiveStreams`).
- Connection setup: the dialer opens the control stream and both sides exchange a JSON `hello`
  (`deviceName`, `version`, `tier`, `features?`) with a 10s handshake timeout. Control messages are uint32-length-prefixed
  JSON `{type, id, data}` (max 1 MiB). Packet-stream frames are uint16-length-prefixed.
- **Peer features (v0.2.0, A1).** The hello carries `features`: sorted wire-feature names, the same names as
  `v1.capabilities` features. There is **no separate features control message**: they are known the moment the
  connection attaches. The receiver sanitizes them (`transport.CleanFeatures`: names `[a-z0-9][a-z0-9.-]{0,63}`,
  deduplicated, sorted, at most 64). Baseline: `transfer` + `transfer.multisource`; `app.messages` (A2). v0.1.0 peers send none, so
  absence is only meaningful for features introduced in v0.2.0 or later; never read a missing `transfer` as "no
  transfer support". Registry: `wireFeatures` in `pkg/node/features.go` (each new peer-to-peer feature adds one
  entry there and one capabilities entry, checked by `TestWireFeaturesAreCapabilities`). Helpers:
  `Conn.Features/HasFeature`, `peers.Manager.HasFeature/RequireFeature` (`*peers.UnsupportedError`),
  `Node.requirePeerFeature` (returns `error`: -32003 `peer does not support <feature>` with reason
  `peer-unsupported` + `data.feature`, `peer-not-connected`, or `unknown-peer`). Test
  hook: `Node.testDropFeatures` / `daemonOpts.dropFeatures`. Nothing secret may become a feature name (the hello
  also goes to devices that are pairing).
- **Listener failures (v0.2.0, A8).** `transport.New` never fails because one listener cannot bind (unless
  `listen.strict`). Per URL: bind; on error classify (`listenReason`, order address-in-use > permission-denied >
  address-family-unsupported > other; EADDRNOTAVAIL on an IPv6 host counts as family-unsupported, because IPv6
  disabled on Linux answers that way). Only address-in-use and permission-denied retry once on an ephemeral port
  (an ephemeral port cannot cure the others, and port 0 never retries). Result is an `events.ListenError {address,
  reason, message, fallback?}`: `fallback` (the URL really listening) is present iff the listener runs on the
  ephemeral port; an entry without it is a skipped listener (slog Warn `listener skipped`). `reason`/`message`
  always describe the first failure. With no listener left: Warn `no listeners bound; running outbound-only`;
  `ListenAddrs()` is the bound list (non-nil), `ListenErrors()` the rest. `listen.strict` (default false, read at
  start) restores v0.1.0: a listener that fails even after the fallback ends `New` and the daemon (exit 1); a
  successful fallback is not fatal. v4 and v6 wildcards on one port coexist (Go sets V6ONLY; pinned by
  `TestDualStackListenersCoexist`). quic-go does not close a user-supplied UDP conn, so the transport tracks and
  closes its UDP sockets itself (`TestCloseReleasesSockets`). Dependents already follow the bound list (beacon,
  global announce, NAT mapping, STUN per bound QUIC family, hole punching); no code change there. Limitation: on an
  outbound-only host LAN-code pairing has no beacon and invite pairing fails with `no-addresses`. Skipped listeners
  are not retried until restart. Test hook: `transport.Options.BindHook` (`Node.testListenHook`,
  `daemonOpts.listenHook`), with `internal/netutil/nettest` errors.
- **Transport rank** (Phase 3): QUIC 2 > TCP 1 > relay 0. **Duplicate connections** resolve without
  negotiation: the higher rank wins; on equal rank keep the connection *dialed by the smaller DeviceID*. Both
  ends see the same transport, so they agree. When both were dialed by the **same** device (a regular dial
  racing `WaitConn`'s urgent dial), the smaller `Conn.TieBreakKey()` wins (TLS exporter
  `EXPORTER-lapis-p2p tie-break v1`, identical on both ends): handshakes can complete in a different order on
  each end, and "keep the first" let the ends keep different connections, so one end's service streams went
  to a connection the other end never served (`TestSameDialerDuplicatesAgree`). A losing or replaced connection is **retired after 2s**
  (`ReplaceGrace`), not closed at once, so the other side can attach the winner first.
- Peer states: `disconnected`, `dialing`, `connected-lan` (remote IP loopback/private/link-local),
  `connected-wan`, `relayed`. Candidates are sorted by rank, then LAN before WAN, then lexically (`rank.go`);
  `dynamic` and unknown schemes are dropped. Backoff 1s→2m doubling with ±20% jitter; discovery of a trusted
  peer resets it.
- **Upgrade loop:** a connected peer below QUIC rank is retried in the background (2s→5m backoff): first better
  candidates, then a **hole punch**: `punch {addresses}` / `punch-ack {addresses}` control messages exchange
  STUN-mapped `quic://` addresses (literal IPs only, no loopback/multicast/unspecified, ≤8), and both sides dial
  each other at once over the shared QUIC socket. The Windows "TCP instead of QUIC" flake was a transient QUIC
  failure with nothing retrying it; the upgrade loop fixes that class of problem.
- LAN packet: magic `0x4C503250` ("LP2P") + version byte `1` + JSON `{id, addresses, instance}`, ≤1400 bytes,
  ≤16 addresses. Unspecified listen hosts are announced as-is (receiver substitutes the source IP) plus concrete
  interface addresses. Receivers reject hostnames, and loopback addresses from other machines. Devices expire
  after 3× interval (`peer.lost`); a new `instance` means a restart and re-fires `peer.discovered`. Beacons skip
  loopback and point-to-point interfaces (e.g. `tailscale0`), which also keeps announcements off VPN tunnels.
  Missing multicast is a warning, not an error.
- Listen and discovery settings are read at daemon start (restart to change); the peer list applies live, and so does
  `nat.stunServers` (§8.7).
- Config stays **JSON** (`config.json`). TOML was suggested in the Phase 2 brief, but strict unknown-field
  rejection, JSON Pointer editing and schema generation all depend on JSON; switching needs maintainer agreement.
- Tests use loopback listeners and a random multicast port on the real group addresses, never the default port,
  so they don't interact with running daemons. Node tests also turn **UPnP/NAT-PMP off** (both default on) so
  they never talk to the real gateway, and use `Node.testLoopback` to allow loopback addresses for punching and
  global discovery. The dev machine runs Tailscale (`100.x`, `fd7a:115c:a1e0::/48`),
  which confirms the §6 non-collision rules matter in practice.

### 8.7 WAN connectivity (Phase 3)
- **STUN** (`pkg/nat`): RFC 5389 Binding over each QUIC socket (`Transport.PacketConn`), retransmit from 250ms,
  re-query every 90s to keep the mapping warm. Results feed `ExternalAddresses()` (announced) and
  `PunchAddrs()` (QUIC only). `nat.stunServers` is empty by default, so STUN is off unless configured.
  **Live (A9):** `Service.SetSTUNServers` (called from `network.apply`) swaps the list; an unchanged list is a no-op.
  Each QUIC family loop starts its STUN reader lazily (only while the list is non-empty), aborts an in-flight query
  when the list changes, discards results of a stale list generation, re-queries at once, and an empty list drops the
  results and publishes `nat.changed` (also published whenever the list change alters the external address set).
- **Port mapping:** NAT-PMP first, then UPnP IGD (SSDP to `239.255.255.250:1900`, a protocol constant, not an
  endpoint), on the default gateway only; 1h leases renewed at half; mappings removed on shutdown. Loopback and
  IPv6-specific listeners are never mapped. UPnP error 725 falls back to a permanent lease. NAT-PMP lifetimes
  under 1s are rounded up, because 0 means *delete*.
- **Global discovery** (`discovery.global`, the config key stays camelCase `global`): stdiscosrv API with mTLS.
  `?id=` pins the server's DeviceID **inside the TLS handshake** (nothing is sent to an impostor); `insecure`,
  `noannounce`, `nolookup` as upstream; https only. Announce shortly after start, on address change (≥10s
  apart), and on `Reannounce-After` (default 30 min); errors honour `Retry-After` (default 5 min). Announced:
  listen URLs (unspecified hosts are filled in by the server), NAT external addresses, the relay URL. Filtered
  out: loopback, link-local, private, CGNAT `100.64/10`, Tailscale `fd7a:115c:a1e0::/48`, our ULAs, addresses
  on point-to-point interfaces, hostnames. `Lookup` never blocks: cache 5 min; 404/errors are cached for
  `Retry-After` (≥1s, 60s default); results publish `peer.discovered` with `source: "global"` and wake the
  peer. With no servers it is inert.
- **Relays** (`relays`): relay:// URLs (`?id=` pins the relay; `token=` is never shown in public URLs) or
  `dynamic+https://` pools (strelaypoolsrv JSON, shuffled). The service stays joined to one relay at a time,
  fails over in order with 5s→5m backoff, answers pings, and accepts at most 8 concurrent session setups.
  strelaysrv gives the **requester** `ServerSocket=false`: it runs the TLS *client* over the session. Over the
  raw session we run our normal DeviceID-pinned TLS + yamux (`Transport.DialRelayed/AcceptRelayed`), so the
  relay sees only ciphertext. Relayed connections have no datagrams (packets use the stream) and state
  `relayed`; the upgrade loop keeps trying to punch to direct QUIC.
- The node composes everything in `pkg/node/network.go`: one dialer routes `relay://` through the relay;
  peer lookup = LAN + global.

### 8.8 Services, forwards, bridge and proxy (services milestone)
- **Service streams:** stream class `4` (`transport.ClassService`, QUIC urgency 2, incremental). After the class
  byte: `uint16 len + JSON {v:1, service, proto, index}` → `uint16 len + JSON {error?}`; then raw TCP bytes
  (EOF = half-close via `Stream.CloseWrite`) or `uint16`-framed UDP datagrams. One stream per TCP connection or
  per UDP client (source address) session; UDP sessions idle out after 2 min. Works over QUIC, TCP and relays.
- **Authorization** is checked by the *exposing* side on every stream: the peer must be trusted, listed in
  `allow` (or `allowAllTrusted`), and ask for an offered protocol and port index. Unknown and not-permitted
  services get the **same** reply (`service not available`) so names don't leak; the attempt publishes
  `service.denied`. Changing or removing a service closes open streams that are no longer permitted.
- **Manifests:** control message `services.manifest {services:[{name, protocols, port, count}]}` is sent to each
  peer on every connection (and on config change) listing only what *that* peer may use. Receivers keep the
  last one per peer (also while offline) and publish `services.manifest`. Manifests are hints for UIs, default
  ports and the proxy; they never grant anything.
- **Forwards** listen on **loopback only**. Port `i` of a local range maps to port `i` of the service's range.
  Default listen = the service's own ports on 127.0.0.1 (from the manifest). Ephemeral forwards live until
  disconnect/daemon exit; `--persist` ones live in `config.forwards` (fixed ports required), are re-bound at
  start and retried every 30s if the port is busy.
- **On-demand dialing:** a local connection calls `peers.WaitConn`, which wakes the dialer (resets backoff) and,
  if a dial is already in flight (possibly stuck in a QUIC Initial retransmit), races one urgent dial. The local
  connection is held up to `connectTimeoutSeconds` (default 30), then closed with `forward.failed`.
- **Upgrades don't cut tunnels:** a replaced connection stays open while `Conn.ActiveStreams()` > 0 (service and
  bulk streams), up to `RetireMax` (1h), then closes.
- **Bridge** (`config.bridges`, per name + port): a capture socket shares the port (`SO_REUSEADDR`, plus
  `SO_REUSEPORT` on Unix; the game must not bind exclusively), optionally joins an IPv4 multicast `group`, and
  forwards datagrams **from local addresses only** as `bridge.packet` control messages to allowed connected
  peers. Receivers re-emit them from one injector socket per (peer, original sender) to `inject` (default
  255.255.255.255, or the group) on *their* port for the same bridge name; unicast replies to an injector travel
  back and are delivered from the capture socket, **only to local addresses**. Loop safety: packets from peers
  are never re-forwarded and packets from our injector ports are never captured. 200 packets/s per direction,
  8 KiB max, drops reported as `bridge.dropped`. Discovery only: gameplay unicast to the discovered host needs a
  forward or the mesh. Multicast loopback is enabled on capture and injector sockets (Windows rule, §12).
- **Datagram mode (milestone 6):** `services[].mode` / `forwards[].mode` = `stream` (default) or `datagram`.
  The service's mode is announced in the manifest (`mode`) as the default for forwards; a forward's own mode
  wins; the exposing side honours either. A UDP opener in datagram mode adds `datagrams: true` to the open
  request when its connection has QUIC datagrams; the exposing side registers a flow
  (`Conn.NewFlowID` + `Conn.OpenFlow`) *before* answering `{flow: <id>}`. Flow datagrams share the connection's
  QUIC datagrams with mesh packets, told apart by the first byte: IP packets start with 0x4_/0x6_, flows with
  `0x01` (ID allocated by the sender) or `0x02` (allocated by the receiver) + uvarint ID + payload; the two
  type bytes keep each side's ID space apart, and `SendPacket` sends any packet starting 0x01/0x02 on the
  stream so it is never misread. The service stream stays open for the session (lifetime, idle timeout) and
  still carries `uint16`-framed payloads that exceed the datagram limit (`ErrDatagramTooLarge`). No flow (old
  peer, TCP, relay) → stream framing throughout; `v` stays 1. A session keeps its transport for its lifetime
  (no switch to datagrams after a TCP→QUIC upgrade; new sessions use the new connection).
- **Services on the mesh (milestone 6, mesh tag):** `services.Manager.SetMesh(MeshHost)` binds every TCP/UDP
  port of every exposed service on the netstack (all mesh addresses, dual stack). The caller is
  `Router.PeerFor(source address)` (trustworthy thanks to anti-spoofing) and must pass the same check as a
  service stream (`Manager.target`); refusals close the connection / drop the datagrams and publish
  `service.denied` with `mesh: true` (once per UDP source). UDP is demultiplexed per source address with its
  own connected socket to the target. Listeners follow config changes; a port already used on the netstack
  (e.g. by an embedder) is logged and skipped. `Manager.MeshPorts()` lists them.
- **Proxy** (`config.proxy`, proxy tag, off by default, default `127.0.0.1:19080`, below the transport's random
  port range): one loopback port; first byte `0x05` = SOCKS5 (no auth, CONNECT only), otherwise HTTP (CONNECT and
  absolute-form `http://` requests, never chained to another proxy). Destinations: `<service>.<peer>.lapis` →
  service tunnel; `<peer>.lapis` → a TCP service whose range covers the port, else the mesh; a mesh IP →
  the mesh, else a covering service. `<peer>` is a peer name as a DNS label (lower case; space `-` `_` `.` `/`
  `:` → `-`; other characters dropped), a full DeviceID, or its short ID; ambiguous names don't resolve.
  **Everything else is refused** (SOCKS5 `0x02`, HTTP 403), so it is never an open proxy. Any local process can
  use it, like the forwards.

### 8.10 App messages (v0.2.0, A2; `pkg/appmsg`, core)
A2 ships in two commits. **A2a (implemented)**: direct send with ack/nack, the receiver, topics, topic-filtered
subscriptions, rate limit, dedupe. **A2b (not built)**: the persistent queue (`queue`/`ttlSeconds` send params,
`app.queue` config, `queue-full`, `<state>/app-queue`, retry loop, `v1.app.pending/cancel`, `app.delivered` and
`app.expired`). A2b must not change any A2a wire format or reason; A2a must not add any of those names.
- **Wire (feature `app.messages`, first entry of `wireFeatures`):** control messages `app.message {id, topic, data}`,
  `app.ack {id}`, `app.nack {id, reason}`. `id` = `crypto/rand.Text()` from the sender, accepted as
  `^[A-Za-z0-9_-]{1,64}$`; `data` = the compact JSON of any value (`null` ok, absent not), at most **65536 bytes
  compact** (measured after undoing the `<`-style escapes `encoding/json` adds when framing a `RawMessage`:
  `unescapeHTML`, applied both to RPC input and to received data). Nack reasons are constants in `pkg/appmsg`:
  `topic not available`, `no receiver`, `rate limited`, `invalid message`; any other text maps to `invalid` on the
  sender. Acks and nacks count only from the peer the message went to.
- **Topics** (`internal/apptopic`): `^[a-z0-9][a-z0-9.-]{0,63}$`; a filter is a topic or `prefix.*`, and `prefix.*`
  matches `prefix.<anything>` but **never the bare `prefix`** (consumers follow two topics with
  `["t","t.*"]`). `config.App.Topics[]` = `{topic, allow, allowAllTrusted?, roles?}`; `Config.AppTopicAllows(topic,
  id)` requires a *trusted* peer and reads its **current** effective role (`admin` is a role of its own); it is read
  from `n.snap` per message. `v1.app.topics.set` replaces the entry through `editRPC` (serialized) and requires at
  least one of allow/allowAllTrusted/roles (`invalid`; config validation itself accepts an entry that allows nobody);
  `remove` of an unknown topic is `not-found`. `ifVersion` is **not** accepted until A6 (strict decoding rejects it).
- **Receiver order** (`handleMessage`, runs on the connection's control read loop, never blocks): (1) token
  bucket per peer (`app.rateLimitPerPeer`, default 50/s, burst = rate, read live; needs only the connection's
  peer) runs **first** -> nack `rate limited` and *nothing else*, and only when the message's id passes `ValidID`
  (otherwise the message is dropped without an answer); (2) parse + validate id, topic and data -> nack
  `invalid message` (no event); an undecodable or invalid-id message is nacked with an **empty id**, an id is
  echoed only once it validated; (3) `Allowed(peer, topic)` -> else
  nack `topic not available` + `app.denied` (identical for unknown and forbidden topics, so no enumeration); (4)
  under `rxMu`: id in the peer's seen set (last 1024 ids, 10 min, in memory) -> ack without publishing; otherwise
  `Bus.PublishCounted(app.message)`; count 0 -> nack `no receiver` and the id is **not** recorded; count >= 1 ->
  record the id and ack. The sender is always `c.RemoteID()`.
- **Receivers.** `ack` means the event reached >= 1 live subscription matching type and topic. **Every** such
  subscription counts: control-socket, HTTP and in-process ones, an unfiltered `events` stream, `daemon --json`, a
  remote admin's subscription and, in tests, the harness's always-open unfiltered `d.sub` (close it, `d.sub.Close()`,
  in no-receiver tests). A subscription whose buffer is full does not count. `events.Bus` gained
  `SubscribeWith{Buffer, Types, Topics}`, `PublishCounted`, `Subscribers()` and the `events.TopicEvent` interface;
  `topics` constrains only events whose payload implements it (the `app.*` ones), and `topics` without `types`
  means `app.*`. `control.Server` closes a connection whose event write fails, so a dead subscriber is removed at
  once; HTTP subscriptions end with the request.
- **Sending** (`Manager.Send`; the RPC resolves the peer, validates, then calls it): live connection, else
  `connectTimeoutSeconds` (`*int`: absent = 30, 0 = do not wait, max 3600) through `Peers.WaitConn` (wakes the
  dialer; **0 neither waits nor wakes it**, so presence pings do not reset dial backoff); a connected peer without
  the feature fails at once with `peer-unsupported` (`data.feature`); then send and wait for ack/nack, `AckTimeout`
  (10 s) -> `no-ack`. If the connection closes unanswered and the peer has another live connection with the
  feature, the **same id** is sent again there (`Manager.transmit`; at most `maxResends` = 4 resends, all inside
  the one `AckTimeout` deadline, which a resend does not restart); the receiver's per-peer dedupe makes that
  safe. Without another live connection the loss is `no-ack` ("connection lost"). Sentinels (`ErrNoAck`, `ErrNoReceiver`, `ErrTopicNotAvailable`, `ErrRateLimited`, `ErrInvalid`,
  `ErrNotRunning`) are mapped in `pkg/node/errors.go`; `ErrNotFound` (pending id) is A2b. `app.delivered` is A2b.
- **Tests/hooks:** `Node.testAppAckTimeout`, `testAppMute` (`daemonOpts.appAckTimeout`, `appMute`);
  `Manager.PendingAcks()`. `pkg/lapis`: `SendApp`, `AppConnectTimeout(d)`, `SetAppTopic`, `RemoveAppTopic`,
  `AppTopics`, `AppMessages(ctx, topics...) (<-chan AppMessage, error)` (an in-process subscription is a receiver while ctx
  lives; an invalid filter returns an error with reason `invalid`, no channel).
- Data is opaque: never interpreted and never logged (only id, topic, peer short ID and size at debug). No
  encryption at rest concerns in A2a (nothing is stored); A2b's queue files will hold bodies in the state dir.

---

## 9. Control plane contracts (IPC / CLI / config)

### Profiles and paths (`config.ResolvePaths`)
- `--profile` / `-p` / `$LAPIS_P2P_PROFILE` (default `default`; empty means default) must match
  `^[a-z0-9][a-z0-9._-]{0,63}$`.
- `--home` / `$LAPIS_P2P_HOME`: everything lives under `<home>/<profile>/`, with state in `state/` and the socket at
  `control.sock`.
- Default Linux layout: config `$XDG_CONFIG_HOME/lapis-p2p/<profile>/`, state
  `$XDG_STATE_HOME/lapis-p2p/<profile>/`, socket `$XDG_RUNTIME_DIR/lapis-p2p/<profile>.sock` (falls back to the
  config dir). Socket paths must stay under 104 bytes, otherwise it is an error that suggests a shorter `--home`.
- Default Windows layout: `%APPDATA%\lapis-p2p\<profile>\`, state `%LOCALAPPDATA%\lapis-p2p\<profile>\`, pipe
  `\\.\pipe\lapis-p2p-<sha256(configDir)[:16 hex]>-<profile>`.
- Files: `config.json` (0600), `cert.pem`, `key.pem` (0600), `api-token` (0600), `daemon.lock`, and
  `state/http-address` (written while the HTTP API runs, removed on stop).
- **One daemon per profile**, enforced by `daemon.lock` (flock/LockFileEx). The CLI's offline `config set/unset`
  takes the same lock. If the daemon holds it, the edit goes through RPC instead so the daemon applies and
  announces it.

### Control socket
- Linux: a Unix socket in a 0700 directory owned by the user, the socket itself 0600, plus a `SO_PEERCRED` UID
  check. A stale socket is removed only after a failed connect probe.
- Windows: a named pipe via go-winio with DACL `D:P(A;;GA;;;<user SID>)(A;;GA;;;SY)`. go-winio sets
  `PIPE_REJECT_REMOTE_CLIENTS`.
- Protocol: **JSON-RPC 2.0, one object per line**, max 1 MiB per line, no batches, up to 16 concurrent requests per
  connection. Methods are versioned `v1.<area>.<verb>`. Params are decoded strictly (unknown fields rejected).
- Error codes: the JSON-RPC standard set plus `-32001` notCompiled, `-32002` conflict, `-32003` unavailable,
  `-32004` authFailed (pairing; the CLI maps it to exit code 5), `-32005` forbidden (e.g. a remote admin
  changing admin roles; exit code 5, kind `forbidden`).
- **Error reasons (v0.2.0, A7).** Every error a method returns has `error.data = {reason, ...extra}`; clients branch on
  code + reason, never on message text. The catalogue (`reason -> code`, one code per reason) is `pkg/control/reasons.go`
  (`ReasonXxx` constants, `Reasons()`, `ReasonError(reason, fmt, ...)`, `WithData`, `ReasonOf`, `DetailOf`, `ToError`),
  published as `x-errorReasons` in `schema rpc` and as a table in `docs/cli-reference.md` (checked by
  `TestDocsNameEveryErrorReason`). Parse, invalid-request and method-not-found errors stay reason-less. Reasons are
  never renamed; to add one: constant + catalogue row + docs row + test. Lower packages expose sentinels
  (`internal/errtag` adds one without changing the text); `pkg/node/errors.go` `mapError`/`fail` is the only
  sentinel-to-reason table. `v1.services.connect` returns `address-in-use` (-32002) for a busy port;
  `ForwardStatus.errorReason` (`address-in-use`/`bind-failed`) reports persisted forwards that cannot bind. Reasons of later
  items are not declared until built (A2a declared `no-ack`, `no-receiver`, `topic-not-available`, `rate-limited`; A2b: `queue-full`;
  A6: `version-mismatch`, `exists`; B1: `intent-mismatch`; `share-not-available`). Code changes: two former -32603 user mistakes are
  now -32602 `invalid` (`transfer.send` of an unsupported name/non-regular file, and a config edit failing validation);
  a `config.replace` save I/O failure went -32602 -> -32603 `internal`; `services.connect` with networking down went
  -32002 -> -32003 `not-running`. Saving a paired peer in `pair.accept` stays -32004 `pairing-failed`.
- Events: after `v1.events.subscribe {types?, buffer?}` the server pushes
  `{"jsonrpc":"2.0","method":"v1.event","params":<Event>}`. Notifications may arrive before the subscribe response.
- Methods (the authoritative list with JSON Schemas is `lapis-p2p schema rpc` / `v1.methods`):

  | Method | Params | Result / notes |
  |---|---|---|
  | `v1.methods` | – | method names |
  | `v1.status` | – | `deviceId, deviceName, profile, version, tier, startedAt, uptimeSeconds, controlAddress, httpAddress?, listen` (bound URLs, real ports)`, lanDiscovery, peersConnected, peersTotal, mesh, externalAddresses, natMappings, relay?, globalDiscovery, pairingSessions, meshRunning, proxyAddress?, forwards` |
  | `v1.capabilities` | – | compiled features + tier |
  | `v1.config.get` / `set` / `unset` / `replace` | `{path}` / `{path, value}` / `{path}` / `{config}` | dotted path or JSON Pointer |
  | `v1.daemon.shutdown` | – | |
  | `v1.events.subscribe` / `unsubscribe` | `{types?, buffer?}` | then `v1.event` notifications |
  | `v1.peers.list` / `add` / `remove` / `ping` | `add {deviceId, name?, addresses?, autoAccept?}`; others `{deviceId}` | `peers.Status` |
  | `v1.discovery.lan` / `v1.discovery.global` | – | cache / server state |
  | `v1.pair.start` | `{mode: "code"\|"invite", ttlSeconds?}` | session (code or invite) |
  | `v1.pair.accept` | `{code, name?}` (short code or invite URI) | the new peer's status; `-32004` on wrong code |
  | `v1.pair.list` / `v1.pair.cancel` | – / `{sessionId}` | |
  | `v1.services.list` | – | `{exposed: [ServiceConfig], available: [{deviceId, name?, services: [{name, protocols, port, count}]}], forwards: [ForwardStatus]}` |
  | `v1.services.expose` | `{name, target, protocols?, allow?, allowAllTrusted?}` | replaces a service of the same name |
  | `v1.services.unexpose` | `{name}` | |
  | `v1.services.connect` | `{peer, service, protocols?, listen?, persist?, connectTimeoutSeconds?}` | `ForwardStatus {id, peer, service, protocols, listen, persisted, activeConnections, error?}`; `-32002` if the port is busy |
  | `v1.services.disconnect` | `{id}` (= the forward's listen address) | also removes a persisted forward from config |
  | `v1.bridges.list` | – | `[{name, port, active, error?, sent, received}]` |
  | `v1.transfer.send` | `{peer, path}` (absolute) | `transfer.Status`; chunks and hashes first, offer delivered when connected |
  | `v1.transfer.pull` | `{peer, share ("<share>[/<path>]"), directory?}` | `transfer.Status` (state `requested`) |
  | `v1.transfer.list` | – | `[transfer.Status]` both directions, finished ones for 7 days |
  | `v1.transfer.approve` | `{id, directory?}` | pending → active; `-32002` in another state |
  | `v1.transfer.reject` / `v1.transfer.cancel` | `{id}` | `-32002` if not possible in the current state |

  `services.expose` and `services.connect` take an optional `mode` (`stream`/`datagram`); `ForwardStatus` has
  `mode`. `transfer.Status` = `{id, direction (in/out), peer, name, state (requested, offered, pending,
  active, waiting, completed, failed, cancelled, rejected), files, bytesTotal, bytesDone, bytesReceived,
  bytesReused, directory?, source?, share?, error?, createdAt, updatedAt}`. Status gains `mesh.ipv4` and
  `transfers` (unfinished count).

  Milestone 7 adds (peer = DeviceID, short ID or name): `v1.peer.role {peer, role}` → `peers.Status`;
  `v1.peer.set {peer, name?, introducer?, autoAccept?, overrides?: {name: bool|null}}` → `peers.Status`
  (null removes an override); `v1.peer.permissions {peer}` → `config.Permissions`; `v1.peer.call {peer,
  method, params?}` → raw result; `v1.exit.use {peer|"off"}` / `v1.exit.status` → `ExitStatus {peer?, name?,
  offered, available, proxy?, compiled}`. `peers.Status` gained `role`, `overrides?`, `introducer?`,
  `introducedBy?`. `Node.Call` runs any method in-process.

  Milestone 8 adds: `v1.transfer.pull` gains `sources?: ["<peer>" | "<peer>=<share>[/<path>]"]` and
  `autoSources?`; `v1.transfer.sources {id, sources?, autoSources?}` → `transfer.Status` (incoming transfers
  only, ≤16 sources, `-32002` when finished or outgoing, `-32602` for bad specs or unknown IDs).
  `transfer.Status` gained `sources?: [{peer, share, auto?, state (active/unavailable/mismatch/refused/failed),
  bytes, error?}]` and `autoSources?`. `v1.config.set/unset`, `v1.peers.add/remove` now edit through
  `editConfig` (serialized read-modify-write; no lost updates under concurrent callers).

  v0.2.0 adds (A8): `v1.status` gained `listenErrors` (always an array; `listen` is also always an array, empty when
  outbound-only), `daemon.started` gained `listenErrors?`, config gained `listen.strict`; see §8.6.

  v0.2.0 adds (A1): `peers.Status` gained `features?` (wire features from the peer's hello, absent while
  disconnected or for v0.1.0 peers); `peer.connected` gained `features?`. Additive; no schema version bump.

  v0.2.0 adds (A2a, §8.10): `v1.app.send {peer, topic, data, connectTimeoutSeconds?}` -> `{id, state: "delivered"}`;
  `v1.app.topics.set {topic, allow?, allowAllTrusted?, roles?}` -> the stored `config.AppTopicConfig`;
  `v1.app.topics.remove {topic}` -> `{ok}`; `v1.app.topics.list` -> `[AppTopicConfig]`; `v1.events.subscribe` gained
  `topics?` (and `GET /v1/events?topics=`); events `app.message {id, deviceId, topic, data, receivedAt}` and
  `app.denied {deviceId, topic}`; reasons `no-ack`, `no-receiver` (-32003), `topic-not-available` (-32005),
  `rate-limited` (-32002); wire feature `app.messages`; config `app.{topics[], rateLimitPerPeer}`. Additive.

  Embedders may add methods via `Node.Mux()` in their own `vN.<app>.` namespace.

### HTTP API (optional, `control.http.enabled`, default off)
- Binds loopback only (non-loopback is refused at both validation and listen). `POST /v1/rpc` takes one JSON-RPC
  request. `GET /v1/events?types=a,b.*` is an NDJSON stream.
- Requires `Authorization: Bearer <api-token>`. **Any `Origin` header → 403.** **`Host` must be the bound loopback
  address** (DNS rebinding defence).

### Events (`pkg/events`)
- Envelope `{seq, time, type, data}`. `seq` increases by one per published event; a gap means the subscriber was
  slow. A slow subscriber then gets `events.dropped {count}` (seq 0) before its next event. Publish never blocks.
- Current types: `daemon.started` (now with `listenAddresses`), `daemon.stopping`, `config.changed`,
  `events.dropped`, `peer.discovered` (`source`: `lan`/`global`), `peer.lost`, `peer.connected` (`transport`:
  `quic`/`tcp`/`relay`, `upgrade`), `peer.disconnected`, `peer.rejected`; Phase 3: `nat.changed`,
  `relay.joined`, `relay.left`, `pair.started`, `pair.succeeded`, `pair.failed` (`final` = the session or
  attempt is over; host-side wrong guesses that leave the session open are not final); services milestone:
  `services.manifest`, `service.denied`, `forward.failed`, `bridge.dropped`; milestone 6: `mesh.ipv4.changed`,
  `transfer.offered`, `transfer.accepted`, `transfer.progress` (≤ every 500ms per transfer),
  `transfer.completed`, `transfer.failed` (`state`: failed/cancelled/rejected); `service.denied` gained
  `mesh`, manifest entries gained `mode`; milestone 7: `peer.introduced`, `host.denied {deviceId, module
  (discovery/relay/exit/admin), reason, target?}`, `admin.request {deviceId, method, allowed, error?}`,
  `circuit.opened`, `circuit.closed {from, to, bytes?}`; milestone 8: `transfer.source {id, deviceId, share?,
  state, reason?}`, `peer.unintroduced` (payload of `peer.introduced`); v0.2.0: `peer.connected` gained
  `features?`; `daemon.started` gained `listenErrors?` (A8); `app.message`, `app.denied` (A2a, §8.10). Types and fields are a
  public contract: add freely, never rename or remove without bumping `version.EventsSchema`.

### CLI
- Global flags: `-p/--profile`, `--home`, `--json`, `--log-level` (stderr).
- Commands: `init [--name]`, `daemon [--init]`, `status`, `config show|get <path>|set <path> [<value>] [--value-stdin|--value-file <path>]|unset
  <path>|path|validate [<file>]`, `peers [list] | add <device-id> [--name] [--addr ...] [--no-discovery]
  [--auto-accept] | remove <device-id>`, `events [-t types,prefix.*]`, `pair [--invite] [--ttl 10m] [--no-wait]`,
  `accept <code-or-invite> [--name]`, `capabilities`, `schema [all|config|events|rpc|capabilities]`, `version`. `pair` waits for the outcome (Ctrl-C
  cancels the session) and exits 5 on failure; with `--json` it prints the session object, then the outcome.
  `accept` is a top-level verb for pairing; a later transfer "accept" must use a different name or a subcommand.
  Services: `expose --name --target host:port[-last] [--proto tcp,udp] (--allow <id>... | --allow-all-trusted)`,
  `unexpose <name>`, `services`, `connect <peer> <service> [--listen] [--proto] [--persist] [--timeout]`,
  `disconnect <id>`. `expose`/`unexpose` follow the same daemon-or-offline rule as `peers`; `connect` and
  `disconnect` need the daemon. `expose` and `connect` take `--mode stream|datagram`.
  Roles (daemon-or-offline like `peers`): `peer role <peer> <role>`, `peer set <peer> [--name]
  [--[no-]introducer] [--[no-]auto-accept] [--override name=true|false|default …]`, `peer permissions <peer>`;
  daemon only: `peer call <peer> <method> [params-json]`, `exit use <peer|off>`, `exit [status]`. `peer`
  (singular) is per-peer management; `peers` stays the list/add/remove command.
  Transfers (need the daemon): `send <peer> <path> [--wait]`, `pull <peer> <share>[/<path>] [--dir]
  [--sources spec,…] [--auto-sources] [--wait]`, `sources <id> [spec…] [--auto]`, `transfers`, `approve <id> [--dir]`, `reject <id>`, `cancel <id>`. Incoming-offer approval is `approve`,
  because `accept` is the pairing verb.
  App messages (A2a): `app send <peer> <topic> <json> [--timeout 30s]` (daemon only; `--timeout 0` = do not wait),
  `app topics [list]` (daemon or config file), `app topics set <topic> [--allow id ...] [--role r,...] [--all-trusted]`
  and `app topics remove <topic>` (daemon-or-offline like `peers`), `events --topic t,p.*`.
  `peers add/remove` go through the daemon when it holds the lock, otherwise edit config offline (same rule as
  `config set`). Don't add stub commands before they work.
- `--json`: stdout carries **only** machine output, either one JSON object or NDJSON for streams (`daemon --json`
  streams every event, `events --json`). Logs go to stderr (JSON-formatted in `--json` mode). Errors in `--json`
  mode are `{"error":{"kind","exitCode","message","reason"?}}` on stdout, even for parse errors; `reason` is the
  daemon's `data.reason` and is absent for errors that never crossed RPC.
- **Exit codes (stable):** 0 ok, 1 error, 2 usage, 3 daemon not running, 4 not compiled in, 5 auth/pairing failed,
  6 profile not initialized, 7 daemon already running, 8 invalid config/params. Pinned by
  `cmd/lapis-p2p/main_test.go`.
- `config set PATH [VALUE] [--value-stdin | --value-file FILE]`: exactly one of the three sources (else usage, exit 2,
  and nothing is read). The value is JSON; anything that isn't valid JSON is treated as a string. Stdin and file input
  lose exactly one trailing `\n` or `\r\n`; the positional VALUE is never trimmed and `-` is a plain string. Empty
  stdin/file input (or only a newline) is refused with exit 8 (pass `''` as VALUE to set an empty string); a missing
  or unreadable file or a stdin read error exits 1; a value over ~1 MiB (`maxValueBytes`) exits 8. This keeps secrets
  (relay `token=`) out of argv. The CLI reads stdin through `App.stdin` (`runIO`; `run` wraps it with `os.Stdin`).
  Config validation errors never echo a `token=` value (`config.redactSecrets`). PATH is dotted
  (`mesh.enabled`, `peers.0.name`, `peers.-` to append) or a JSON Pointer (`/extensions/com.example.app`, needed
  for keys containing dots).

### Config (`pkg/config`)
- A single JSON file, `"version": 1`. Migrations live in `migrations[n]` (n→n+1); never edit an old one. A newer
  file version gives `ErrNewerVersion`.
- **Unknown fields are rejected.** Embedders keep their data under `extensions` (keys reverse-DNS, opaque to us).
- Writes are atomic (temp + fsync + rename) and always validated. `Validate` returns all problems as
  `*FieldError{Path, Message}` joined.
- Every endpoint list (`discovery.global`, `relays`, `nat.stunServers`, `rendezvous`) defaults to `[]`.
- `services`, `forwards`, `bridges` and `shares` default to `[]`; names are DNS labels; ranges span ≤256 ports.
  `mode: datagram` requires `udp` in `protocols`. Read once at daemon start (restart to change): `listen`, `discovery`, `nat.upnp`, `nat.natpmp`,
  `relays`, `control`, `mesh`, `proxy.enabled`, `proxy.address`. Everything else applies live, including
  `nat.stunServers` (A9). The table in `docs/configuration.md` ("What applies when") lists every key, and
  `TestDocsConfigAppliesTable` pins the restart set, so changing either means editing both. New sections need no migration (absent = defaults); `version` stays 1.
- **Key reference** (defaults after `init`; `lapis-p2p schema config` has descriptions and types):

  | Key | Default / shape |
  |---|---|
  | `version` | `1` |
  | `device.name` | hostname (≤64 chars) |
  | `listen.addresses` | `["quic://0.0.0.0:P", "tcp://0.0.0.0:P"]`, P random, persisted at init |
  | `listen.strict` | `false` (true = exit when a listener cannot bind; read at start) |
  | `discovery.local.{enabled, intervalSeconds, ipv4Group, ipv6Group}` | `true, 30, "239.192.152.149:24827", "[ff12::4c50:3250]:24827"` |
  | `discovery.global` | `[]` (`https://host/?id=<DeviceID>`) |
  | `nat.{stunServers, upnp, natpmp}` | `[], true, true` |
  | `relays` | `[]` (`relay://host:port/?id=…` or `dynamic+https://…`) |
  | `rendezvous` | `[]` (unused until internet short codes) |
  | `control.http.{enabled, address}` | `false, "127.0.0.1:0"` |
  | `mesh.{enabled, ipv6Prefix, ipv4Cidr, mtu}` | `false, "fd9d:fdd:6c0::/48", "100.112.0.0/16", 1280` |
  | `proxy.{enabled, address}` | `false, "127.0.0.1:19080"` |
  | `peers[]` | `{deviceId, name, addresses: ["dynamic", URLs…], autoAccept, role?, overrides?, introducer?, introducedBy?}`; addresses may include `circuit://<host DeviceID>` |
| `discoveryServer.enabled` | `false` |
| `relayServer.{enabled, maxCircuitsPerPeer, maxBytesPerSec}` | `false, 8, 0` (0 = unlimited; 0 circuits in an old file normalizes to 8) |
| `exitNode.enabled` | `false` (proxy tag) |
| `proxy.exit` | absent = no exit peer; must be a configured peer (removing the peer clears it) |
  | `services[]` | `{name, protocols: ["tcp","udp"], target: "host:port[-last]", allow: [DeviceID], allowAllTrusted, mode?}` |
  | `forwards[]` | `{peer, service, protocols, listen: "127.0.0.1:port[-last]", connectTimeoutSeconds, mode?}` |
  | `shares[]` | `{name, path (absolute), allow: [DeviceID], allowAllTrusted}` (default `[]`) |
  | `transfer.directory` | `""` = `<state dir>/received` (absolute when set) |
  | `app.topics[]`, `app.rateLimitPerPeer` | `[]`, `50`: `{topic, allow: [DeviceID], allowAllTrusted?, roles?: ["restricted"|"full"|"admin"]}` (§8.10) |
  | `bridges[]` | `{name, port, group?, inject?, peers: [DeviceID]}` (empty peers = all connected trusted) |
  | `extensions` | `{}` keyed by reverse-DNS name, opaque |

---

## 10. Coding conventions

- `gofmt` (scoped, §2) and `go vet` clean for every tag set and for `GOOS=windows`. `go mod tidy -diff` clean.
- `log/slog` for logs. Wrap errors with `%w`. Use sentinel errors for conditions callers branch on (`ErrNotCompiled`,
  `ErrNotInitialized`, `ErrAlreadyRunning`, `ErrPathNotFound`...).
- No global mutable state in `pkg/` beyond init-time registration. Long-running services use
  `Run/Serve(ctx) error`, stop on context cancel, and never leak goroutines. In a teardown, **cancel before
  `wg.Wait()`**: combine them in one deferred func, because separate defers run in LIFO order and deadlock.
- Platform code goes in `_linux.go` / `_unix.go` (`!windows`) / `_windows.go` files, never runtime `GOOS`
  switches for syscalls.
- JSON field names are camelCase. Public structs that appear in schemas use `desc:""` / `enum:""` tags, because
  `schema` output is generated from them.
- Tests are table-driven where it helps and use only loopback networking. Unix-socket tests use short temp dirs
  (`os.MkdirTemp("", "lp2p")`) because of the sun_path limit. Security-sensitive code gets negative-path tests.
- Multi-daemon tests live in `pkg/node/*_integration_test.go` and run in the **normal** suite (no build tag; they
  are loopback-only and take seconds). Helpers: `startDaemon` / `startDaemonWith(daemonOpts{mod, paths, …})`,
  `initProfile` (learn a DeviceID before starting), `eventually`, `waitEvent`, `echoTargets`,
  `reserveUDPPorts`, `newLossyUDP` (a loopback UDP relay in front of a QUIC listener that drops a share of
  packets), `waitTransfer`, `daemonOpts.rate`, `daemonOpts.listenHook` (fails binds on purpose). Proxy/mesh tests carry `//go:build mesh && proxy`. A `//go:build integration` tag is
  reserved for future tests that need real networks.
- Tests needing **fixed or adjacent ports** must use `reserveUDPPorts` (or the same pattern): hold every port
  bound at once, release right before the code under test binds, and pick from [20000, 32000), below the OS
  ephemeral ranges. Never pick `:0` and assume `port+1` is free (§12).
- RPC handlers return `control.ReasonError` / `fail(err, fallback)`, never `control.Errorf` (guarded by
  `TestNodeUsesReasonErrors`), and no function returns `*control.Error` as its result type (typed-nil trap; return `error`).
- Commits follow Conventional Commits, with no `Co-Authored-By` trailers. Commit only through the workflow below
  (or when the maintainer asks).

### Workflow (Planner → Worker → Auditor)
Every non-trivial change runs on `dev` as three fresh subagents:
1. **Planner** reads the code and the handover/contract, and writes a file-level plan with the exact tests (by
   name) to `.lapis/plan.json`. No source edits.
2. **Worker** implements the plan strictly in scope, updates `docs/` and §9 of this file with any contract
   change, runs `just verify` until green, and writes `.lapis/change.json` (files, tests added, results). No
   commit.
3. **Auditor** reviews `git diff` against plan, change and this file, runs `just verify` itself, checks that every
   new test appears by name as `--- PASS` in the `go test -v` logs (`scripts/check-test-names.sh`, part of
   verify), and writes `.lapis/audit.json` `{"verdict": "pass"|"fail", "findings": [...]}`.
4. On `pass`, `just ship-push "<conventional message>"` re-verifies, clears the `.lapis` files, commits and pushes
   to `dev`. Flaky tests get a root-cause fix, never a retry.

### Verification checklist (what CI runs)

CI (`.github/workflows/ci.yml`, on push to `dev`/`release` and PRs): **lint** (gofmt, tidy, vet matrix on
ubuntu), **test** matrix `{ubuntu, windows} × {go 1.26.x, stable} × {"", mesh,proxy}` (race only on Linux), then
**build** (`scripts/build.sh`). Locally:
```sh
gofmt -l cmd pkg internal              # must print nothing
go mod tidy -diff
for t in "" mesh,proxy mesh,proxy,webrtc; do go vet -tags "$t" ./...; GOOS=windows go vet -tags "$t" ./...; done
go test -count=1 ./... && go test -count=1 -tags mesh,proxy ./...   # just verify runs all of the above
go test -count=1 -race -tags mesh,proxy ./...     # needs CGO locally
GOTOOLCHAIN=go1.26.0 go test ./...                # declared minimum
scripts/build.sh                                  # all tiers × targets
```

---

## 11. Git and release workflow

- `dev` is the default branch for active work. `release` is the stable branch. Merge `dev` → `release` to release;
  tags `vX.Y.Z` go on `release`.
- GitHub Releases is the binary source of truth: three tiers × {linux/amd64, linux/arm64, windows/amd64} plus
  `SHA256SUMS` (`scripts/build.sh`, which checksums exactly the binaries of its own run). CI uploads the same
  set as artifacts.
- **Release workflow** (`.github/workflows/release.yml`, milestone 8): a pushed `v*` tag runs `ci.yml` (via
  `workflow_call`) first; then it checks the tag matches `vX.Y.Z[-pre]` and is an ancestor of `origin/release`,
  builds every tier with `VERSION=<tag>` into a clean `dist/`, and runs `gh release create --verify-tag
  --generate-notes` with all binaries + `SHA256SUMS` (`--prerelease` when the tag contains `-`). Only the
  release job has `contents: write`. Tag only on the maintainer's instruction.
- The later VPS (`stdiscosrv` + `strelaysrv` + optional rendezvous) is **never compiled in**. It ships as an
  optional config preset a user or parent app opts into.
- Never commit `_upstream/`, `dist/`, binaries, or `.dev-profiles/`.

---

## 12. Platform notes

- **Windows Defender Firewall** keys rules on the **executable path**. The first wildcard listen shows the "Allow
  access" prompt, and **Public** networks block inbound by default. Ship from a stable install path (a versioned
  directory re-prompts on every update), make outbound-only + relay degrade gracefully, and add an opt-in elevated
  `lapis-p2p firewall install` (netsh) later. Loopback binds never prompt.
- **Windows multicast loopback is receive-side.** Winsock applies `IP_MULTICAST_LOOP` to the receiving socket
  (Unix applies it to the sender), and `net.ListenMulticastUDP` turns it **off**. Any multicast receiver
  (beacon now, mDNS later) must turn it back on, or same-host daemons never hear each other on Windows.
  Guarded by `TestLoopbackEnabled`. Multicast tests must **fail**, not skip, when packets don't loop back.
- **Windows clock resolution is coarse** (`time.Now` ticks about every 15.6ms by default). Never assert a
  measured duration is `> 0`. Localhost RTTs can be exactly 0, so "not measured" is a nil pointer, never 0
  (`peers.Status.RTTMillis`).
- **Windows reuses ephemeral ports aggressively.** A port obtained by binding `:0` and closing it is often handed to
  the next auto-bound socket in the system at once, so "port+1 of a just-freed ephemeral port" is routinely taken
  (CI failure: `bind: Only one usage of each socket address … is normally permitted`). Port-range tests must
  reserve adjacent ports **together** and hold them until just before binding (`reserveUDPPorts`, §10).
- **SteamOS:** immutable root, so install to `~/.local/bin` and run as a `systemd --user` unit. If the parent
  launcher is a Flatpak, its `$XDG_RUNTIME_DIR` is sandboxed: use `--home` or a path both sides can reach.
- **Fedora dev boxes:** firewalld's FedoraWorkstation zone allows high ports; other distros may not.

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
