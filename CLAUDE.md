# CLAUDE.md — lapis-p2p

Read this before you change anything in this repository. It holds the decisions that all sessions must keep.
Settled decisions are stated plainly. Change them only with the maintainer's agreement, and update this file in the
same change.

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
  `github.com/quic-go/quic-go` (QUIC, MIT; requires go 1.26), and `github.com/hashicorp/yamux` (MPL-2.0, stream
  multiplexing over TLS-over-TCP, zero dependencies; approved by the maintainer in Phase 2).
- **Approved for upcoming phases** (add to `NOTICE` when they land): `github.com/calmh/xdr`, `github.com/jackpal/go-nat-pmp`, `github.com/huin/goupnp` (or adapted Syncthing `upnp`),
  `github.com/ccding/go-stun`, `github.com/schollz/pake/v3` (or `schollz/pqpake`), `lukechampine.com/blake3`,
  `golang.zx2c4.com/wireguard` (`wireguard` tag only), and `github.com/pion/webrtc/v4` (`webrtc` tag only).
  Ask before adding anything else, especially anything with a large transitive tree.
- Prefer the stdlib where it suffices: `crypto/hkdf`, `crypto/ecdh` and `crypto/rand.Text` are already used.

---

## 4. Build tags and release tiers

| Binary | Tags | Tier name | Contents |
|---|---|---|---|
| `lapis-p2p-core` | *(none)* | `core` | identity, profiles/config, control socket + HTTP API, events; later transport, discovery, relay, NAT, pairing, transfer |
| `lapis-p2p` | `mesh,proxy` | `standard` | core + userspace mesh (gVisor), port forwards, broadcast bridge; later SOCKS5/HTTP CONNECT exit, WebDAV |
| `lapis-p2p-full` | `mesh,proxy,webrtc` | `full` | standard + WebRTC DataChannel gateway |

- `wireguard` is a separate optional tag (later) for a standard WireGuard UDP endpoint, so stock WireGuard clients
  can join. It is not part of any default tier. Any other tag combination reports tier `custom`.
- `proxy`, `webrtc` and `wireguard` are **reserved**: today they only register the tag in `pkg/capabilities`.
  Never list a feature in capabilities before it works.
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
pkg/control/            JSON-RPC 2.0/NDJSON server+client, Unix socket / named pipe, loopback HTTP API
pkg/capabilities/       compiled-feature report and tier; tag_*.go register tagged features
pkg/mesh/               addressing, PacketLink (all tiers); gVisor netstack + Pump (mesh tag) + stubs
pkg/transport/          QUIC + TLS-over-TCP (yamux), DeviceID-pinned mTLS, stream classes, datagrams, shared UDP socket
pkg/discovery/          LAN multicast discovery (beacon + announcement cache, peer.discovered/lost)
pkg/peers/              trusted-peer manager: authorize, dial/backoff, duplicate tie-break, RTT, peer events
pkg/node/               composition root for one profile: Init, Open, Run, RPC methods, RPCSchema
internal/jsonschema/    reflection-based JSON Schema generator (desc:"" and enum:"" struct tags)
internal/lockfile/      per-profile exclusive lock (flock / LockFileEx)
scripts/build.sh        release builds
.github/workflows/ci.yml
```
Future packages: `pkg/nat`, `pkg/relay`, `pkg/pair`, `pkg/transfer`,
`pkg/proxy`, `pkg/webrtc`.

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
| `relay/protocol`, `relay/client` | `pkg/relay` | swap suture/slogutil/osutil for `context` + `log/slog` |
| `beacon` | `pkg/discovery/beacon` | multicast v4 and v6, our groups |
| `discover/global.go`, `discover/local.go` | `pkg/discovery` | own local packet format/magic; the global client is JSON |
| `stun`, `pmp`, `upnp`, `nat` | `pkg/nat` | small option structs instead of `lib/config` |
| `connections/quic_*.go` | `pkg/transport` | transport registry, STUN socket sharing, keepalive 15s, `EnableDatagrams` |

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
- The netstack is **inside our process**. The OS and games **cannot see** mesh addresses. Games reach the mesh
  through local port forwards (`tunnel`) and the broadcast bridge (per-game port profiles). A privileged **TUN
  mode** (Wintun/`CAP_NET_ADMIN`) is a later opt-in.
- **Addressing:** the primary address is IPv6 ULA (`mesh.DeviceIPv6`): `/48` prefix, subnet 0, and a 64-bit IID
  from SHA-256("lapis-p2p mesh iid v1" ‖ DeviceID), so no coordination is needed. The secondary IPv4 address is
  `mesh.IPv4Candidate(cidr, id, attempt)`, a hash into the configured range that skips network/broadcast.
  Collisions are resolved by moving to the next attempt, negotiated over the mesh session (Phase 6). Until then,
  `v1.status` reports only the *candidate*.
- `wireguard-go` stays optional (later `wireguard` tag), solely for a standard WireGuard UDP endpoint.

### 8.3 Pairing
- PAKE (`schollz/pake/v3`, or `schollz/pqpake` CPace+ML-KEM as croc v11 uses) needs a **rendezvous** for short
  codes. `stdiscosrv` can't provide one. Modes:
  1. **LAN:** the beacon carries `H(code-derived room id)`; PAKE then runs over a direct connection.
  2. **Invite token:** a copyable/QR string with the DeviceID, a one-time secret and optional address hints. No
     server.
  3. **Internet short codes:** an optional configurable rendezvous (`config.rendezvous`, empty by default; later a
     VPS service).
- PAKE confirmation is **channel-bound**: MAC over `ExportKeyingMaterial("lapis-p2p pair", ...)` and both
  DeviceIDs.

### 8.4 Transfer
- FastCDC (gear hash, ~16/64/256 KiB min/avg/max) for chunk boundaries. **BLAKE3** for chunk IDs and the file root
  (`lukechampine.com/blake3`, which has Bao for verified streaming from untrusted swarm sources).

### 8.5 Discovery extras
- mDNS comes later. It overlaps the beacon, and port 5353 is shared with avahi and the Windows DNS client, so use
  SO_REUSEADDR/SO_REUSEPORT and never bind exclusively.


### 8.6 Transport, LAN discovery and peers (Phase 2)
- TLS 1.3 only, `RequireAnyClientCert`, Ed25519-only peer certs, self-connections refused, and
  **session tickets disabled** so resumption can never skip the pinning callback. ALPN is checked after the
  handshake on both QUIC and TCP. The `Authorizer` callback is the single point where pairing (Phase 4) will add a
  temporary exception; today only configured peers pass, in both directions.
- Connection setup: the dialer opens the control stream and both sides exchange a JSON `hello`
  (`deviceName`, `version`, `tier`) with a 10s handshake timeout. Control messages are uint32-length-prefixed
  JSON `{type, id, data}` (max 1 MiB). Packet-stream frames are uint16-length-prefixed.
- **Duplicate connections** (simultaneous dial) resolve without negotiation: keep the connection *dialed by the
  smaller DeviceID*.
- Peer states: `disconnected`, `dialing`, `connected-lan` (remote IP loopback/private/link-local),
  `connected-wan`, `relayed` (reserved for Phase 3). Dial order: QUIC before TCP, static addresses before
  discovered. Backoff 1s→2m doubling with ±20% jitter; LAN discovery of a trusted peer resets it.
- LAN packet: magic `0x4C503250` ("LP2P") + version byte `1` + JSON `{id, addresses, instance}`, ≤1400 bytes,
  ≤16 addresses. Unspecified listen hosts are announced as-is (receiver substitutes the source IP) plus concrete
  interface addresses. Receivers reject hostnames, and loopback addresses from other machines. Devices expire
  after 3× interval (`peer.lost`); a new `instance` means a restart and re-fires `peer.discovered`. Beacons skip
  loopback and point-to-point interfaces (e.g. `tailscale0`), which also keeps announcements off VPN tunnels.
  Missing multicast is a warning, not an error.
- Listen and discovery settings are read at daemon start (restart to change); the peer list applies live.
- Config stays **JSON** (`config.json`). TOML was suggested in the Phase 2 brief, but strict unknown-field
  rejection, JSON Pointer editing and schema generation all depend on JSON; switching needs maintainer agreement.
- Tests use loopback listeners and a random multicast port on the real group addresses, never the default port,
  so they don't interact with running daemons. The dev machine runs Tailscale (`100.x`, `fd7a:115c:a1e0::/48`),
  which confirms the §6 non-collision rules matter in practice.
---

## 9. Control plane contracts (IPC / CLI / config) — implemented in Phase 1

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
- Error codes: the JSON-RPC standard set plus `-32001` notCompiled, `-32002` conflict, `-32003` unavailable.
- Events: after `v1.events.subscribe {types?, buffer?}` the server pushes
  `{"jsonrpc":"2.0","method":"v1.event","params":<Event>}`. Notifications may arrive before the subscribe response.
- Methods: `v1.methods`, `v1.status`, `v1.capabilities`, `v1.config.get|set|unset|replace`,
  `v1.daemon.shutdown`, `v1.events.subscribe|unsubscribe`; Phase 2: `v1.peers.list|add|remove|ping`,
  `v1.discovery.lan`. `v1.status` includes `listen` (bound URLs with real ports), `lanDiscovery`,
  `peersConnected`, `peersTotal`. Embedders may add methods via `Node.Mux()` in their own
  `vN.<app>.` namespace.

### HTTP API (optional, `control.http.enabled`, default off)
- Binds loopback only (non-loopback is refused at both validation and listen). `POST /v1/rpc` takes one JSON-RPC
  request. `GET /v1/events?types=a,b.*` is an NDJSON stream.
- Requires `Authorization: Bearer <api-token>`. **Any `Origin` header → 403.** **`Host` must be the bound loopback
  address** (DNS rebinding defence).

### Events (`pkg/events`)
- Envelope `{seq, time, type, data}`. `seq` increases by one per published event; a gap means the subscriber was
  slow. A slow subscriber then gets `events.dropped {count}` (seq 0) before its next event. Publish never blocks.
- Current types: `daemon.started` (now with `listenAddresses`), `daemon.stopping`, `config.changed`,
  `events.dropped`, `peer.discovered`, `peer.lost`, `peer.connected`, `peer.disconnected`, `peer.rejected`. Types and fields are a
  public contract: add freely, never rename or remove without bumping `version.EventsSchema`.

### CLI
- Commands: `init`, `daemon [--init]`, `status`, `config show|get|set|unset|path|validate`,
  `peers [list] | add <id> [--name] [--addr ...] [--no-discovery] [--auto-accept] | remove <id>`,
  `events [-t types]`, `capabilities`, `schema [all|config|events|rpc|capabilities]`, `version`.
  `peers add/remove` go through the daemon when it holds the lock, otherwise edit config offline (same rule as
  `config set`). Later: `pair`, `send`, `pull`, `tunnel`, `proxy`. Don't add stub commands before they work.
- `--json`: stdout carries **only** machine output, either one JSON object or NDJSON for streams (`daemon --json`
  streams every event, `events --json`). Logs go to stderr (JSON-formatted in `--json` mode). Errors in `--json`
  mode are `{"error":{"kind","exitCode","message"}}` on stdout, even for parse errors.
- **Exit codes (stable):** 0 ok, 1 error, 2 usage, 3 daemon not running, 4 not compiled in, 5 auth/pairing failed,
  6 profile not initialized, 7 daemon already running, 8 invalid config/params. Pinned by
  `cmd/lapis-p2p/main_test.go`.
- `config set PATH VALUE`: VALUE is JSON; anything that isn't valid JSON is treated as a string. PATH is dotted
  (`mesh.enabled`, `peers.0.name`, `peers.-` to append) or a JSON Pointer (`/extensions/com.example.app`, needed
  for keys containing dots).

### Config (`pkg/config`)
- A single JSON file, `"version": 1`. Migrations live in `migrations[n]` (n→n+1); never edit an old one. A newer
  file version gives `ErrNewerVersion`.
- **Unknown fields are rejected.** Embedders keep their data under `extensions` (keys reverse-DNS, opaque to us).
- Writes are atomic (temp + fsync + rename) and always validated. `Validate` returns all problems as
  `*FieldError{Path, Message}` joined.
- Every endpoint list (`discovery.global`, `relays`, `nat.stunServers`, `rendezvous`) defaults to `[]`.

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
  (`os.MkdirTemp("", "lp2p")`) because of the sun_path limit. Integration tests go behind `//go:build integration`.
  Security-sensitive code gets negative-path tests.
- Commits follow Conventional Commits. Do not commit unless asked.

### Verification checklist (what CI runs)
```sh
gofmt -l cmd pkg internal              # must print nothing
go mod tidy -diff
for t in "" mesh,proxy mesh,proxy,webrtc; do go vet -tags "$t" ./...; GOOS=windows go vet -tags "$t" ./...; done
go test -count=1 ./... && go test -count=1 -tags mesh,proxy ./...
go test -count=1 -race -tags mesh,proxy ./...     # needs CGO locally
GOTOOLCHAIN=go1.26.0 go test ./...                # declared minimum
scripts/build.sh                                  # all tiers × targets
```

---

## 11. Git and release workflow

- `dev` is the default branch for active work. `release` is the stable branch. Merge `dev` → `release` to release;
  tags `vX.Y.Z` go on `release`.
- GitHub Releases is the binary source of truth: three tiers × {linux/amd64, linux/arm64, windows/amd64} plus
  `SHA256SUMS` (`scripts/build.sh`). CI uploads the same set as artifacts. A tag-triggered release workflow is
  still to do.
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
3. **Internet reachability:** STUN on the QUIC socket, UPnP/NAT-PMP, global discovery client, relay client,
   connection ranking (LAN > direct > relay).
4. **Pairing:** invite tokens, LAN PAKE, channel binding, `pair`.
5. **Transfer:** FastCDC + BLAKE3 manifests, `send`/`pull`, resume, multi-source, low-priority bulk connection.
6. **Mesh (`mesh`):** packet router (datagrams + stream fallback), IPv4 collision negotiation, `tunnel` port
   forwards, broadcast bridge with game profiles.
7. **Proxy (`proxy`):** SOCKS5 / HTTP CONNECT exit, WebDAV/Range.
8. **Extras:** mDNS, WebRTC gateway (`webrtc`), privileged TUN mode, standard WireGuard endpoint (`wireguard`),
   firewall helper, internet rendezvous, tag-triggered release workflow.
