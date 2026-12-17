# Reference: tiers, layout, network, Syncthing map, platform notes

Moved from CLAUDE.md on 2026-12-17; CLAUDE.md links here. Settled: change only with the maintainer's agreement.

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
pkg/appmsg/             app messages: send with ack/nack, receiver (rate limit, topic check, dedupe, counted publish), persistent queue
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

---

## Archive: full former text of sections kept in compressed form in CLAUDE.md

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
GOTOOLCHAIN=go1.26.0 go test ./...                # declared minimum (both tag sets)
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
