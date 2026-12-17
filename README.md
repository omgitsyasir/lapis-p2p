# lapis-p2p

**Connect your own devices directly: no accounts, no servers, no port-forwarding guides, and no VPN slot taken.**

`lapis-p2p` is a small, decentralized peer-to-peer networking engine and application-tunneling daemon in pure
Go. A laptop, a Steam Deck and a home server pair once, then reach each other's self-hosted services, LAN
games and files, on the same LAN or across the internet.

[![License: MPL-2.0](https://img.shields.io/badge/license-MPL--2.0-blue.svg)](LICENSE)
![Go 1.26+](https://img.shields.io/badge/go-1.26%2B-00ADD8.svg)
![Platforms](https://img.shields.io/badge/platforms-Linux%20%C2%B7%20SteamOS%20%C2%B7%20Windows-lightgrey.svg)
![CGO_ENABLED=0](https://img.shields.io/badge/CGO__ENABLED-0-success.svg)

It ships as a **Go library**, a **daemon** (one per profile) and a **CLI**: a static binary that never needs
root or admin rights.

---

## Why lapis-p2p

- **Zero infrastructure by default.** Devices on one LAN find and pair with each other with nothing else. Across
  the internet it uses what is already there (UPnP/NAT-PMP, hole punching, invite links carrying addresses), or
  servers *you* choose. Every endpoint list is empty by default.
- **Leaves your system network alone.** No TUN device, routes or DNS changes. An existing VPN keeps working;
  only traffic an app sends to a `lapis-p2p` loopback port is tunnelled.
- **Secure by construction.** Ed25519 identities pinned in mutual TLS 1.3, PAKE pairing bound to the TLS
  channel, relays that only see ciphertext, least-privilege roles for every peer.
- **Built to be embedded.** Per-profile isolation, a JSON-RPC control socket, NDJSON events, JSON Schemas for
  every contract, stable exit codes, and an in-process Go API.
- **Small and polite.** ~14 MB RSS idle (core). Ports, multicast groups and address ranges are chosen never to
  collide with Syncthing or Tailscale.

## How it fits together

```
   Laptop                                                   Home server
 ┌──────────────────────────────┐                         ┌──────────────────────────────┐
 │ browser → 127.0.0.1:2283 ──┐ │                         │ ┌─→ Immich 127.0.0.1:2283    │
 │ game    → UDP bridge ──────┤ │   one pinned-mTLS       │ ├─→ LAN game broadcast        │
 │ curl    → SOCKS5 :19080 ───┤ │   QUIC connection       │ ├─→ mesh netstack / exit      │
 │ app     → pkg/lapis ───────┼─┼─══ (TCP / relay ══════──┼─┤                             │
 │ transfers ◄────────────────┘ │    fallback)            │ └── shares / transfers        │
 └───────────────┬──────────────┘                         └──────────────┬───────────────┘
                 │   LAN beacon · STUN · UPnP/NAT-PMP · hole punching      │
                 └──── optional: your discovery server, relay, or a peer ──┘
                        that hosts discovery / relay circuits / an exit
```

## Features

| | |
|---|---|
| 🔑 **Identity & pairing** | Ed25519 DeviceIDs, LAN short codes (`5460-W1Z9-ESWS`), single-use `lapis://pair` invites |
| 🌐 **Connectivity** | QUIC with TCP fallback, LAN multicast discovery, STUN, UPnP/NAT-PMP, coordinated hole punching, automatic upgrade to direct QUIC, `stdiscosrv`/`strelaysrv`-compatible discovery and relays |
| 🔌 **Service tunnels** | expose a local port (range) to chosen peers; connect it to a loopback port with on-demand wake-up; UDP in reliable or real-time datagram mode |
| 🎮 **LAN games** | broadcast/multicast discovery bridge; userspace mesh with negotiated IPv4/IPv6 addresses (`standard`) |
| 🧦 **Proxy** | loopback SOCKS5 (CONNECT + UDP ASSOCIATE) and HTTP proxy to `<service>.<peer>.lapis`, mesh addresses, or through an exit peer with remote DNS |
| 📦 **Transfers** | FastCDC + BLAKE3 chunking, resume, delta sync, shares, consent, **multi-source swarming** from every peer holding identical content |
| 👥 **Roles & hosting** | `restricted` / `full` / `admin` roles with overrides, introducers, remote admin, peer-hosted discovery and blind relay circuits with per-peer rate caps, exit node |
| 🧩 **Embedding** | `pkg/lapis`, JSON-RPC 2.0 control socket, optional loopback HTTP API, NDJSON events, `schema` and `capabilities` |

## Quickstart

```console
# on each device
$ lapis-p2p init --name "Home Server"
$ lapis-p2p daemon &

# pair (same LAN)
server$ lapis-p2p pair
Pairing code: 5460-W1Z9-ESWS
laptop$ lapis-p2p accept 5460-W1Z9-ESWS

# reach the server's Immich from the laptop
server$ lapis-p2p expose --name immich --target 127.0.0.1:2283 --allow <laptop DeviceID>
laptop$ lapis-p2p connect home-server immich --listen 127.0.0.1:12283 --persist
laptop$ xdg-open http://127.0.0.1:12283

# fetch a shared folder from several peers at once
laptop$ lapis-p2p pull home-server builds/v42 --auto-sources --wait
```

Across the internet: `lapis-p2p pair --invite` and send the `lapis://pair?…` link over a channel you trust.
The full walkthrough is in the [CLI reference](docs/cli-reference.md#walkthrough).

## Build

Go 1.26+, no C toolchain.

| Tier | Tags | Adds |
|---|---|---|
| `core` | *(none)* | everything except the mesh and proxy |
| `standard` | `mesh,proxy` | userspace mesh, SOCKS5/HTTP proxy, exit node |
| `full` | `mesh,proxy,webrtc` | WebRTC gateway (reserved) |

```sh
CGO_ENABLED=0 go build -tags mesh,proxy -o lapis-p2p ./cmd/lapis-p2p
scripts/build.sh                 # all tiers × linux/amd64, linux/arm64, windows/amd64 + SHA256SUMS
```

Release binaries for every tier and platform are attached to each
[GitHub Release](https://github.com/omgitsyasir/lapis-p2p/releases) with `SHA256SUMS`.

## Documentation

| Document | What's in it |
|---|---|
| [Architecture](docs/architecture.md) | identity, transport, NAT traversal, pairing, services, mesh, proxy & exit, transfers & swarming, roles, security model |
| [CLI reference](docs/cli-reference.md) | every command and flag, walkthrough, exit codes, JSON-RPC methods, events |
| [Configuration](docs/configuration.md) | every config key, defaults, what applies live, examples |
| [Embedding](docs/embedding.md) | `pkg/lapis`, the control socket from any language, contracts and stability |
| [Deployment](docs/deployment.md) | build tiers, releases, systemd / SteamOS / Windows, ports, self-hosted infrastructure |
| [CLAUDE.md](CLAUDE.md), [docs/agents/](docs/agents/) | contributor rules; settled design decisions and every public contract |

## Status

Feature-complete for its first release. Protocol, RPC, event and config contracts are versioned
(`lapis-p2p/1`, control API `v1`, config `version: 1`). Next up: per-game bridge profiles, mDNS, an optional
privileged TUN mode, a standard WireGuard endpoint and a WebRTC gateway.

## License

[MPL-2.0](LICENSE). Third-party code and dependencies are listed in [NOTICE](NOTICE).
