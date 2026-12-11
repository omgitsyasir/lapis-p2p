# Deployment

Building, installing and running `lapis-p2p`, and the infrastructure you may optionally add.

## Build tiers

Go **1.26** or newer, no C toolchain (`CGO_ENABLED=0`).

| Binary | Tier | Build tags | Contents |
|---|---|---|---|
| `lapis-p2p-core` | `core` | *(none)* | identity, profiles, control plane, transport, LAN + global discovery, NAT traversal, relays, pairing, services + forwards, bridge, transfers (multi-source), roles, peer-hosted discovery + relay, `pkg/lapis` |
| `lapis-p2p` | `standard` | `mesh,proxy` | core + userspace mesh + loopback SOCKS5/HTTP proxy + exit node (TCP and UDP) |
| `lapis-p2p-full` | `full` | `mesh,proxy,webrtc` | standard + WebRTC gateway (**reserved; adds nothing yet**) |

Any other combination builds and reports tier `custom`.

```sh
CGO_ENABLED=0 go build -o lapis-p2p ./cmd/lapis-p2p                    # core
CGO_ENABLED=0 go build -tags mesh,proxy -o lapis-p2p ./cmd/lapis-p2p   # standard

scripts/build.sh                     # every tier × linux/amd64, linux/arm64, windows/amd64 → dist/
scripts/build.sh core standard       # some tiers
TARGETS="linux/amd64" VERSION=v1.0.0 scripts/build.sh standard
```

Binaries are named `lapis-p2p-core_<version>_<os>_<arch>`, `lapis-p2p_…` and `lapis-p2p-full_…`, embed the
version, commit and build date, and `dist/SHA256SUMS` covers exactly the binaries of that run.

## Releases

- `dev` is the working branch, `release` the stable one; tags `vX.Y.Z` (or `vX.Y.Z-rc.N`) go on `release`.
- Pushing a tag runs `.github/workflows/release.yml`: the full CI (lint, test matrix, build) runs first; then
  the release job checks that the tag is a valid version on `release`, builds every tier and target with that
  version, and publishes a GitHub Release with all binaries and `SHA256SUMS`. Tags containing `-` are marked
  as pre-releases.
- Verify a download: `sha256sum -c SHA256SUMS --ignore-missing`.

## Running as a service

### Linux / SteamOS (`systemd --user`)

SteamOS has an immutable root, so install to `~/.local/bin`:

```ini
# ~/.config/systemd/user/lapis-p2p.service
[Unit]
Description=lapis-p2p daemon
After=network-online.target

[Service]
ExecStart=%h/.local/bin/lapis-p2p daemon --init
Restart=on-failure

[Install]
WantedBy=default.target
```

```sh
systemctl --user enable --now lapis-p2p
loginctl enable-linger "$USER"     # optional: keep running while logged out
```

If a parent launcher runs as a Flatpak, its `$XDG_RUNTIME_DIR` is sandboxed: use `--home` with a path both
sides can reach.

### Windows

Run `lapis-p2p.exe daemon --init` at logon (a Task Scheduler task "At log on", or started by your app).
Windows Defender Firewall prompts once per **executable path** for inbound access, and blocks inbound on
*Public* networks by default; install to a stable path (a versioned directory re-prompts on every update).
Loopback ports never prompt. Without inbound access, outbound connections, hole punching and relays still work.

### Several instances

Each `--profile` (and `--home`) is a separate identity with its own daemon; profiles never share ports or
sockets.

## Network requirements

| Traffic | Port | Needed for |
|---|---|---|
| QUIC + TCP listener | random P in [20000, 60000) (`listen.addresses`) | inbound connections |
| LAN beacon | UDP multicast `239.192.152.149:24827`, `[ff12::4c50:3250]:24827` | LAN discovery and pairing |
| UPnP / NAT-PMP | SSDP `239.255.255.250:1900`, gateway `:5351` | automatic router port mapping |
| Loopback | forwards, proxy `127.0.0.1:19080`, HTTP API | local apps only |

None of these collide with Syncthing (`:22000`, `:21027`) or Tailscale (`100.64.0.0/10` in the OS,
`fd7a:115c:a1e0::/48`). The mesh exists only inside the daemon, so its addresses never reach the OS routing
table.

## Self-hosted infrastructure

All optional; every default list is empty.

### Use one of your own devices

The simplest setup: one device with a reachable port (a home server, a VPS running `lapis-p2p`) helps the
others.

```sh
lapis-p2p config set discoveryServer.enabled true   # lookups + coordinated hole punching
lapis-p2p config set relayServer.enabled true       # blind circuits when no direct path works
lapis-p2p config set relayServer.maxBytesPerSec 5000000
lapis-p2p peer role laptop full                     # or: peer set laptop --override canRelay=true
lapis-p2p peer set home-server --introducer         # on the laptop: learn peers from the server
```

Peers with `"dynamic"` addresses then find each other through the host, and connect through it as
`circuit://<host DeviceID>` when needed. The rate cap is per requesting peer and direction, shared by all of
its circuits.

### Exit node

On the exit device: `lapis-p2p config set exitNode.enabled true` and give the peers `full` or `canExit`. Add
`allowLAN` only for peers that may reach the exit's LAN and loopback. On the client: enable the proxy and run
`lapis-p2p exit use <peer>`. TCP (SOCKS5 CONNECT, HTTP) and UDP (SOCKS5 UDP ASSOCIATE) go through the exit;
names are resolved there.

### Syncthing-compatible servers

`lapis-p2p` speaks the protocols of the self-hostable Syncthing servers, never Syncthing's public pool:

| Server | Config |
|---|---|
| `stdiscosrv` | `discovery.global: ["https://disco.example.net/?id=<server DeviceID>"]` |
| `strelaysrv` | `relays: ["relay://relay.example.net:22067/?id=<relay DeviceID>"]` (add `&token=…` for private relays) |
| any STUN server | `nat.stunServers: ["stun.example.net:3478"]` |

Pin servers with `?id=` so nothing is sent to an impostor. The relay sees only ciphertext.

## Upgrading

Config, identity and transfer state are forward-migrated on load; a binary refuses a config written by a newer
version instead of damaging it. Unfinished transfers resume after a restart.
