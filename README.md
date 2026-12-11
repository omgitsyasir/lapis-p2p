# lapis-p2p

A small, decentralized peer-to-peer networking engine and application-tunneling daemon, written in pure Go.

`lapis-p2p` connects your own devices (a laptop, a Steam Deck, a home server) directly to each other. It lets
them reach each other's self-hosted services and LAN games without:

- a domain name;
- a reverse proxy;
- a port-forwarding guide;
- a central account;
- taking over the operating system's VPN slot.

It ships as a Go library, a long-running daemon (one per *profile*) and a CLI. It runs on Linux (including
SteamOS) and Windows as a static binary (`CGO_ENABLED=0`) and never needs root or admin rights.

> **Status:** pre-release and experimental. The protocol, RPC, event and config contracts are versioned
> (`lapis-p2p/1`, control API `v1`, config `version: 1`), but there are no tagged releases yet: build from
> source.

License: [MPL-2.0](LICENSE). Third-party code and dependencies are listed in [NOTICE](NOTICE).

---

## Contents

- [Design philosophy](#design-philosophy)
- [How it works](#how-it-works)
- [Building](#building)
- [Quickstart](#quickstart)
- [CLI reference](#cli-reference)
- [Configuration](#configuration)
- [Embedding](#embedding)
- [Security model](#security-model)
- [Roadmap](#roadmap)

---

## Design philosophy

- **No servers required, no endpoints baked in.**
  - Two devices on the same LAN find and pair with each other with no infrastructure at all.
  - To cross the internet you can rely on what is already there (UPnP/NAT-PMP on your router, a pairing invite
    that carries addresses), or point it at servers you choose. Discovery, STUN and relay endpoints come only
    from config, and every default list is empty.
- **Small.** On Linux amd64, an idle daemon with no peers measured about **14 MB RSS** for the `core` tier and
  about **17 MB** for the `standard` tier with mesh and proxy enabled. Binaries are roughly 20–25 MB before
  stripping.
- **Doesn't touch the system network.**
  - No TUN device, no routes and no DNS changes.
  - An existing VPN (WireGuard, Tailscale, a corporate client) keeps working untouched.
  - The only traffic that goes through `lapis-p2p` is traffic an app sends to one of its loopback ports.
- **Embeddable.** A parent app (the Lapis game launcher was the first) drives everything through:
  - per-profile isolation (`--profile`, `--home`);
  - a JSON-RPC control socket;
  - `--json` / NDJSON output;
  - machine-readable `schema` and `capabilities`;
  - stable exit codes.
- **Coexists with Syncthing and Tailscale.**
  - Its ports, multicast groups, ALPN and mesh address ranges are chosen not to collide with either.
  - It reuses Syncthing's networking *ideas* and is compatible with self-hosted `stdiscosrv` / `strelaysrv`, but
    never defaults to Syncthing's public infrastructure.

---

## How it works

### Cryptographic identity (`DeviceID`)

- Each profile owns one **Ed25519 self-signed X.509 certificate** (20-year lifetime), stored as `cert.pem` and
  `key.pem` (mode 0600).
- Its **DeviceID** is the SHA-256 of the certificate (DER), written in Base32 with Luhn check characters, in the
  same style as Syncthing:

  ```
  LB7ITFU-BZ3KBJM-UCT2XPQ-5CYCFUN-ZOSVVR3-ESQTFDA-4KRJ36B-L4HBWAG
  ```

  The first group (`LB7ITFU`) is the *short ID* used in listings.
- Peers authenticate with **mutual TLS 1.3 and certificate pinning**. There are no CAs and no hostnames: a
  connection is accepted only if the SHA-256 of the remote certificate is a DeviceID in your trusted-peer list.
- TLS session tickets are disabled, so resumption can never skip that check.
- Subkeys for other protocols are derived with HKDF; the identity key is never reused directly.

### Transport and NAT traversal

- **QUIC over UDP** (`quic-go`) is the preferred transport, with QUIC datagrams enabled. All traffic between two
  devices shares one connection, and each stream starts with a class byte that sets its priority:

  | Class | Byte | Urgency |
  |---|---|---|
  | control | 1 | 0 |
  | mesh packets | 2 | 1 |
  | service tunnels | 4 | 2 |
  | bulk | 3 | 5 |

- **TLS-over-TCP with `yamux`** multiplexing is the fallback where UDP is blocked.
- **LAN discovery:** devices announce themselves by multicast on `239.192.152.149:24827` and
  `[ff12::4c50:3250]:24827`. That deliberately avoids Syncthing's `:21027`.
- **NAT traversal:**
  - RFC 5389 **STUN** runs on the same UDP socket as the QUIC listener, so the mapped address is the one peers
    actually reach.
  - **NAT-PMP** and **UPnP IGD** open a port on your router (both on by default; they talk only to the default
    gateway).
- **Coordinated hole punching:**
  - Two connected peers exchange their STUN-mapped addresses over the control stream and dial each other at the
    same moment.
  - A background **upgrade loop** keeps trying to move a connection that is on TCP or a relay onto direct QUIC.
  - Open tunnels survive the switch.
- **Transport ranking:** QUIC > TCP > relay. When both sides dial at once, the duplicate connections resolve the
  same way on both ends without negotiation.
- **Global discovery (optional):** a client for `stdiscosrv`-compatible servers you configure. It announces and
  looks up over HTTPS with mTLS, and the server's DeviceID is pinned in the handshake.
- **Relay fallback (optional):** a client for `strelaysrv`-compatible relays you configure. Your normal
  DeviceID-pinned TLS runs *inside* the relayed byte stream, so the relay only ever sees ciphertext.

### Pairing

Pairing makes two devices trust each other without copying DeviceIDs by hand. It uses a password-authenticated
key exchange (SPAKE2-style, `schollz/pake/v3` on P-256) with both DeviceIDs bound in. Confirmation MACs are
bound to the TLS session through a TLS exporter, so a code can't be relayed into another connection.

- **LAN short code** `RRRR-XXXX-XXXX`: a 4-digit room plus a 40-bit secret.
  - Only a hash of the room number is broadcast; the secret never leaves either device.
  - A session ends after 3 wrong guesses.
- **Invite URI** `lapis://pair?…`:
  - Single use; works across the internet with no server.
  - It carries the host's DeviceID, a session key, the secret and the host's addresses.

### Application tunneling and split traffic

The core use case is reaching a service on another device as if it were local:

```
 laptop                                          home server
 ┌───────────────────────────┐                   ┌───────────────────────────┐
 │ browser / app             │                   │ Immich on 127.0.0.1:2283  │
 │   → 127.0.0.1:2283 ───────┼── QUIC (mTLS) ────┼──→ lapis-p2p → 127.0.0.1 │
 │     (lapis-p2p forward)   │   service stream  │      (allow-list check)   │
 └───────────────────────────┘                   └───────────────────────────┘
```

- **`expose`** (on the server) publishes a local `host:port` or port range, for TCP and/or UDP, to an
  allow-list of peers.
  - Each connected peer is sent a *manifest* listing only the services it may use.
  - The manifest is a hint for UIs; access is checked again on every connection.
- **`connect`** (on the client) binds a **loopback-only** port (`127.0.0.1`).
  - Each local TCP connection, or each UDP client address, becomes one service stream to the peer.
  - Port *i* of a local range maps to port *i* of the remote range.
- **On-demand wake-up:** if the peer isn't connected when an app opens the local port, `lapis-p2p` dials it
  right away and holds the app's connection until the session is up (30 s by default, `--timeout`).
- **Datagram mode for real-time UDP** (`--mode datagram`). By default a UDP session rides a reliable, ordered
  stream, so one lost packet delays every packet behind it. In datagram mode the payloads travel as
  unreliable QUIC datagrams instead: a lost packet is simply lost, as on a LAN, and later ones are never held
  back. The service can announce datagram mode as the default for its forwards; a forward can override it.
  Payloads too big for a datagram, and connections over TCP or a relay (which have no datagrams), fall back to
  the stream automatically. Peers that predate datagram mode keep using streams.

**Split traffic.** Nothing changes the OS routing table. Only traffic an app sends to a `lapis-p2p` loopback port
(or to its proxy) goes through the tunnel. Everything else uses the normal network path as before, including
CDN downloads, media URLs and connections an app makes to other hosts. An existing system VPN stays in charge
of its own traffic.

**UDP LAN broadcast bridge** (core).
- Many LAN games find each other by broadcast or multicast on a fixed UDP port. A bridge captures those
  discovery packets from local apps and carries them to your peers, which re-emit them on their own LAN
  segment. Unicast replies travel back to the original sender.
- The capture socket shares the port (`SO_REUSEADDR`, plus `SO_REUSEPORT` on Unix), so the game must not bind it
  exclusively.
- Limits: 200 packets/s each way, 8 KiB per packet, local senders only, with loop protection.
- The bridge handles discovery only. Gameplay traffic to the host that was found needs a forward or the mesh.

**Userspace mesh** (`mesh` build tag).
- Every device gets addresses in a private range: a ULA in `fd9d:fdd:6c0::/48` (derived from its DeviceID, so
  no coordination is needed) and an IPv4 address in `100.112.0.0/16` (configurable).
- The device runs an in-process **gVisor netstack**. Raw IP packets travel as QUIC datagrams, or in a framed
  stream over TCP and relays.
- Packets whose source address doesn't belong to the sending peer are dropped.
- **Exposed services answer on the mesh too.** Each TCP/UDP service port is also accepted on the device's own
  mesh addresses. The caller is identified by its mesh source address (trustworthy thanks to the
  anti-spoofing check) and the same allow-list applies.
- **IPv4 addresses are negotiated.** IPv4 ranges are small, so two devices can hash to the same address. Each
  device announces its IPv4 address to its peers; when two claim the same one, the device with the larger
  DeviceID moves to its next candidate and announces again (`mesh.ipv4.changed` event). `status` shows the
  address in use.
- Because the netstack lives inside the daemon, the OS can't see these addresses. Apps reach them through the
  proxy below, and embedders through the Go API.

**Local SOCKS5 / HTTP proxy** (`proxy` build tag).
- One loopback port (default `127.0.0.1:19080`) speaks SOCKS5 (CONNECT, no auth) and HTTP (CONNECT and plain
  `http://` requests).
- It resolves:

  | Destination | Goes to |
  |---|---|
  | `<service>.<peer>.lapis[:port]` | that service on that peer |
  | `<peer>.lapis:<port>` | a TCP service whose range covers the port, otherwise the peer's mesh address |
  | a mesh IPv6/IPv4 address | that peer's netstack, including its exposed services |

  `<peer>` is the peer's name as a DNS label ("Home Server" → `home-server`), its full DeviceID, or its short
  ID.
- **Every other destination is refused** (SOCKS5 "not allowed", HTTP 403). It is never an open proxy.

**Files and game saves** (core).
- `send` offers a file or directory to a peer; `pull` fetches from a folder a peer *shares*.
- Files are cut into content-defined chunks (FastCDC, 64 KiB–1 MiB, about 256 KiB on average), each named by
  its BLAKE3 hash. The receiver fetches only the chunks it lacks, asking with a bitmap:
  - **Resume:** after a disconnect or a restart, verified chunks are kept and never fetched again.
  - **Delta sync:** when the file already exists at the destination (an older save), its unchanged chunks
    are copied locally. Changing one byte of a large file sends about one chunk.
- Chunks travel on low-priority bulk streams, so transfers never starve control or real-time traffic on the
  same connection.
- Each file is written to `<name>.lapis-tmp`, verified as a whole against its BLAKE3 hash, then renamed into
  place. Progress is kept under the profile's state directory.
- Receiving needs consent: approve with `approve <id>`, unless the sender is a peer marked `autoAccept`, or
  you pulled it yourself.

---

## Building

Requirements: Go **1.26** or newer. No C toolchain (`CGO_ENABLED=0`).

| Tier | Build tags | Contents |
|---|---|---|
| `core` | *(none)* | identity, profiles, control socket + HTTP API, events, transport, LAN + global discovery, NAT traversal, relay, pairing, services + port forwards, broadcast bridge |
| `standard` | `mesh,proxy` | core + userspace mesh (gVisor netstack + router) + loopback SOCKS5/HTTP proxy |
| `full` | `mesh,proxy,webrtc` | standard + WebRTC gateway (**`webrtc` is reserved and adds nothing yet**) |

Any other tag combination (for example `-tags mesh` alone) builds fine and reports tier `custom`.
`lapis-p2p capabilities` shows what a binary contains.

```sh
# Single binary for this machine
CGO_ENABLED=0 go build -o lapis-p2p ./cmd/lapis-p2p                       # core
CGO_ENABLED=0 go build -tags mesh,proxy -o lapis-p2p ./cmd/lapis-p2p      # standard

# Release set: every tier × linux/amd64, linux/arm64, windows/amd64 → dist/ + SHA256SUMS
scripts/build.sh                    # all tiers
scripts/build.sh core standard      # some tiers
TARGETS="linux/amd64" scripts/build.sh standard
```

`scripts/build.sh` names binaries `lapis-p2p-core_<version>_<os>_<arch>`, `lapis-p2p_…` (standard) and
`lapis-p2p-full_…`, and embeds the version, commit and build date.

A build without mesh or proxy support still accepts the related config. The daemon logs a warning and runs
without the feature, and `v1.status` reports `meshRunning: false` and no `proxyAddress`. (Exit code 4 and RPC
error `-32001` are reserved for "not compiled in".)

---

## Quickstart

The examples use two devices: a **laptop** and a **home server**. The output shown is real.

### 1. Initialize and start

On each device:

```console
$ lapis-p2p init --name "Home Server"
Initialized profile "default"
Device ID: LB7ITFU-BZ3KBJM-UCT2XPQ-5CYCFUN-ZOSVVR3-ESQTFDA-4KRJ36B-L4HBWAG
Config:    /home/me/.config/lapis-p2p/default/config.json

$ lapis-p2p daemon          # foreground; `lapis-p2p daemon --init` does both steps
```

`init` picks a random listen port in [20000, 60000), avoiding ports used by Syncthing and our own discovery, and
saves it. Check on the daemon from another terminal:

```console
$ lapis-p2p status
Device:   Home Server (LB7ITFU-BZ3KBJM-UCT2XPQ-5CYCFUN-ZOSVVR3-ESQTFDA-4KRJ36B-L4HBWAG)
Profile:  default
Version:  dev (standard tier)
...
```

To run several independent instances on one machine, use `-p/--profile <name>` (or `$LAPIS_P2P_PROFILE`) and
optionally `--home <dir>` (`$LAPIS_P2P_HOME`). Each profile has its own identity, config, socket and daemon.

### 2. Pair the devices

**Same LAN: short code.** On the server:

```console
$ lapis-p2p pair
Pairing code: 5460-W1Z9-ESWS
On the other device (same LAN) run: lapis-p2p accept 5460-W1Z9-ESWS
Valid until 2026-12-11 04:50:29.
```

On the laptop:

```console
$ lapis-p2p accept 5460-W1Z9-ESWS
Paired with Home Server (LB7ITFU-…). It is now a trusted peer.
```

**Anywhere: invite URI.** Send it over a channel you trust; it is single use.

```console
$ lapis-p2p pair --invite --ttl 30m
Invite (single use):
  lapis://pair?a=quic%3A%2F%2F10.20.49.38%3A30885&…&v=1
On the other device run: lapis-p2p accept '<invite>'

$ lapis-p2p accept 'lapis://pair?…'          # on the laptop
```

By default `pair` waits for the result, cancels the session on Ctrl-C, and exits with code 5 if pairing fails.
`--no-wait` prints the code and returns. Each device now lists the other:

```console
$ lapis-p2p peers
NAME         DEVICE ID  STATE          TRANSPORT  REMOTE             RTT
Home Server  LB7ITFU    connected-lan  quic       10.20.49.38:30885  0.3ms
```

You can also trust a peer by hand: `lapis-p2p peers add <device-id> --name NAME [--addr quic://host:port]
[--no-discovery] [--auto-accept]`. Both sides must add each other.

### 3. Expose and connect a service

On the server, expose Immich to the laptop only, and Jellyfin to every trusted peer:

```console
$ lapis-p2p expose --name immich --target 127.0.0.1:2283 --allow FOEWJLQ-KDWJWJ4-5BDQBMH-6CE56QM-QPBX2O6-RC4RK3Q-ZSXHE4O-T54YXAO
Exposed immich (tcp → 127.0.0.1:2283) to 1 peer(s).

$ lapis-p2p expose --name jellyfin --target 127.0.0.1:8096 --allow-all-trusted
Exposed jellyfin (tcp → 127.0.0.1:8096) to every trusted peer.
```

- `--proto tcp,udp` exposes both protocols (the default is `tcp`).
- `--target 127.0.0.1:47984-48010` exposes a range of up to 256 ports.
- `--allow` takes a full DeviceID and can be repeated.

On the laptop:

```console
$ lapis-p2p services
EXPOSED  PROTO  TARGET  ALLOWED

AVAILABLE  PROTO  PEER                   PORTS
immich     tcp    Home Server (LB7ITFU)  2283
jellyfin   tcp    Home Server (LB7ITFU)  8096

FORWARD  PROTO  TO  ACTIVE

$ lapis-p2p connect home-server immich --listen 127.0.0.1:12283 --persist
Forwarding 127.0.0.1:12283 (tcp) → immich on home-server.
```

Point the Immich app or your browser at `http://127.0.0.1:12283`.

- Without `--listen`, the forward uses the service's own ports on `127.0.0.1` (here `127.0.0.1:2283`).
- Without `--persist`, the forward lasts until the daemon stops. With it, the forward is saved to `config.json`
  and restored at every start; a persisted forward needs a fixed port.
- `--proto` picks protocols (default: whatever the peer offers). `--timeout 30s` sets how long a local
  connection waits for the peer.

To tear down (a forward's ID is its listen address, as shown by `services`):

```console
$ lapis-p2p disconnect 127.0.0.1:12283       # laptop: closes it and removes it from config
$ lapis-p2p unexpose jellyfin                # server: open connections to it are closed
```

For game traffic where a late packet is worse than a lost one, use datagram mode:

```console
$ lapis-p2p expose --name game --target 127.0.0.1:7777 --proto udp --mode datagram --allow-all-trusted
$ lapis-p2p connect home-server game          # follows the service's announced mode
```

### 4. Use the proxy (`standard` tier)

The proxy and the mesh are read at daemon start, so enable them and then restart the daemon:

```console
$ lapis-p2p config set proxy.enabled true
$ lapis-p2p config set mesh.enabled true      # needed only for <peer>.lapis → mesh and mesh IPs
```

Then point an application or tool at `127.0.0.1:19080` (`lapis-p2p status --json` shows `proxyAddress`):

```sh
curl -x socks5h://127.0.0.1:19080 http://immich.home-server.lapis:2283/   # a service, by name
curl -x http://127.0.0.1:19080   http://home-server.lapis:2283/           # a service covering :2283
curl -x http://127.0.0.1:19080   http://example.com/                      # → 403, not a mesh destination
curl -x socks5h://127.0.0.1:19080 http://[fd9d:fdd:6c0::…]:2283/           # a service on the peer's mesh address
```

With SOCKS5, use a mode that resolves names at the proxy (`socks5h://` in curl), because `.lapis` names don't
exist in public DNS.

### 5. Bridge LAN-game discovery (optional)

Bridges are configured in the config file. They apply live and need no restart. Use the **same name** on every
device:

```sh
lapis-p2p config set bridges.- '{"name":"minecraft","port":4445,"group":"224.0.2.60"}'
```

Omit `group` for games that use plain broadcast. Add `"peers": ["<device-id>", …]` to limit which peers
receive the packets.

### 6. Send files and game saves

```console
$ lapis-p2p send home-server ~/Saves/MyGame --wait     # laptop: offer a directory
$ lapis-p2p transfers                                  # server: the offer is "pending"
$ lapis-p2p approve 3kq9x7m2a1b4c5d6 --dir /srv/saves  # server: accept it (or: reject <id>)
```

Mark a peer with `--auto-accept` (`peers add`) to skip approval. To let a peer pull instead, share a folder:

```console
$ lapis-p2p config set shares.- '{"name":"saves","path":"/srv/saves","allow":["<laptop DeviceID>"]}'
$ lapis-p2p pull home-server saves/MyGame --dir ~/Saves --wait   # on the laptop
```

An interrupted transfer resumes by itself when the peer is back. `cancel <id>` stops it on both sides.

### Running as a service

On SteamOS (immutable root) or any systemd desktop, install the binary to `~/.local/bin` and add a user unit:

```ini
# ~/.config/systemd/user/lapis-p2p.service
[Unit]
Description=lapis-p2p daemon

[Service]
ExecStart=%h/.local/bin/lapis-p2p daemon --init
Restart=on-failure

[Install]
WantedBy=default.target
```

```sh
systemctl --user enable --now lapis-p2p
```

On Windows, Defender Firewall prompts once per executable path for inbound access. Install to a stable path,
because a versioned directory re-prompts on every update. Loopback-only ports never prompt.

---

## CLI reference

Global flags: `-p, --profile` · `--home` · `--json` · `--log-level` (logs always go to stderr).

| Command | Purpose |
|---|---|
| `init [--name NAME]` | Create the identity and config for a profile |
| `daemon [--init]` | Run the daemon in the foreground (`--json` streams every event as NDJSON) |
| `status` | Daemon, listener, NAT, relay, mesh and peer summary |
| `config show \| get <path> \| set <path> <value> \| unset <path> \| path \| validate [<file>]` | Read and edit config; works offline or through the running daemon |
| `peers [list]` | Trusted peers and their connection state |
| `peers add <device-id> [--name] [--addr URL …] [--no-discovery] [--auto-accept]` | Trust a peer |
| `peers remove <device-id>` | Stop trusting a peer |
| `pair [--invite] [--ttl 10m] [--no-wait]` | Open a pairing session (LAN code, or invite URI) |
| `accept <code-or-invite> [--name NAME]` | Pair with a device that ran `pair` |
| `expose --name N --target HOST:PORT[-LAST] [--proto tcp,udp] (--allow ID … \| --allow-all-trusted)` | Expose a local service |
| `unexpose <name>` | Stop exposing a service |
| `services` | Your exposed services, peers' services, and your forwards |
| `expose … [--mode stream\|datagram]` | UDP delivery the service announces (default `stream`) |
| `connect <peer> <service> [--listen ADDR] [--proto tcp,udp] [--persist] [--timeout 30s] [--mode stream\|datagram]` | Forward a loopback port to a peer's service |
| `disconnect <id>` | Close a forward |
| `send <peer> <path> [--wait]` | Offer a file or directory to a peer |
| `pull <peer> <share>[/<path>] [--dir DIR] [--wait]` | Fetch from a peer's share |
| `transfers` | Transfers in both directions |
| `approve <id> [--dir DIR]` / `reject <id>` | Accept or refuse an incoming transfer |
| `cancel <id>` | Stop a transfer (both sides) |
| `events [-t TYPES]` | Follow the event stream (`-t peer.*,service.denied`) |
| `capabilities` | Compiled features, tier, protocol versions |
| `schema [all \| config \| events \| rpc \| capabilities]` | JSON Schemas for every public contract |
| `version` | Build information |

`connect`, `disconnect` and the transfer commands need a running daemon. `config set`, `peers add/remove` and `expose/unexpose` edit the
file directly when the daemon is stopped, and go through the daemon when it is running, so changes apply
immediately.

**Config paths.** `config set` takes a dotted path (`mesh.enabled`, `peers.0.name`, `bridges.-` to append) or a
JSON Pointer (`/extensions/com.example.app`). The value is parsed as JSON; anything that isn't valid JSON is
stored as a string.

**Machine output.** With `--json`, stdout carries only JSON: one object, or NDJSON for streams. Errors are
`{"error":{"kind","exitCode","message"}}`.

**Exit codes (stable):**

| Code | Meaning |
|---|---|
| 0 | ok |
| 1 | error |
| 2 | usage |
| 3 | daemon not running |
| 4 | not compiled in |
| 5 | auth / pairing failed |
| 6 | profile not initialized |
| 7 | daemon already running |
| 8 | invalid config or parameters |

---

## Configuration

One JSON file per profile (`lapis-p2p config path` shows where).
- Linux: `$XDG_CONFIG_HOME/lapis-p2p/<profile>/config.json`.
- Windows: `%APPDATA%\lapis-p2p\<profile>\config.json`.

Unknown fields are rejected. Every write is validated and atomic. Applications store their own data under
`extensions`. `lapis-p2p schema config` prints the full schema with descriptions.

| Key | Default | Notes |
|---|---|---|
| `device.name` | hostname | shown to peers |
| `listen.addresses` | `["quic://0.0.0.0:P","tcp://0.0.0.0:P"]` | P chosen at `init`; read at start |
| `discovery.local.enabled` / `intervalSeconds` | `true` / `30` | LAN multicast |
| `discovery.local.ipv4Group` / `ipv6Group` | `239.192.152.149:24827` / `[ff12::4c50:3250]:24827` | |
| `discovery.global` | `[]` | `https://host/?id=<server DeviceID>` |
| `nat.stunServers` | `[]` | `host:port`; enables STUN and hole punching |
| `nat.upnp` / `nat.natpmp` | `true` / `true` | router port mapping |
| `relays` | `[]` | `relay://host:port/?id=<DeviceID>` or `dynamic+https://…` pools |
| `rendezvous` | `[]` | reserved for internet short codes |
| `control.http.enabled` / `address` | `false` / `127.0.0.1:0` | optional loopback HTTP API |
| `mesh.enabled` | `false` | `mesh` tag; read at start |
| `mesh.ipv6Prefix` / `ipv4Cidr` / `mtu` | `fd9d:fdd:6c0::/48` / `100.112.0.0/16` / `1280` | |
| `proxy.enabled` / `address` | `false` / `127.0.0.1:19080` | `proxy` tag; loopback only; read at start |
| `peers[]` | `[]` | `{deviceId, name, addresses: ["dynamic", …], autoAccept}` |
| `services[]` | `[]` | `{name, protocols, target, allow, allowAllTrusted, mode?}` |
| `forwards[]` | `[]` | `{peer, service, protocols, listen, connectTimeoutSeconds, mode?}` (persisted `connect`) |
| `shares[]` | `[]` | `{name, path, allow, allowAllTrusted}`: what peers may `pull` |
| `transfer.directory` | `<state dir>/received` | where incoming transfers go unless approved elsewhere |
| `bridges[]` | `[]` | `{name, port, group?, inject?, peers}` |
| `extensions` | `{}` | opaque, keyed by reverse-DNS name |

Peers, services, forwards, bridges, shares and `transfer` apply live. Listen, discovery, mesh and proxy settings are read when the
daemon starts.

To reach peers across the internet without a reachable router port, add servers you run or trust:

```sh
lapis-p2p config set nat.stunServers '["stun.example.net:3478"]'
lapis-p2p config set relays '["relay://relay.example.net:22067/?id=<relay DeviceID>"]'
lapis-p2p config set discovery.global '["https://disco.example.net/?id=<server DeviceID>"]'
```

---

## Embedding

**From any language.** Run the daemon, then speak **JSON-RPC 2.0 over NDJSON** on its control socket:
- Linux: a Unix socket, `0600`, with a UID check.
- Windows: a named pipe restricted to the user.

Methods are versioned (`v1.status`, `v1.peers.add`, `v1.services.connect`, …). The full list with schemas is
in `lapis-p2p schema rpc`. Subscribe to events with `v1.events.subscribe`.

The optional HTTP API serves `POST /v1/rpc` and an NDJSON `GET /v1/events` on loopback. It requires the bearer
token in the profile's `api-token` file and rejects browser `Origin` headers.

**From Go:**

```go
paths, err := config.ResolvePaths("", "myapp")     // "" = per-user default home
if err != nil { /* … */ }
if _, err := node.Init(paths, node.InitOptions{DeviceName: "My Device"}); err != nil { /* … */ }
n, err := node.Open(node.Options{Paths: paths})
if err != nil { /* … */ }
go n.Run(ctx)                                      // until ctx is cancelled
sub := n.Events().Subscribe(64, "peer.*")
```

`n.Mux()` lets an app register its own RPC methods in a `vN.<app>.` namespace. With the mesh tag,
`n.MeshStack()` gives direct access to the userspace netstack (listen and dial on mesh addresses).

---

## Security model

- **Authentication by pinned identity only.** A peer is trusted only if its DeviceID is in your list, which you
  add explicitly or through pairing. TLS 1.3 is required, client certificates are mandatory, and session
  resumption is disabled.
- **Forward secrecy.** All peer traffic is TLS 1.3 (ephemeral ECDHE), whether it runs over QUIC, TCP or a relay.
- **Relay blindness.** The pinned TLS session runs end to end *through* the relay. A relay operator sees only
  timing and volume, never content or the service you are using.
- **TLS-bound pairing.** The short code or invite secret is used only as PAKE input. Confirmation MACs cover both
  DeviceIDs and a TLS exporter value, so a man in the middle or a relayed connection can't complete pairing.
  The host checks the joining device first, so a wrong guess learns nothing. Sessions are single use, expire,
  and end after 3 wrong attempts.
- **Least-privilege services.**
  - The exposing device checks every stream: the peer must be trusted, allowed, and asking for an offered
    protocol and port.
  - Unknown and forbidden services get the **same** `service not available` reply, so peers can't discover
    service names by guessing. Each refusal is logged as a `service.denied` event.
  - Removing a service or a permission closes open streams that are no longer allowed.
- **Loopback only.** Forwards, the proxy and the HTTP API refuse non-loopback addresses. The proxy only connects
  to peers' services and mesh addresses.
- **Anti-spoofing.** Mesh packets whose source address doesn't belong to the sending peer are dropped. Services
  reached on the mesh trust that source address to identify the caller and apply the same allow-list.
- **Transfers need consent and stay inside the destination.** Incoming offers wait for approval unless the peer
  is marked `autoAccept`. Received paths are checked (no absolute paths, `..`, drive letters or reserved
  names), every chunk and file is verified against its BLAKE3 hash, and nothing is renamed into place before
  the whole file matches. Pulls are limited to configured shares and their allow-lists; symlinks can't lead
  out of a share, and unknown and forbidden shares get the same answer.
- **Know the local boundary.** Like any loopback forward, every process on *your* machine can use your forwards
  and proxy. The access policy is enforced between devices, not between local users.

---

## Roadmap

Done:
- identity, profiles, control plane;
- QUIC/TCP transport and LAN discovery;
- STUN, NAT-PMP and UPnP, hole punching, global discovery, relay fallback;
- PAKE pairing;
- service manifests and loopback forwards with on-demand wake-up;
- UDP broadcast bridge;
- mesh router;
- SOCKS5/HTTP proxy;
- UDP forwards over unreliable QUIC datagrams;
- exposed services on the mesh, IPv4 collision tie-breaking;
- resumable FastCDC + BLAKE3 transfers with delta sync, shares and pull.

Next: multi-source transfers (fetch chunks from several peers), per-game bridge profiles, an upgrade from
stream to datagrams for UDP sessions that outlive a TCP-to-QUIC upgrade.

Later: SOCKS5 UDP ASSOCIATE, mDNS, a privileged TUN mode, a standard WireGuard endpoint, a WebRTC gateway, a
firewall helper, internet short codes through a rendezvous server, and tagged releases.

Contributor and agent guidelines, settled design decisions and every public contract are in
[CLAUDE.md](CLAUDE.md).
