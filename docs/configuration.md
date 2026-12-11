# Configuration

One JSON file per profile, `config.json` (`lapis-p2p config path` shows where). `lapis-p2p schema config`
prints the full JSON Schema with descriptions.

- `"version": 1`. Older files are migrated on load; a newer version is refused.
- **Unknown fields are rejected.** Applications keep their own data under `extensions`, keyed by reverse-DNS name.
- Every write (CLI, RPC, `pkg/lapis`) is validated and atomic (temp file + fsync + rename); validation reports
  every problem with its path.
- **Every endpoint list is empty by default.** Nothing contacts third-party servers unless you configure them.

## What applies when

| Applies live | Read at daemon start (restart to change) |
|---|---|
| `peers` (roles, overrides, introducers), `services`, `forwards`, `bridges`, `shares`, `transfer`, `discoveryServer`, `relayServer`, `exitNode`, `proxy.exit`, `device.name` | `listen`, `discovery`, `nat`, `relays`, `control`, `mesh`, `proxy.enabled`, `proxy.address` |

## Keys

### Device, listeners and discovery

| Key | Default | Notes |
|---|---|---|
| `device.name` | hostname | shown to peers (≤64 chars) |
| `listen.addresses` | `["quic://0.0.0.0:P", "tcp://0.0.0.0:P"]` | P random in [20000, 60000), chosen at `init` |
| `discovery.local.enabled` | `true` | LAN multicast beacon |
| `discovery.local.intervalSeconds` | `30` | drops to 2 s while a pairing session is open |
| `discovery.local.ipv4Group` / `ipv6Group` | `239.192.152.149:24827` / `[ff12::4c50:3250]:24827` | port 21027 is refused |
| `discovery.global` | `[]` | `https://host/?id=<server DeviceID>` (`stdiscosrv`-compatible) |

### NAT traversal and relays

| Key | Default | Notes |
|---|---|---|
| `nat.stunServers` | `[]` | `host:port`; enables STUN and hole punching |
| `nat.upnp` / `nat.natpmp` | `true` / `true` | port mapping on the default gateway |
| `relays` | `[]` | `relay://host:port/?id=<DeviceID>[&token=…]` or `dynamic+https://…` pools |
| `rendezvous` | `[]` | reserved for internet short codes |

### Control plane

| Key | Default | Notes |
|---|---|---|
| `control.http.enabled` | `false` | loopback HTTP API with bearer token |
| `control.http.address` | `127.0.0.1:0` | non-loopback addresses are refused |

### Mesh and proxy (`standard` tier)

| Key | Default | Notes |
|---|---|---|
| `mesh.enabled` | `false` | `mesh` tag |
| `mesh.ipv6Prefix` | `fd9d:fdd:6c0::/48` | must not overlap Tailscale's ULA |
| `mesh.ipv4Cidr` | `100.112.0.0/16` | addresses are negotiated between peers |
| `mesh.mtu` | `1280` | minimum 1280 |
| `proxy.enabled` | `false` | `proxy` tag |
| `proxy.address` | `127.0.0.1:19080` | loopback only |
| `proxy.exit` | absent | DeviceID of the exit peer (`exit use`); must be a configured peer |

### Peers

`peers[]`:

| Field | Notes |
|---|---|
| `deviceId` | the peer's DeviceID |
| `name` | display name; also its `.lapis` label |
| `addresses` | `"dynamic"` (use discovery) and/or `quic://`, `tcp://`, `relay://`, `circuit://<host DeviceID>` |
| `autoAccept` | accept this peer's transfers without approval (legacy; prefer role `full` or the override) |
| `role` | `restricted` (absent), `full`, `admin` |
| `overrides` | `{canDiscover, canRelay, canExit, allowLAN, autoAcceptTransfers}`, each optional; wins over the role but never enables a disabled module |
| `introducer` | accept this peer's peer list |
| `introducedBy` | set on peers added by an introducer; cleared when you pin the peer (edit it with `peer set`/`peer role`, or re-pair) |

A peer added by an introducer is removed again when the introducer drops it from its list, **only** while it
still has `introducedBy`, the `restricted` role, no overrides, and neither `introducer` nor `autoAccept`.

### Host modules

| Key | Default | Notes |
|---|---|---|
| `discoveryServer.enabled` | `false` | address lookups, coordinated punching, introductions for peers with `canDiscover` |
| `relayServer.enabled` | `false` | relay circuits for peers with `canRelay` (both ends) |
| `relayServer.maxCircuitsPerPeer` | `8` | counted per peer as either end |
| `relayServer.maxBytesPerSec` | `0` (no cap) | per requesting peer and direction, shared by all of that peer's circuits |
| `exitNode.enabled` | `false` | `proxy` tag; outbound TCP and UDP for peers with `canExit` |

### Services, forwards, bridges

| Key | Shape |
|---|---|
| `services[]` | `{name, protocols: ["tcp","udp"], target: "host:port[-last]", allow: [DeviceID], allowAllTrusted, mode?}` |
| `forwards[]` | `{peer, service, protocols, listen: "127.0.0.1:port[-last]", connectTimeoutSeconds, mode?}` (persisted `connect`) |
| `bridges[]` | `{name, port, group?, inject?, peers: [DeviceID]}` (empty `peers` = every connected trusted peer) |

Names are DNS labels, ranges span at most 256 ports, and `mode: "datagram"` requires `udp`.

### Transfers

| Key | Shape |
|---|---|
| `shares[]` | `{name, path (absolute), allow: [DeviceID], allowAllTrusted}`: what peers may pull, and what this device serves as a multi-source seed |
| `transfer.directory` | `""` = `<state dir>/received`; absolute when set |

### Extensions

`extensions` is `{}` keyed by reverse-DNS names (`com.example.app`), opaque to `lapis-p2p`. Edit with a JSON
Pointer: `lapis-p2p config set /extensions/com.example.app '{"theme":"dark"}'`.

## Example

```json
{
  "version": 1,
  "device": { "name": "Home Server" },
  "listen": { "addresses": ["quic://0.0.0.0:31337", "tcp://0.0.0.0:31337"] },
  "nat": { "stunServers": ["stun.example.net:3478"], "upnp": true, "natpmp": true },
  "relays": ["relay://relay.example.net:22067/?id=<relay DeviceID>"],
  "peers": [
    { "deviceId": "<laptop DeviceID>", "name": "Laptop", "addresses": ["dynamic"], "role": "full" },
    { "deviceId": "<deck DeviceID>", "name": "Deck", "addresses": ["dynamic"],
      "overrides": { "canRelay": true } }
  ],
  "relayServer": { "enabled": true, "maxCircuitsPerPeer": 8, "maxBytesPerSec": 2000000 },
  "services": [
    { "name": "immich", "protocols": ["tcp"], "target": "127.0.0.1:2283", "allow": ["<laptop DeviceID>"] }
  ],
  "shares": [
    { "name": "saves", "path": "/srv/saves", "allow": ["<laptop DeviceID>", "<deck DeviceID>"] }
  ]
}
```

## Reaching peers across the internet

Without a reachable router port, add servers you run or trust:

```sh
lapis-p2p config set nat.stunServers '["stun.example.net:3478"]'
lapis-p2p config set relays '["relay://relay.example.net:22067/?id=<relay DeviceID>"]'
lapis-p2p config set discovery.global '["https://disco.example.net/?id=<server DeviceID>"]'
```

Or let one of your own devices with a reachable port help the others: enable `discoveryServer` and
`relayServer` on it and give the other peers `full` (or the `canDiscover` / `canRelay` overrides). See
[Deployment](deployment.md#self-hosted-infrastructure).
