# Configuration

One JSON file per profile, `config.json` (`lapis-p2p config path` shows where). `lapis-p2p schema config`
prints the full JSON Schema with descriptions.

- `"version": 1`. Older files are migrated on load; a newer version is refused.
- **Unknown fields are rejected.** Applications keep their own data under `extensions`, keyed by reverse-DNS name.
- Every write (CLI, RPC, `pkg/lapis`) is validated and atomic (temp file + fsync + rename); validation reports
  every problem with its path.
- **Every endpoint list is empty by default.** Nothing contacts third-party servers unless you configure them.

## What applies when

`live` = applied by the running daemon at once; `restart` = read once at daemon start. `version` is not a setting
(it is migrated on load). A row for a key covers everything below it.

| Key | Applies | Notes |
|---|---|---|
| `device` | live | new connections and pairing use the new name; connected peers keep the old one until they reconnect |
| `listen` | restart | includes `listen.strict` |
| `discovery` | restart | local and global |
| `nat.stunServers` | live | re-queries at once; `nat.changed` is published when the external addresses change; an empty list drops STUN results |
| `nat.upnp` / `nat.natpmp` | restart | |
| `relays` | restart | |
| `rendezvous` | live | not read yet (reserved for internet short codes) |
| `control` | restart | HTTP API |
| `mesh` | restart | |
| `proxy.enabled` / `proxy.address` | restart | |
| `proxy.exit` | live | |
| `peers` | live | roles, overrides, introducers |
| `services` / `forwards` / `bridges` | live | |
| `shares` / `transfer` | live | |
| `app` | live | topics, rate limit and queue limits are read per message; nothing to restart |
| `discoveryServer` / `relayServer` / `exitNode` | live | limits such as `maxBytesPerSec` and `maxCircuitsPerPeer` included |
| `extensions` | live | opaque to lapis-p2p |

## Keys

### Device, listeners and discovery

| Key | Default | Notes |
|---|---|---|
| `device.name` | hostname | shown to peers (≤64 chars) |
| `listen.addresses` | `["quic://0.0.0.0:P", "tcp://0.0.0.0:P"]` | P random in [20000, 60000), chosen at `init` |
| `listen.strict` | `false` | `true`: the daemon exits when a listener cannot bind (read at start; see below) |
| `discovery.local.enabled` | `true` | LAN multicast beacon |
| `discovery.local.intervalSeconds` | `30` | drops to 2 s while a pairing session is open |
| `discovery.local.ipv4Group` / `ipv6Group` | `239.192.152.149:24827` / `[ff12::4c50:3250]:24827` | port 21027 is refused |
| `discovery.global` | `[]` | `https://host/?id=<server DeviceID>` (`stdiscosrv`-compatible) |

#### Dual-stack and failed listeners

`quic://0.0.0.0:P` and `quic://[::]:P` (and the `tcp://` pair) can be listed together: IPv6 wildcard sockets are
IPv6-only, so both bind the same port. A listener that cannot bind never stops the daemon. If the configured
non-zero port is busy (`address-in-use`) or forbidden (`permission-denied`), the listener is retried once on an
ephemeral port. A listener that still cannot bind is skipped, logged and reported in `v1.status` `listenErrors`
and in `daemon.started` `listenErrors`. With no listener at all the daemon runs outbound-only: it can dial peers
but announces no addresses (LAN beacon, global announce and NAT mapping simply have nothing to publish).

Each `listenErrors` entry is `{address, reason, message, fallback?}`. `address` is the configured URL, `reason`
is `address-family-unsupported` (no IPv6 or IPv4 on the host), `address-in-use`, `permission-denied` (privileged
ports, Windows excluded or exclusive-use ports) or `other`; `message` is the OS text (may be localised, so key on
`reason`). `fallback` is present only when the listener runs on an ephemeral port instead (the URL actually
listening, also in `listen`); an entry without it is a listener that is not running. Skipped listeners are not
retried until the daemon restarts. Set `listen.strict` to `true` to restore the v0.1.0 behaviour: the daemon exits
when a listener cannot bind even after the ephemeral retry. Invites and LAN pairing codes need at least one bound
address, so an outbound-only daemon cannot host pairing (`pair.start` in invite mode fails with `no-addresses`).

### NAT traversal and relays

| Key | Default | Notes |
|---|---|---|
| `nat.stunServers` | `[]` | `host:port`; enables STUN and hole punching; applies live (see What applies when) |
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
| `transfer.routes[]` | `{tag, directory (absolute, no `..`), autoAccept?, fromPeers: [DeviceID], allowAllTrusted?}` (default `[]`): a tagged offer from one of these trusted peers is saved in `directory`. The sender chooses the tag; a route only selects the directory and, with `autoAccept`, skips approval (not for a peer with `overrides.autoAcceptTransfers: false`). `allowAllTrusted` with `autoAccept` also admits restricted, introduced peers. A directory in the profile's own files is ignored |
| `transfer.keepFinishedHours` | `168` (1-87600; 0 = default): how long completed, failed, cancelled and rejected transfers are remembered |
| `transfer.maxFinished` | `10000` (1-1000000; 0 = default): most finished transfers remembered, oldest forgotten first. A received transfer that was completed, rejected or cancelled and whose sender has not been told yet expires by age only and is not counted |

**Tags and routes.** A sender may tag a transfer. The tag is its own claim, not a permission: any trusted peer can
send any tag. A route applies only to a new pushed offer whose tag it names, from a peer that is trusted and listed
in `fromPeers` (or any trusted peer with `allowAllTrusted`). It is evaluated once, when the offer arrives: editing
or removing a route does not move offers already pending, and pulls are never routed. Without `autoAccept` the offer
waits for approval and `approve` without `--dir` saves it in the route directory; an explicit `--dir` wins. A peer
with `overrides.autoAcceptTransfers: false` is never auto-accepted by a route. `allowAllTrusted` together with
`autoAccept` lets every trusted peer, restricted peers added by an introducer included, write into the directory
without asking.

A route directory may not be, contain or lie inside the profile's config or state directory (except below
`<state dir>/received`). `v1.transfer.routes.set` and `transfers routes set` refuse it; a route written another way
(`config set`, editing the file) is ignored with a warning and the offer is handled as if there were no route. As with
`transfer.directory`, the route directory itself may be a link, but links inside it are never followed: a transfer that
would go through a symbolic link, junction or mount point there fails (`transfer: unsafe destination`). To receive
into a link's target, route or approve the transfer into that directory.

**Retention.** Completed, failed, cancelled and rejected transfers are forgotten after `transfer.keepFinishedHours`,
and the oldest ones beyond `transfer.maxFinished` earlier. The sweep runs at start and every 10 minutes, without a
restart. Unfinished transfers are never removed, and received files stay where they are. A forgotten transfer is
`not-found` to `transfers get`, and its id can no longer be used as a list cursor.

### App messages

| Key | Default | Notes |
|---|---|---|
| `app.topics[]` | `[]` | `{topic, allow: [DeviceID], allowAllTrusted, roles}`: the topics this device accepts app messages on, and from whom |
| `app.rateLimitPerPeer` | `50` | messages per second accepted from one peer (1-10000); excess messages are answered `rate-limited` |
| `app.queue.maxMessagesPerPeer` | `256` | queued outgoing messages per destination peer (1-10000); beyond it: `queue-full` |
| `app.queue.maxBytesPerPeer` | `4194304` | queued outgoing bytes (data and topic) per destination peer (65536-268435456) |

A topic is `^[a-z0-9][a-z0-9.-]{0,63}$`. A peer may send on it if it is in `allow`, if `allowAllTrusted` is true, or
if its **current** role is in `roles` (`restricted`, `full`, `admin`; a role change or a peer paired later is
covered without editing the topic, and `admin` is a role of its own, so list `["full", "admin"]` for both). Only
configured peers are ever admitted: `allowAllTrusted` and `roles` never admit an unpaired or removed device. A topic
that is not listed is refused exactly like one that does not allow the sender. Edit with `lapis-p2p app topics
set|remove` or `v1.app.topics.set|remove`; a hand-edited entry that allows nobody is valid and admits no one.

```json
"app": { "topics": [ { "topic": "com.example.app", "roles": ["full", "admin"], "allow": ["<laptop DeviceID>"] } ], "rateLimitPerPeer": 50,
         "queue": { "maxMessagesPerPeer": 256, "maxBytesPerPeer": 4194304 } }
```

### Extensions

`extensions` is `{}` keyed by reverse-DNS names (`com.example.app`), opaque to `lapis-p2p`. Edit with a JSON
Pointer: `lapis-p2p config set /extensions/com.example.app '{"theme":"dark"}'`.

## Example

```json
{
  "version": 1,
  "device": { "name": "Home Server" },
  "listen": { "addresses": ["quic://0.0.0.0:31337", "tcp://0.0.0.0:31337", "quic://[::]:31337", "tcp://[::]:31337"], "strict": false },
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
