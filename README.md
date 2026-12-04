# Navidrome Connect

A small Go service that coordinates playback across devices signed in to the same Navidrome account. Devices can control the selected player or transfer the queue and position to another device over the internet. Audio streams directly from Navidrome.

Connect checks the existing Navidrome username and password and issues a single-use ticket for the WebSocket. SQLite stores each account's playback state. Device presence, authentication tickets, and active lease deadlines live in memory. Run one Connect process per Navidrome instance with a persistent SQLite volume.

## Run

With Go 1.26 or later:

```sh
NAVIDROME_URL=http://127.0.0.1:4533 go run .
curl -i http://127.0.0.1:4534/connect/v1/health
```

With Docker Compose:

```sh
NAVIDROME_URL=http://host.docker.internal:4533 docker compose up --build -d
```

Set `NAVIDROME_URL` to an address the Connect process can reach. The example uses Docker Desktop. If Navidrome runs in Docker, you can put both services on the same Docker network and use its service name, such as `http://navidrome:4533`. Include Navidrome's base path if it has one. Use the private Navidrome backend for credential checks, with standard Subsonic authentication enabled for that connection.

| Variable | Default | Purpose |
| --- | --- | --- |
| `NAVIDROME_URL` | Required | Internal Navidrome base URL |
| `CONNECT_ADDR` | `127.0.0.1:4534` | HTTP listen address. In the container it defaults to `:4534`. |
| `CONNECT_BASE_PATH` | `/connect` | Path served by Connect |
| `CONNECT_DB` | `connect.db` | SQLite file. In Docker it is stored in the `connect-data` volume. |
| `CONNECT_PORT` | `4534` | Host port published by Docker Compose on loopback |

### Share Navidrome's public URL

Route the Connect path to port 4534 on the existing HTTPS reverse proxy. Keep the path when forwarding and pass WebSocket upgrades through. Here is a Caddy example:

```caddyfile
music.example.net {
    @connect path /connect /connect/*
    handle @connect {
        reverse_proxy 127.0.0.1:4534
    }
    handle {
        reverse_proxy 127.0.0.1:4533
    }
}
```

For a Navidrome URL such as `https://music.example.net/music`, set `CONNECT_BASE_PATH=/music/connect` and match `/music/connect /music/connect/*` in the proxy. The client can append `/connect/v1` to the Navidrome URL it already knows.

## Client API

Paths below use the default Connect base path.

- `GET /connect/v1/health` returns HTTP 204 when Connect is up.
- `POST /connect/v1/session` takes JSON with `username`, `password`, and `device` containing a stable installation `id` and a display `name`. It returns `ticket`, `ticketExpiresInSeconds`, and `sessionExpiresInSeconds`. Use HTTPS for this request. A ticket is single-use and expires after one minute.
- `GET /connect/v1/ws` upgrades with `Authorization: Bearer <ticket>`. To keep a connection open past 30 minutes, get a fresh ticket for the same account and device and send it in a `refresh` command before expiry.

Every WebSocket command is a JSON object with `type` and a client-generated `requestId`. Each command gets an `ack` with that ID. A failed command includes a `code`. State messages arrive separately as `{"type":"state","state":{...}}`, including an initial snapshot on connect. Process snapshots in arrival order. Intermediate snapshots may be coalesced.

| Command | Fields and behavior |
| --- | --- |
| `queue` | Set and start `queue` (up to 1,000 Navidrome track IDs), with optional `index` and `positionMs`. Selects the sender if there is no selected device. Duplicate track IDs are supported. |
| `play`, `pause`, `next`, `previous` | Control the selected device from any device on the same account. |
| `seek` | Set `positionMs` on the current track or supply a zero-based `index`. |
| `select` | Choose an online `deviceId`. If a different connection holds a lease, wait until it releases or the lease expires. |
| `acquire` | The selected device requests permission to play. Supply the returned `leaseId` when renewing. |
| `progress` | The lease holder reports `leaseId`, `intent`, `index`, and `positionMs`. Use `ended: true` when the queue finishes. |
| `release` | The lease holder sends `leaseId` **after pausing audio**. It can include `intent`, `index`, and `positionMs` to hand off the final position. |
| `refresh` | Extend this WebSocket session using a fresh `ticket` for the same account and device. |

A snapshot has the queue, index, position, desired `playing` state, online `devices`, and `hasLease`. It includes `selectedDeviceId` when a device is selected and `transferToDeviceId` during a handoff. The `revision` increases on playback state changes. Use `intent` to tie progress to the last command the player applied, and `timeline` to know when to seek or reload the queue. A pause or resume changes `intent` without seeking.

### Playback lease

The selected client starts audio only after an `acquire` acknowledgement contains `lease` with `leaseId`, `validForMs`, and `revision`. It needs a snapshot at or after that revision showing itself selected, `playing: true`, `hasLease: true`, and no pending transfer. It applies the snapshot's queue and position on the first grant.

Clients must measure the eight-second validity window **from when they sent** the acquire request, using a local monotonic clock that counts device sleep. Discard responses that arrive after that window and renew about every three seconds. Pause when the local deadline expires, the connection closes, or a snapshot no longer permits playback. During a handoff the previous client pauses before releasing and sends its final position. If the old connection disappears, Connect waits up to ten seconds from its last grant and resumes the target from the latest reported position. After a server restart, Connect waits a full ten seconds before replacing a lease recorded in SQLite.

## Verify

```sh
go test -race ./...
```

The tests cover two WebSocket clients on the same account, account isolation, remote commands, transfers, concurrent starts, connection loss, and restart recovery.
