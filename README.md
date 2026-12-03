# paseo-relay-go

A self-hosted Paseo relay server written in Go. It speaks relay protocol version 2,
the version current Paseo daemons and clients use, and refuses everything else.

The relay is the rendezvous point a daemon dials out to from behind a firewall and
clients meet it at. Client and daemon encrypt the session end to end. The relay routes the encrypted
frames. [Paseo's security policy](https://github.com/getpaseo/paseo/blob/8d7676a5af79c0702317082b59c2c01344ca0fdb/SECURITY.md) has the threat
model and [Paseo's relay security docs](https://github.com/getpaseo/paseo/blob/8d7676a5af79c0702317082b59c2c01344ca0fdb/docs/relay-endpoint-security.md) the
encryption this server never handles.

## Run

Requires Go 1.22 or newer. The only dependency is `github.com/gorilla/websocket`.

```bash
make build               # bin/paseo-relay for this machine
make build-linux-amd64   # static and stripped; also linux-arm64, darwin-amd64, darwin-arm64
make release             # all four
./bin/paseo-relay -addr 127.0.0.1:8787
```

| Flag     | Default          | Meaning                                                              |
| -------- | ---------------- | -------------------------------------------------------------------- |
| `-addr`  | `127.0.0.1:8787` | Listen address. Use `-addr :8787` to accept off-machine connections. |
| `-debug` | off              | Log at debug level.                                                  |

Logs go to stderr. `GET /health` answers `{"status":"ok"}`. `SIGINT` and `SIGTERM`
close every connection with `1001` so endpoints reconnect at once, and the process
exits once those close frames are written.

## Point a daemon at it

Set the relay in the daemon's `config.json` and restart it. Endpoints and TLS changes
need a restart; only `daemon.relay.enabled` applies live.

```json
{
  "daemon": {
    "relay": {
      "enabled": true,
      "endpoint": "relay.internal.example:8787",
      "publicEndpoint": "relay.example.com:443",
      "useTls": false,
      "publicUseTls": true
    }
  }
}
```

| Setting                       | Used by | Meaning                                                                                                      |
| ----------------------------- | ------- | ------------------------------------------------------------------------------------------------------------ |
| `daemon.relay.endpoint`       | daemon  | Address the daemon dials.                                                                                    |
| `daemon.relay.publicEndpoint` | clients | Address written into pairing offers. Defaults to `endpoint`.                                                 |
| `daemon.relay.useTls`         | daemon  | Dial with `wss://` instead of `ws://`. Defaults to `false` for any endpoint other than `relay.paseo.sh:443`. |
| `daemon.relay.publicUseTls`   | clients | Put `useTls` in pairing offers. Defaults to `useTls`.                                                        |

The same values are available as `PASEO_RELAY_ENDPOINT`, `PASEO_RELAY_PUBLIC_ENDPOINT`,
`PASEO_RELAY_USE_TLS` and `PASEO_RELAY_PUBLIC_USE_TLS` for a foreground deployment.

The relay speaks plain `ws://`. Terminate TLS in front of it with a reverse proxy and
set the TLS flags, or keep it on a private network with TLS off.

## Protocol

Every connection upgrades `GET /ws` with routing in the query string:

| Query                                       | Who    | Purpose                                        |
| ------------------------------------------- | ------ | ---------------------------------------------- |
| `serverId=S&role=server&v=2`                | daemon | Control socket, one per `serverId`.            |
| `serverId=S&role=server&v=2&connectionId=X` | daemon | Data socket for connection `X`.                |
| `serverId=S&role=client&v=2`                | client | Client socket, routed as a new connection `X`. |

The control socket carries JSON text frames from the relay to the daemon:

```json
{"type":"sync","connectionIds":["conn_0123456789abcdef"]}
{"type":"connected","connectionId":"conn_0123456789abcdef"}
{"type":"disconnected","connectionId":"conn_0123456789abcdef"}
```

The daemon answers `connected` and `sync` with a data socket per connection. After that,
frames pass between the client socket and its data socket untouched, text as text and
binary as binary.

| Event                                                  | What the relay does                                                                                |
| ------------------------------------------------------ | -------------------------------------------------------------------------------------------------- |
| Control socket connects                                | Sends `sync` with every client that is connected. A previous control socket is closed with `1008`. |
| Client connects                                        | Assigns `conn_` plus 16 hex characters and sends `connected`.                                      |
| Client sends before its data socket exists             | Holds up to 200 frames and 8 MiB, then delivers them in order. More closes the client with `1013`. |
| Data socket connects                                   | Delivers held frames. A previous data socket for the connection is closed with `1008`.             |
| Client and control are connected but data is missing   | Sends `sync` again after 10 s. A new control socket starts a fresh timer for each waiting client.   |
| Still none 5 s later                                   | Closes the control socket with `1011`. The daemon reconnects and is synced.                        |
| Client disconnects                                     | Closes the data socket with `1001` and sends `disconnected`.                                       |
| Data socket disconnects                                | Closes the client with `1012` and sends `disconnected`, so it reconnects and re-handshakes.        |
| Control socket disconnects                             | Leaves connections up. The next control socket picks them up through `sync`.                       |
| WebSocket ping                                         | Answers with a pong. The daemon drops a control socket that stays silent for 30 s.                 |
| Message over 32 MiB on the wire                        | Closes the connection with `1009`.                                                                 |

A slow endpoint applies backpressure to the sender while the relay writes each
message. If a write to either endpoint takes longer than 30 seconds, the relay
removes that pair and notifies the connected daemon with `disconnected`.

## Limits

- **No authentication.** The protocol has none, and upgrade requests carry no headers. Anyone who can reach the relay can open connections and claim any `serverId`, which disrupts routing but cannot read or forge sessions. Restrict access at the network layer.
- **No TLS.** Terminate it in front of the relay.
- **No version 1.** Daemons and clients that predate relay protocol version 2 cannot connect.
- **Single instance.** Sessions live in memory. Endpoints recover from a restart by reconnecting.
- **Client `connectionId` is ignored.** The relay assigns routing ids, so one client cannot attach to another's connection.

## Test

```bash
make test          # go test -race ./...
```

Keep a separate checkout of [Paseo](https://github.com/getpaseo/paseo) alongside
this repository for protocol reference and cross-repository tests.

From this repository, build and start the relay on loopback:

```bash
make build
./bin/paseo-relay -addr 127.0.0.1:48787
```

In another terminal, run the relay smoke tests from the Paseo checkout with its
dependencies installed:

```bash
npm run build:server-deps
cd packages/server
FORCE_RELAY_E2E=1 PASEO_RELAY_E2E_PORT=48787 \
  npx vitest run src/server/daemon-e2e/relay-transport.e2e.test.ts --bail=1 \
    -t 'daemon connects to relay and client ping/pong|updated client negotiates protected endpoint security|reads a workspace file over the E2EE relay session'
```

The initial Go relay was verified for connectivity, protected security, and file
transfer against Paseo [`8d7676a5a`](https://github.com/getpaseo/paseo/commit/8d7676a5af79c0702317082b59c2c01344ca0fdb).
