# paseo-relay-go

A self-hosted relay server for Paseo, rewritten in Go to keep resource usage low.

## Usage

Build and run the relay with Go 1.24 or later.

```sh
make build
./bin/paseo-relay
```

Set up a TLS reverse proxy on your relay hostname to forward WebSocket connections to
`127.0.0.1:8787`. Merge these settings into the Paseo daemon's `config.json` and replace
`relay.example.com` with your hostname.

```json
{
  "daemon": {
    "relay": {
      "enabled": true,
      "endpoint": "relay.example.com:443",
      "useTls": true
    }
  }
}
```

Restart the Paseo daemon, then run `paseo daemon pair` and scan the new QR code in the app.

For a private network, use `-addr` to bind the relay to a reachable address, set
`endpoint` to that host and port, and set `useTls` to `false`.

## Metrics

`GET /metrics` serves the Prometheus text format on the relay port. It reports the
`go_*` runtime and `process_*` process metrics collected by
[VictoriaMetrics/metrics](https://github.com/VictoriaMetrics/metrics), such as
`go_goroutines`, `go_memstats_heap_alloc_bytes`, `process_cpu_seconds_total` and
`process_resident_memory_bytes`, next to what the relay counts itself:

- `paseo_relay_active_sessions`: daemons with a control socket or a connection at the relay.
- `paseo_relay_active_websockets{role}`: open sockets by role, `control`, `data` or `client`.
  `data` is the daemon's side of a client connection.
- `paseo_relay_connections_total{role}`: sockets accepted since the relay started.
- `paseo_relay_connection_rejections_total{reason}`: refused upgrades, by `missing_server_id`,
  `invalid_role`, `invalid_version` or `upgrade_failed`.
- `paseo_relay_frames_forwarded_total` and `paseo_relay_bytes_forwarded_total`: payload passed
  between clients and daemons.

Like `/health`, `/metrics` has no authentication. Keep its path out of the reverse proxy
unless these numbers may be public.
