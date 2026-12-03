# paseo-relay-go

A self-hosted relay server for Paseo, rewritten in Go to keep resource usage low.

## Usage

Build and run the relay with Go 1.22 or later.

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
