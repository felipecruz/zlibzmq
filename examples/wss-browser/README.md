# ZeroMQ in the browser over `wss://`

A zlibzmq publisher on a secure WebSocket, and a web page that subscribes to it.

| File | What it is |
|---|---|
| `server.c` | An XPUB socket bound to `wss://*:8443/updates`, publishing `time`, `counter` and `random` every second, and printing the subscriptions it gets. |
| `zws.js` | A dependency-free ZWS 2.0 client for browsers (and Node ≥ 22): `Zws.Sub` with `subscribe`/`unsubscribe`, `Zws.Socket` for the other client-side types. |
| `index.html` | The page: pick topics, watch the values arrive. |
| `gen-cert.sh` | Makes a self-signed certificate for `localhost` (`cert.pem`, `key.pem`). |
| `smoke-test.js` | Checks `zws.js` against a running server from Node. |

## Run it

From the repository root:

```sh
cd examples/wss-browser
./gen-cert.sh                                   # or: mkcert -cert-file cert.pem -key-file key.pem localhost 127.0.0.1
zig build example-wss -Dwss=true -- "$PWD/cert.pem" "$PWD/key.pem"
```

The server prints `publishing on wss://0.0.0.0:8443/updates`. Then open `index.html` in
a browser (straight from disk works) and press **Connect**.

**The certificate.** A browser only opens `wss://` connections to servers it trusts,
and never prompts for them. With the self-signed certificate, first visit
<https://localhost:8443/> and accept the warning. The page then fails to load, because
the server only speaks WebSocket, but the browser now trusts the certificate. A
certificate made with [mkcert](https://github.com/FiloSottile/mkcert) is trusted from
the start.

To check without a browser:

```sh
NODE_EXTRA_CA_CERTS=cert.pem node smoke-test.js wss://localhost:8443/updates
```

## How it works

ZWS 2.0 ([RFC 45](https://rfc.zeromq.org/spec/45/)) carries ZeroMQ over WebSocket.
Each WebSocket binary message is one frame: a flags byte (MORE `1`, COMMAND `2`)
followed by the body.

Browsers can only offer the bare `ZWS2.0` subprotocol. The `ZWS2.0/NULL`,
`/PLAIN` and `/CURVE` names contain a `/`, which the browser WebSocket API rejects in
a subprotocol. Bare ZWS2.0 has no ZMTP security handshake. Each side sends its routing
id as its first message, then messages flow. So:

- There's no socket-type check: connect to a compatible socket (SUB to PUB or XPUB).
- There's no CURVE or PLAIN: security comes from TLS, which authenticates the server
  through its certificate, plus whatever your application adds.

Subscriptions are data frames, `0x01` + topic to subscribe and `0x00` + topic to
unsubscribe, as in ZMTP 3.0. The browser handles TLS, masking and WebSocket pings;
zlibzmq answers pings and close frames on bare ZWS2.0 connections too.

`server.c` uses only the public C API with `ZMQ_BUILD_DRAFT_API`, since the
`ZMQ_WSS_*` options are draft API. Rebuild zlibzmq with `-Dwss=true` to get `wss://`;
`ws://` works without it.
