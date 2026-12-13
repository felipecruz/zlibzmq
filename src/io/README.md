# src/io — network connections

Port of libzmq's session / engine / listener / connecter layer. Everything here
lives in io threads (the socket's own thread only creates the objects).

```
 application thread                 io thread(s)
 ──────────────────                 ────────────────────────────────────────────
 SocketBase ── pipe ──────────────► Session ◄── attach ── Connecter (connect side)
     │  (owns)                         │  owns                   or Listener (bind side)
     ├── Listener (bind)               └── StreamEngine ── fd ── peer
     └── Session  (connect)                 (ZMTP or raw)
```

| File | libzmq | Role |
|---|---|---|
| `session.zig` | `session_base_t`, `req_session_t`, `radio_session_t`, `dish_session_t` | Owns the pipe to the socket and the current engine; reconnects (connect side); REQ reply shape check; RADIO/DISH group frames and JOIN/LEAVE commands; ZAP pipe. |
| `stream_engine.zig` | `stream_engine_base_t`, `zmtp_engine_t`, `raw_engine_t` | Greeting + version negotiation (1.0, 2.0, 3.0, 3.1), mechanism handshake, heartbeats, handshake timeout, raw mode for ZMQ_STREAM. |
| `udp_engine.zig` | `udp_engine_t` | udp:// endpoints: one datagram per message, `[group len][group][body]` (RADIO/DISH) or raw with an "ip:port" frame (DGRAM); multicast setup. The session creates it directly, with no connecter. |
| `listener.zig` | `stream_listener_base_t`, `tcp_listener_t`, `ipc_listener_t` | Accepts connections; each gets an engine and a new session. |
| `connecter.zig` | `stream_connecter_base_t`, `tcp_connecter_t`, `ipc_connecter_t` | One connect attempt with reconnect backoff/jitter, connect timeout, reconnect-stop. |
| `endpoint.zig` | `endpoint_uri_pair_t` | Local/remote endpoint strings for monitor events. |

Addresses and socket tuning are in `src/net/`; codecs and mechanisms in `src/zmtp/`.

## Connect

1. `SocketBase.connect` creates a `Session` (active) and, unless `ZMQ_IMMEDIATE`, the
   socket↔session pipe right away, then `launchChild(session)`.
2. On `plug` the session launches a `Connecter`, which opens a non-blocking socket.
3. When connected, the connecter creates a `StreamEngine`, sends `attach` to the
   session and terminates itself.
4. The engine exchanges greetings; once the handshake is done it calls
   `session.engineReady()` (creating the pipe if it doesn't exist yet).
5. On error the engine calls `session.engineError()` and frees itself; an active
   session starts a new connecter after `ZMQ_RECONNECT_IVL` (the pipe survives, so
   queued messages are kept, unless `ZMQ_IMMEDIATE`, where it is hiccuped and dropped).

## Bind

`SocketBase.bind` creates a `Listener`, binds it synchronously (so errors and
`ZMQ_LAST_ENDPOINT` are available at once) and launches it. Each accepted fd gets an
engine and a passive session owned by the listener; the session creates the pipe to the
socket once the handshake succeeds, and terminates when the connection dies.

## Engine state machines

libzmq uses member-function pointers for "what to do with the next outbound message"
(`next_msg`) and "what to do with the next decoded message" (`process_msg`); here they are
enums dispatched with a switch:

```
next_msg:    routing_id_msg → pull_msg_from_session                         (ZMTP < 3)
             next_handshake_command → pull_and_encode ⇄ produce_ping/pong     (ZMTP 3.x)
process_msg: process_routing_id_msg → push_msg_to_session                    (ZMTP < 3)
             process_handshake_command → write_credential → decode_and_push  (ZMTP 3.x)
                                         ⇄ push_one_then_decode_and_push (session full)
             push_raw_msg_to_session                                          (raw)
```

## Termination

Sessions, listeners and connecters are `Own` children in the ownership tree: the socket
terminates its endpoints when it closes (or on `zmq_unbind`/`zmq_disconnect`), each
waits for its own children and pipes, and frees itself once all acks are in. A session
with a pipe waits up to `ZMQ_LINGER` for queued messages to be written.
