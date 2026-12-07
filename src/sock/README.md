# sock: SocketBase and socket types

Overview: [docs/architecture.md](../../docs/architecture.md).

## Composition

`SocketBase` holds everything common to all sockets. Socket-type behaviour
is a tagged union, `Variant`, and `SocketBase` dispatches to it with
`switch (self.variant) { inline else => |*v| v.xsend(self, msg) }`.
Composite types embed the type they extend: REQ wraps DEALER and REP wraps
ROUTER, mirroring libzmq's inheritance.

```mermaid
classDiagram
    class SocketBase {
        own: Own
        mailbox: Mailbox
        pipes: []*Pipe
        variant: Variant
        send(msg, flags)
        recv(msg, flags)
        bind(uri) / connect(uri)
        close()
        processCommands(timeout, throttle)
        attachPipe / readActivated / writeActivated / pipeTerminated
    }
    class Variant {
        <<union>>
        pair: Pair
        dealer: Dealer
        req: Req
        router: Router
        rep: Rep
        push: Push
        pull: Pull
    }
    class Pair {
        pipe: ?*Pipe
    }
    class Push {
        lb: LoadBalancer
    }
    class Pull {
        fq: FairQueue
    }
    class Dealer {
        fq: FairQueue
        lb: LoadBalancer
        sendPipe() / recvPipe()
    }
    class Req {
        dealer: Dealer
        receiving_reply / message_begins
        reply_pipe: ?*Pipe
    }
    class Router {
        fq: FairQueue
        out_pipes: routing id → Pipe
        anonymous_pipes: []*Pipe
        prefetched_id / prefetched_msg
    }
    class Rep {
        router: Router
        sending_reply / request_begins
    }
    class Options {
        hwm, linger, timeouts, routing_id ...
    }

    SocketBase *-- Variant
    SocketBase *-- Options : own.options
    Variant <|-- Pair
    Variant <|-- Dealer
    Variant <|-- Req
    Variant <|-- Router
    Variant <|-- Rep
    Variant <|-- Push
    Variant <|-- Pull
    Req *-- Dealer
    Rep *-- Router
    Dealer ..> LoadBalancer
    Dealer ..> FairQueue
    Router ..> FairQueue
    Push ..> LoadBalancer
    Pull ..> FairQueue
```

### Hooks each variant implements

| Hook | Called from | Purpose |
|---|---|---|
| `xattachPipe` | `SocketBase.attachPipe` (connect, or `bind` command) | add pipe to LB/FQ/routing table |
| `xsend` / `xrecv` | `SocketBase.send` / `recv` | pattern semantics; return `Again` when it would block |
| `xhasIn` / `xhasOut` | `ZMQ_EVENTS` (and later `zmq_poll`) | readiness |
| `xreadActivated` / `xwriteActivated` | `Pipe` on `activate_read` / `activate_write` | return a pipe to the active set |
| `xpipeTerminated` | `Pipe` after its termination handshake | forget the pipe |
| `xsetsockopt` (optional) | `SocketBase.setsockopt` | type-specific options; returns `true` if it handled the option |
| `initOptions`, `deinit` (optional) | `create` / `destroy` | defaults, cleanup |

## Unbind / disconnect (inproc)

`zmq_unbind` and `zmq_disconnect` both call `SocketBase.termEndpoint`, as in
libzmq:

1. If the socket bound `uri`, the address is removed from the context's
   endpoint registry. Existing connections stay up, and the address can be
   bound again.
2. Otherwise, every pipe this socket connected to `uri` (tracked in
   `inprocs`) is terminated with `delay = true`, so the peer can still read
   messages that were already queued.
3. If neither applies, the call fails with `ENOENT`.

`inprocs` entries are dropped in `pipeTerminated`, so a pipe that goes away
for another reason (peer closed, PAIR rejecting a second peer) is not
terminated twice.

## Blocking send / recv

`xsend`/`xrecv` never block. `SocketBase` turns `Again` into waiting on its
own mailbox. Any command that makes progress possible (`activate_read`,
`activate_write`, `bind`, ...) wakes the waiting thread, and it retries.

```mermaid
flowchart TD
    start(["send(msg, flags)"]) --> term{"ctx_terminated?"}
    term -- yes --> eterm["error.Term (ETERM)"]
    term -- no --> pc0["processCommands(0, throttle=true)<br/>(at most once per 1 ms)"]
    pc0 --> x1["variant.xsend(msg)"]
    x1 -- ok --> done(["return"])
    x1 -- Dropped --> dropped{"nonblocking?"}
    dropped -- no --> discard["discard msg, report success"]
    dropped -- yes --> again
    x1 -- Again --> nb{"ZMQ_DONTWAIT or<br/>sndtimeo == 0?"}
    nb -- yes --> again["error.Again (EAGAIN)"]
    nb -- no --> wait["processCommands(timeout)<br/>blocks on mailbox signaler fd"]
    wait --> x2["variant.xsend(msg)"]
    x2 -- ok --> done
    x2 -- Again --> timeout{"deadline passed?"}
    timeout -- yes --> again
    timeout -- no --> wait
    wait -- "stop command" --> eterm
```

`recv` is the same shape, with two differences:
- on the fast path it checks commands only every 100 calls (`inbound_poll_rate`);
- its first pass doesn't block if commands haven't been checked recently.

## REQ / REP envelopes

```mermaid
sequenceDiagram
    participant U1 as app (REQ)
    participant REQ as Req → Dealer
    participant REP as Rep → Router
    participant U2 as app (REP)

    U1->>REQ: send("ping")
    REQ->>REP: [empty delimiter, MORE] + "ping" via LoadBalancer (reply_pipe remembered)
    U2->>REP: recv
    REP->>REP: Router.xrecv yields [routing id] + [empty] ...
    REP->>REP: envelope frames copied straight into the outgoing reply (Router.xsend)
    REP-->>U2: "ping" (sending_reply = true)
    U2->>REP: send("pong")
    REP->>REQ: [routing id] selects the out pipe, then [empty] + "pong"
    U1->>REQ: recv
    REQ->>REQ: recvReplyPipe: only from reply_pipe, check empty delimiter
    REQ-->>U1: "pong" (receiving_reply = false)
```

With `ZMQ_REQ_CORRELATE`, REQ prepends a 4-byte request id and drops replies
whose id doesn't match. With `ZMQ_REQ_RELAXED`, a new `send` is allowed
before the reply arrives.

## ROUTER peer identification

A pipe joins the routing table once the peer's routing id is known. That is
the first message on the pipe, or `ZMQ_CONNECT_ROUTING_ID` for connects we
initiated. Until then it sits in `anonymous_pipes`. `identifyPeer` is retried
on `xreadActivated`.

```mermaid
flowchart LR
    attach["xattachPipe(pipe)"] --> id{"routing id known?"}
    id -- "connect_routing_id set" --> table
    id -- "first msg is routing id" --> dup{"already in out_pipes?"}
    id -- "empty id or ZMQ_ROUTER_RAW" --> gen["generate 5-byte id<br/>0x00 + u32 counter"] --> table
    id -- "not arrived yet" --> anon["anonymous_pipes"]
    anon -- "xreadActivated" --> id
    dup -- no --> table["out_pipes[id] = pipe<br/>fq.attach(pipe)"]
    dup -- "yes, ZMQ_ROUTER_HANDOVER" --> takeover["old pipe renamed + terminated"] --> table
    dup -- "yes, no handover" --> anon
```
