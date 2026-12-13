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
        pub: Pub
        sub: Sub
        xpub: XPub
        xsub: XSub
        stream: Stream
        client / server / gather / scatter / channel / peer
    }
    class XPub {
        subscriptions: Mtrie(*Pipe)
        dist: Dist
        pending (un)subscriptions
    }
    class XSub {
        subscriptions: Trie
        fq: FairQueue
        dist: Dist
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
    Variant <|-- XPub
    Variant <|-- XSub
    Variant <|-- Pub
    Variant <|-- Sub
    Pub *-- XPub
    Sub *-- XSub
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
| `xhasIn` / `xhasOut` | `ZMQ_EVENTS`, and through it `zmq_poll` / `zmq_poller` | readiness |
| `xreadActivated` / `xwriteActivated` | `Pipe` on `activate_read` / `activate_write` | return a pipe to the active set |
| `xpipeTerminated` | `Pipe` after its termination handshake | forget the pipe |
| `xsetsockopt` / `xgetsockopt` (optional) | `SocketBase.setsockopt` / `getsockopt`, before the generic options | type-specific options; return `true` if they handled the option |
| `initOptions`, `deinit` (optional) | `create` / `destroy` | defaults, cleanup |

## Thread-safe sockets (CLIENT, SERVER, RADIO, DISH, GATHER, SCATTER, CHANNEL, PEER)

A variant that declares `pub const thread_safe = true` makes `SocketBase`
work as libzmq's `_thread_safe` sockets:

- Every public entry point (`send`, `recv`, `setsockopt`, `bind`, `close`,
  ...) holds `sync`, a **recursive** mutex: an API call may send a command
  to the socket itself (e.g. `bind` launching a listener as its child), and
  that command goes through the same lock.
- The mailbox is a `SafeMailbox`: commands sit in a ypipe guarded by `sync`,
  and a blocked `send`/`recv` waits on its condition variable, which
  releases `sync` so other threads can use the socket meanwhile.
- There is no `ZMQ_FD` (it fails with `EINVAL`). Instead the mailbox wakes
  registered signalers: each `zmq_poller` holding the socket registers one
  (polled first in its pollset, `zmq_poller_fd` exposes it), and the reaper
  registers its own once the socket is closed. `zmq_poll` switches to a
  `zmq_poller` internally when an item is thread-safe.

None of these types allows multipart messages: sending with `ZMQ_SNDMORE`
fails with `EINVAL`, and multipart messages from peers are dropped. SERVER
and PEER give each peer a 32-bit routing id, carried in the message
(`zmq_msg_routing_id` / `zmq_msg_set_routing_id`) rather than in a frame.

## RADIO / DISH / DGRAM

Messages carry a group (`zmq_msg_set_group`, up to 255 bytes; up to 14
are stored inline, longer ones in a reference-counted block). DISH joins
and leaves groups with `zmq_join` / `zmq_leave`; each sends a join or leave
message to every RADIO peer, and a new or hiccuped pipe gets all current
joins again. RADIO sends a message to the pipes that joined its group.
Over TCP/IPC the sessions translate (`src/io/session.zig`): a message
goes out as a group frame then a body frame, and joins/leaves go out as
ZMTP `JOIN` / `LEAVE` commands.

`udp://` endpoints don't carry joins: their pipe is attached with
`subscribe_to_all` and RADIO sends it everything, and DISH filters on
receipt. RADIO connects (sends to the address), DISH binds (receives);
the other way around fails with `ENOCOMPATPROTO`. DGRAM binds only and
exchanges two-part messages, the peer's "ip:port" then the datagram.

## PUB / SUB

Subscriptions flow upstream as messages; data flows downstream through
`Dist`, which sends each message to the pipes whose subscriptions match.

```mermaid
sequenceDiagram
    participant A1 as app (SUB)
    participant SUB as Sub → XSub
    participant PUB as Pub → XPub
    participant A2 as app (PUB)

    A1->>SUB: setsockopt(ZMQ_SUBSCRIBE, "a")
    SUB->>SUB: Trie.add("a") (cached for future publishers)
    SUB->>PUB: subscribe command "a" (Dist.sendToAll)
    PUB->>PUB: xreadActivated: Mtrie.add("a", pipe)
    A2->>PUB: send("abc")
    PUB->>PUB: Mtrie.match("abc") → Dist.match(pipe)
    PUB->>SUB: "abc" (Dist.sendToMatching; full pipes drop it unless ZMQ_XPUB_NODROP)
    A1->>SUB: recv
    SUB->>SUB: Trie.check("abc") (SUB filters; XSUB passes everything)
    SUB-->>A1: "abc"
```

XPUB also hands (un)subscriptions to the application as messages (a 1/0
byte followed by the topic): new ones only, every one with
`ZMQ_XPUB_VERBOSE[R]`, or all of them for the application to apply itself
with `ZMQ_XPUB_MANUAL`. When a subscriber goes away, `Mtrie.rmAll` reports
the topics nobody wants any more as unsubscriptions.

## Socket monitor

`zmq_socket_monitor[_versioned]` creates an internal PAIR, PUB or PUSH socket
bound to an inproc endpoint and publishes events on it (format v1:
`[u16 event, u32 value]` then the endpoint; v2: event, value count, values,
local and remote endpoint). `SocketBase.event` is the entry point for
raising events; inproc raises none in libzmq, so until TCP arrives the only
event is `ZMQ_EVENT_MONITOR_STOPPED`, sent when monitoring stops, the socket
closes or the context terminates. Unlike libzmq, events are sent with
`ZMQ_DONTWAIT`: if nobody reads the monitor endpoint they are dropped rather
than blocking the monitored socket.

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
