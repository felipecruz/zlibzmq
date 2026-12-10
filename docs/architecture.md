# zlibzmq architecture

zlibzmq follows libzmq's design closely: an actor model where every object
lives in exactly one thread and objects in different threads talk only by
sending **commands** to each other's **mailboxes**. Messages between sockets
travel through lock-free **pipes**, not through mailboxes.

Per-subsystem details, with more diagrams:

| Directory | What lives there | Doc |
|---|---|---|
| `src/c_api.zig` | the exported `zmq_*` C ABI | this page |
| `src/actor/` | context, objects, ownership, commands, I/O threads, reaper | [actor/README.md](../src/actor/README.md) |
| `src/sock/` | `SocketBase` and the socket types | [sock/README.md](../src/sock/README.md) |
| `src/pipe/` | message pipes, load balancing, fair queueing, distribution (`dist`) | [pipe/README.md](../src/pipe/README.md) |
| `src/sub/` | subscription tries for PUB/SUB (`trie`, `mtrie`, `radix_tree`) | [sub/README.md](../src/sub/README.md) |
| `src/core/` | messages, lock-free queues, mailboxes, signalers, errors | [core/README.md](../src/core/README.md) |
| `src/poll/` | kqueue/epoll reactor for io threads; `zmq_poll`, `zmq_poller`, `zmq_timers` for applications | [actor/README.md](../src/actor/README.md#poller) |
| `src/io/` | network connections: sessions, stream engine (ZMTP/raw), listeners, connecters | [io/README.md](../src/io/README.md) |
| `src/net/` | TCP/IPC addresses, name resolution, socket tuning | — |
| `src/zmtp/` | ZMTP frame encoders/decoders, security mechanisms (NULL), ZAP client | — |
| `src/proxy.zig` | `zmq_proxy` / `zmq_proxy_steerable` | — |
| `src/os/` | thin libc wrappers (mutex, condvar, fds, background thread setup) | — |

## Layers

Arrows mean "calls into / depends on".

```mermaid
flowchart TD
    app["C application<br/>(zmq.h)"] --> capi["c_api.zig<br/>ABI + errno"]
    capi --> ctx["actor/ctx.zig<br/>Ctx"]
    capi --> sb["sock/socket_base.zig<br/>SocketBase"]
    capi --> msg["core/msg.zig<br/>Msg"]
    sb --> variants["sock/*.zig<br/>Pair, Dealer, Req, Router, Rep, ..."]
    sb --> io["io/*.zig<br/>Session, StreamEngine, Listener, Connecter"]
    io --> pipe
    io --> zmtp["zmtp/*.zig<br/>Encoder, Decoder, Mechanism"]
    io --> net["net/*.zig<br/>TcpAddress, IpcAddress, tcp, ip"]
    io --> poller
    variants --> lbfq["pipe/lb_fq.zig<br/>LoadBalancer, FairQueue"]
    lbfq --> pipe["pipe/pipe.zig<br/>Pipe"]
    sb --> pipe
    sb --> actor["actor/object.zig, own.zig<br/>Object, Own, Command"]
    pipe --> actor
    ctx --> actor
    ctx --> threads["actor/io_thread.zig, reaper.zig"]
    threads --> poller["poll/poller.zig<br/>kqueue / epoll"]
    actor --> mailbox["core/mailbox.zig<br/>Mailbox"]
    pipe --> ypipe["core/ypipe.zig<br/>YPipe"]
    mailbox --> ypipe
    mailbox --> signaler["core/signaler.zig<br/>eventfd / socketpair"]
    ypipe --> yqueue["core/yqueue.zig"]
    poller --> os["os/*.zig + sys (translate-c)"]
    signaler --> os
```

## Threads and mailboxes

Every thread that runs objects owns one mailbox, identified by a **tid**
(slot index in `Ctx.slots`). Sending a command means writing it into the
destination object's mailbox; the owning thread later dispatches it with
`Object.processCommand`.

```mermaid
flowchart LR
    subgraph appthread["application thread(s)"]
        s1["SocketBase A<br/>tid = 4"]
        s2["SocketBase B<br/>tid = 5"]
    end
    subgraph reaperthread["reaper thread"]
        reaper["Reaper<br/>tid = 1"]
    end
    subgraph iothread["I/O thread(s)"]
        io["IoThread<br/>tid = 2.."]
    end
    term["term mailbox<br/>tid = 0<br/>(zmq_ctx_term waits here)"]

    s1 -- "bind, activate_read, pipe_term..." --> s2
    s2 -- "activate_write, pipe_term_ack..." --> s1
    s1 -- "reap (zmq_close)" --> reaper
    reaper -- "done" --> term
    pp[("Pipe pair: messages<br/>lock-free, no mailbox")]
    s1 <==> pp <==> s2
```

Slots: `0` = term mailbox, `1` = reaper, `2 .. 2+io_threads` = I/O threads,
then one slot per socket. Socket slots are recycled when a socket is reaped.

A socket's mailbox is only read by whoever is driving the socket: the
application thread (inside `zmq_send`/`zmq_recv`/`zmq_getsockopt(ZMQ_EVENTS)`)
while it is open, and the reaper thread after `zmq_close`.

## Life of a message (inproc REQ → REP)

```mermaid
sequenceDiagram
    autonumber
    participant App as app (zmq_send)
    participant REQ as SocketBase (REQ)
    participant LB as LoadBalancer
    participant P as Pipe (REQ side)
    participant MB as REP mailbox
    participant REP as SocketBase (REP)
    participant App2 as app (zmq_recv)

    App->>REQ: send(msg)
    REQ->>REQ: processCommands(0, throttle)
    REQ->>LB: Req.xsend → Dealer.sendPipe
    LB->>P: write(empty envelope frame + body)
    LB->>P: flush()
    alt reader was asleep (ypipe flush returned false)
        P->>MB: activate_read command
    end
    App2->>REP: recv(msg)
    REP->>REP: xrecv → Again (pipe inactive)
    REP->>MB: processCommands(timeout) blocks on signaler
    MB-->>REP: activate_read → Pipe.processActivateRead
    REP->>REP: Router.xreadActivated (pipe back to active set)
    REP->>REP: xrecv → Pipe.read() returns the message
    Note over REP,P: every `lwm` messages read, the reader sends<br/>activate_write(msgs_read) back so the writer's HWM window advances
```

## Shutdown: `zmq_close` and `zmq_ctx_term`

```mermaid
sequenceDiagram
    autonumber
    participant App as application
    participant Ctx
    participant S as SocketBase
    participant R as Reaper thread
    participant Peer as peer Pipe

    App->>S: zmq_close → close()
    S->>R: reap(socket)
    R->>S: startReaping: watch S's mailbox fd from the reaper poller
    R->>S: Own.terminate → SocketBase.processTerm
    S->>Peer: pipe_term for each pipe
    Peer-->>S: pipe_term_ack (processed in the reaper thread)
    S->>S: pipeTerminated → unregisterTermAck → term_acks == 0
    S->>S: Own.processDestroy sets destroyed
    R->>Ctx: destroySocket (slot freed)
    R->>R: reaped (sockets -= 1)

    App->>Ctx: zmq_ctx_term
    Ctx->>S: stop (to every open socket: blocking calls return ETERM)
    Note over App,S: the application closes its remaining sockets
    Ctx->>Ctx: last socket destroyed while terminating → reaper.stop()
    R->>Ctx: done → term mailbox
    Ctx->>Ctx: stop I/O threads, join, free everything
```

## C ABI layer

`src/c_api.zig` has one Zig function per `zmq_*` declaration in
`include/zmq.h`. At compile time it walks every declaration of the
translate-c'd header, checks that the Zig implementation has the identical
type and `@export`s it. Draft functions are skipped unless `-Ddraft=true`.

```mermaid
flowchart LR
    hdr["include/zmq.h"] -- "translate-c" --> zmq_h["zmq_h module"]
    zmq_h -- "std.meta.declarations" --> loop["comptime export loop"]
    impl["fn zmq_* in c_api.zig"] --> loop
    loop -- "type mismatch / missing" --> ce["@compileError"]
    loop -- "ok" --> exp["@export → libzmq.{a,dylib,so}"]
```

Inside the library everything returns Zig errors (`core/err.zig`). The C API
converts them to `errno` + `-1`/`NULL` with `fail()`.
