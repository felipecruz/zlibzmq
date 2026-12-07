# actor: context, objects, commands, threads

Overview: [docs/architecture.md](../../docs/architecture.md).

## Types

`Object` is the base of everything that can receive commands. `Own` adds
participation in the ownership tree (termination handshake). Concrete types
embed them and are recovered with `@fieldParentPtr` (`fromObject`, `fromOwn`);
`Object.kind` selects the concrete `processCommand`.

```mermaid
classDiagram
    class Object {
        ctx: *Ctx
        tid: u32
        kind: io_thread | reaper | socket | pipe
        processCommand(Command)
        sendBind / sendActivateRead / sendPipeTerm / sendTerm / sendReap ...()
    }
    class Own {
        object: Object
        options: Options
        owner: ?*Own
        owned: []*Own
        sent_seqnum / processed_seqnum
        term_acks: i32
        terminate()
        processTerm(linger)
        processTermAck()
    }
    class Ctx {
        slots: []?*Mailbox
        term_mailbox: Mailbox
        reaper: Reaper
        io_threads: []IoThread
        sockets: []*SocketBase
        endpoints: inproc address → Endpoint
        pending: []PendingConnection
        sendCommand(tid, Command)
        createSocket() / destroySocket()
        terminate() / shutdown()
    }
    class IoThread {
        object: Object
        mailbox: Mailbox
        poller: Poller
    }
    class Reaper {
        object: Object
        mailbox: Mailbox
        poller: Poller
        sockets: u32
    }
    class SocketBase {
        own: Own
        mailbox: Mailbox
        pipes: []*Pipe
        variant: Variant
    }
    class Pipe {
        object: Object
    }

    Object <|-- Own : embedded
    Object <|-- IoThread : embedded
    Object <|-- Reaper : embedded
    Object <|-- Pipe : embedded
    Own <|-- SocketBase : embedded
    Ctx "1" o-- "1" Reaper
    Ctx "1" o-- "*" IoThread
    Ctx "1" o-- "*" SocketBase
    Object --> Ctx : ctx
```

Pipes are plain `Object`s, not `Own`s. They live in their socket's thread
(same `tid`) and are terminated by their own `pipe_term` handshake (see
[pipe/README.md](../pipe/README.md)).

## Command routing

```mermaid
sequenceDiagram
    participant Sender as sender Object (any thread)
    participant Ctx
    participant MB as Mailbox[dest.tid]
    participant Thread as owner thread of dest
    participant Dest as destination Object

    Sender->>Ctx: send(dest, args) → ctx.sendCommand(dest.tid, cmd)
    Ctx->>MB: slots[tid].send(cmd)
    Note right of MB: writers serialise on a mutex,<br/>signaler fd made readable only if the reader slept
    alt socket thread
        Thread->>MB: SocketBase.processCommands(timeout) → recv
    else io thread / reaper
        Thread->>MB: Poller inEvent on mailbox fd → recv until Again
    end
    MB-->>Thread: cmd
    Thread->>Dest: cmd.destination.processCommand(cmd)
    Dest->>Dest: switch on kind → SocketBase / Pipe / IoThread / Reaper
```

Commands that create work for an `Own` (e.g. `bind`, `own`) bump the
destination's `sent_seqnum` when sent; processing them calls
`processSeqnum`. An object is destroyed only when `processed == sent`, so no
command can arrive after it is freed.

## Ownership and termination

```mermaid
stateDiagram-v2
    [*] --> Active
    Active --> Terminating : terminate() (no owner) / term from owner
    note right of Terminating
        processTerm(linger):
        send term to every owned child,
        term_acks += children (+ pipes for sockets),
        terminating = true
    end note
    Terminating --> Terminating : term_ack / pipeTerminated → term_acks -= 1
    Terminating --> Destroyed : term_acks == 0 and processed_seqnum == sent_seqnum
    note right of Destroyed
        send term_ack to owner (if any),
        processDestroy: socket.destroyed = true
        (the reaper frees it)
    end note
    Destroyed --> [*]
```

A child that wants to die asks its owner (`term_req`), so the owner never
sends `term` to an object that already freed itself. Sockets have no owner
and start termination directly. In Phase 4 sessions, listeners and
connecters will be owned by their socket and live in I/O threads.

## Context lifecycle

```mermaid
stateDiagram-v2
    [*] --> Starting : zmq_ctx_new
    Starting --> Running : first zmq_socket → start()<br/>create reaper + io threads, fill slots
    Starting --> Freed : zmq_ctx_term (no sockets ever)
    Running --> Terminating : zmq_ctx_term / zmq_ctx_shutdown<br/>stop sent to every socket (ETERM)
    Terminating --> Terminating : sockets closed and reaped
    Terminating --> Freed : last socket gone → reaper sends done<br/>zmq_ctx_term returns
    Freed --> [*]
```

Inproc connects to addresses nobody has bound yet are queued in
`Ctx.pending`. `zmq_ctx_term` binds a throwaway PAIR to each of them first,
so their pipes go through the normal termination handshake.

### Inproc connect

Whichever of bind and connect happens second completes the connection. The
connecting socket always creates the pipe pair.

```mermaid
sequenceDiagram
    participant C as connecting SocketBase
    participant Ctx
    participant B as binding SocketBase

    alt bind happened first
        C->>Ctx: findEndpoint(addr) (bumps B's seqnum)
        C->>C: Pipe.createPair, attachPipe(pipes[0])
        C->>B: bind(pipes[1]) command
        B->>B: attachPipe(pipes[1]), processSeqnum
    else connect happened first
        C->>C: Pipe.createPair, attachPipe(pipes[0]), send routing id
        C->>Ctx: pendConnection(addr, pipes) (bumps C's seqnum)
        B->>Ctx: bind: registerEndpoint, connectPending(addr)
        Ctx->>B: connectInprocSockets(.bind_side): fix HWMs, attach pipes[1]
        B->>C: inproc_connected (C processSeqnum)
    end
```

## Poller

`src/poll/poller.zig` is the reactor behind every I/O thread and the reaper.
Each `Poller` owns one worker thread. It starts by applying the context's
`ZMQ_THREAD_*` options to itself (`src/os/thread.zig`), the way libzmq's
`thread_t` does, except that settings the OS refuses are ignored, not asserted. Users register an fd with a `Sink`
(pointer + vtable of `inEvent`/`outEvent`/`timerEvent`). The loop exits when
no fds and no timers are left, which is how `stop` ends a thread: the
owner removes its mailbox fd.

```mermaid
flowchart LR
    start["Poller.start(params)<br/>spawn thread"] --> setup["os/thread.configureCurrent<br/>block signals, sched policy/priority,<br/>affinity (Linux), name ZMQbg/IO/n"]
    setup --> loop
    loop{"load == 0 and<br/>no timers?"} -- yes --> exit["thread exits<br/>(joined by deinit)"]
    loop -- no --> timers["executeTimers()<br/>→ Sink.timerEvent"]
    timers --> wait["kevent / epoll_wait<br/>(until next timer)"]
    wait --> dispatch["dispatch: Sink.inEvent / outEvent"]
    dispatch --> retired["free entries removed<br/>during this iteration"]
    retired --> loop
```

Today's sinks are:
- the `IoThread` and `Reaper` mailboxes, which drain commands;
- sockets being reaped, whose `SocketBase.inEvent` runs `processCommands` and then `checkDestroy`.
