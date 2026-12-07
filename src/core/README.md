# core: messages, lock-free queues, mailboxes

Overview: [docs/architecture.md](../../docs/architecture.md).

## Building blocks

```mermaid
flowchart BT
    yqueue["YQueue(T, N)<br/>chunked SPSC queue,<br/>atomic spare chunk"]
    ypipe["YPipe(T, N)<br/>lock-free SPSC pipe,<br/>reader-asleep detection"]
    conflate["YPipeConflate<br/>newest message only, mutex"]
    signaler["Signaler<br/>eventfd (Linux) / socketpair (macOS)"]
    mailbox["Mailbox(Command)<br/>N writers (mutex) → 1 reader"]
    safe["SafeMailbox(T)<br/>condvar, for future thread-safe sockets"]
    msg["Msg<br/>64-byte zmq_msg_t"]
    metadata["Metadata<br/>refcounted properties"]

    yqueue --> ypipe
    ypipe --> mailbox
    signaler --> mailbox
    signaler --> safe
    ypipe -- "YPipe(Msg) in pipe/pipe.zig" --> msg
    conflate --> msg
    metadata --> msg
```

`err.zig` (Zig error set ↔ errno), `clock.zig`, `random.zig` and `z85.zig`
are leaves with no dependencies inside the library.

## YPipe: the reader-asleep protocol

The only word shared by writer and reader is `c`. The writer moves `c`
forward on `flush`. When the reader finds nothing new, it swaps `c` to null,
meaning "I'm going to sleep". The writer's next `flush` sees the null and
returns `false`, which tells the caller to wake the reader through another
channel.

```mermaid
sequenceDiagram
    participant W as writer
    participant C as c (atomic)
    participant R as reader

    W->>W: write(item, incomplete=false): f = back
    W->>C: flush: CAS(c: w → f)
    alt reader awake (c == w)
        C-->>W: ok → flush returns true, no wakeup needed
    else reader asleep (c == null)
        W->>C: store f
        C-->>W: flush returns false → caller wakes the reader
        Note over W,R: Mailbox: signaler.send()<br/>Pipe: activate_read command
    end
    R->>C: checkRead: CAS(c: front → null)
    alt new items flushed (c != front)
        C-->>R: r = c → prefetch everything up to c
    else nothing new
        C-->>R: c = null, reader is now asleep
    end
```

Incomplete items (the frames of a multipart message before the last one)
are never flushed on their own, so a reader sees multipart messages
atomically. `unwrite` pops them back for rollback.

## Mailbox

```mermaid
sequenceDiagram
    participant W1 as writer thread
    participant MB as Mailbox
    participant S as Signaler fd
    participant R as reader thread

    W1->>MB: send(cmd): lock, cpipe.write + flush, unlock
    alt flush returned false (reader asleep)
        W1->>S: send (fd becomes readable)
    end
    R->>MB: recv(timeout)
    alt active (draining)
        MB-->>R: cpipe.read() until empty, then active = false
    else asleep
        R->>S: wait(timeout) (poll on the fd)
        R->>S: recv (consume the signal)
        MB-->>R: active = true, cpipe.read()
    end
```

The signaler fd is what pollers register (I/O threads, reaper) and what
`ZMQ_FD` returns to applications.

## Msg

`Msg` is an `extern struct` with the same size and alignment as
`zmq_msg_t`. `kind` decides where the payload lives:

```mermaid
flowchart LR
    init["zmq_msg_init_size(len)"] --> small{"len <= 33?"}
    small -- yes --> vsm["vsm<br/>payload inline"]
    small -- no --> lmsg["lmsg<br/>heap Content + payload in one block"]
    data["zmq_msg_init_data(ptr, ffn)"] --> ffn{"ffn == null?"}
    ffn -- yes --> cmsg["cmsg<br/>borrowed, never freed"]
    ffn -- no --> lmsg2["lmsg<br/>Content → user buffer, ffn on release"]
    ext["initExternalStorage (decoders)"] --> zcl["zclmsg<br/>Content in caller buffer"]
    ctl["initDelimiter / Join / Leave"] --> control["delimiter / join / leave<br/>no payload"]
```

- `copy` shares `lmsg`/`zclmsg` content. The first copy sets `Flags.shared`
  and sets the refcount to 2; later copies increment it. Other kinds are
  duplicated bitwise.
- `close` releases the content when the message is not shared or the
  refcount drops to zero, and releases the metadata reference.
- `move` is close-then-bitwise-move; the source becomes an empty `vsm`.
- `kind == closed` (0) marks a closed message. Valid kinds start at 101, so
  `check()` catches use of uninitialised or closed messages (EFAULT).
