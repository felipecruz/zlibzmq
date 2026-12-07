# pipe: message pipes, load balancing, fair queueing

Overview: [docs/architecture.md](../../docs/architecture.md).

## Pipe pair

A connection between two sockets (later: socket ↔ session) is a pair of
`Pipe` objects sharing two single-producer/single-consumer `YPipe`s. Each
side writes into its `out_pipe` and reads from its `in_pipe`. Messages never
go through mailboxes; only flow-control and termination **commands** do.

```mermaid
flowchart LR
    subgraph A["socket A thread"]
        PA["Pipe A<br/>sink = SocketBase A"]
    end
    subgraph B["socket B thread"]
        PB["Pipe B<br/>sink = SocketBase B"]
    end
    Y1[("YPipe A→B<br/>(UPipe: normal or conflate)")]
    Y2[("YPipe B→A")]

    PA -- "write / flush" --> Y1 -- "read" --> PB
    PB -- "write / flush" --> Y2 -- "read" --> PA
    PA -.->|"activate_read<br/>pipe_term, pipe_hwm"| PB
    PB -.->|"activate_write(msgs_read)<br/>pipe_term_ack"| PA
```

`createPair(parents, hwms, conflates)` builds both ends. A conflating
direction uses `YPipeConflate` (keeps only the newest message) instead of
`YPipe`.

## Flow control (HWM / LWM)

```mermaid
sequenceDiagram
    participant W as writer Pipe
    participant Y as YPipe
    participant R as reader Pipe
    participant RS as reader's SocketBase

    W->>W: checkWrite: msgs_written - peers_msgs_read < hwm?
    alt window full
        W->>W: out_active = false (socket sees Again / blocks)
    else room
        W->>Y: write(msg, more)
        W->>Y: flush()
        alt reader was asleep
            W->>R: activate_read
            R->>RS: readActivated → variant re-adds the pipe to its FairQueue
        end
    end
    RS->>R: read(msg)
    R->>Y: read
    alt Y empty
        R->>R: in_active = false (reader asleep, next flush will wake it)
    end
    Note over R: every lwm complete messages
    R->>W: activate_write(msgs_read)
    W->>W: peers_msgs_read = msgs_read, out_active = true
    W->>W: sink.writeActivated → variant re-adds the pipe to its LoadBalancer
```

For inproc, the effective HWM is the sum of both sides' send and receive
HWMs (the "boost"). `lwm` is derived from `hwm`, see `computeLwm`.

## Termination handshake

Either side may start it, by calling `terminate(delay)`. That side writes a
**delimiter** message after any pending data, so the peer can drain its
inbound messages first (`delay = true`). A pipe frees itself after it has
received `pipe_term_ack` and called `sink.pipeTerminated`.

```mermaid
stateDiagram-v2
    [*] --> active
    active --> term_req_sent1 : terminate() → send pipe_term + delimiter
    active --> waiting_for_delimiter : pipe_term received, delay
    active --> term_ack_sent : pipe_term received, no delay → send pipe_term_ack
    active --> delimiter_received : delimiter read

    delimiter_received --> term_ack_sent : pipe_term received → send pipe_term_ack
    delimiter_received --> term_req_sent1 : terminate() → send pipe_term

    waiting_for_delimiter --> term_ack_sent : delimiter read → send pipe_term_ack
    waiting_for_delimiter --> term_ack_sent : terminate(no delay) → drop, send pipe_term_ack

    term_req_sent1 --> term_req_sent2 : pipe_term received (both sides started) → send pipe_term_ack
    term_req_sent1 --> freed : pipe_term_ack received → send pipe_term_ack
    term_req_sent2 --> freed : pipe_term_ack received
    term_ack_sent --> freed : pipe_term_ack received

    freed --> [*]
    note right of freed
        sink.pipeTerminated(pipe),
        drain + free in_pipe and routing_id,
        destroy self
    end note
```

## LoadBalancer and FairQueue

`lb_fq.zig` keeps a pipe list whose prefix `[0, active)` holds the usable
pipes. When a pipe fills up (LB) or runs dry (FQ) it is swapped behind the
boundary. `activated(pipe)` swaps it back when the peer's
`activate_write`/`activate_read` arrives.

```mermaid
flowchart LR
    subgraph list["PipeList"]
        direction LR
        a0["p0"] --- a1["p1"] --- a2["p2"] --- b0["p3 (inactive)"] --- b1["p4 (inactive)"]
    end
    cur["current"] -.-> a1
    act["active = 3"] -.-> a2
```

- `LoadBalancer.sendPipe(msg)` writes to `current` and returns the pipe that
  was used, which REQ needs in order to match the reply. All frames of a
  multipart message go to the same pipe; `current` advances only after the
  last frame. If the pipe is full it is deactivated and the next one is
  tried. If a write fails part-way through a multipart message, the frames
  already written are rolled back and the call returns `Dropped`. The
  remaining frames are then discarded, and so is the rest of a message whose
  pipe terminated mid-way.
- `FairQueue.recvPipe(msg)` round-robins across active pipes. It returns the
  pipe a message came from (REQ and ROUTER use it) and stays on one pipe
  until a multipart message is complete.

## Dist (PUB/XPUB, XSUB)

`dist.zig` sends one message to many pipes. Its `PipeList` is split into
nested prefixes:

```mermaid
flowchart LR
    subgraph list["PipeList"]
        direction LR
        m0["p0"] --- m1["p1"] --- a0["p2"] --- e0["p3"] --- x0["p4"]
    end
    match["matching = 2:<br/>current message goes here"] -.-> m1
    act["active = 3:<br/>can take messages"] -.-> a0
    elig["eligible = 4:<br/>joins at the next message"] -.-> e0
    pas["p4: at HWM until activate_write"] -.-> x0
```

- XPUB calls `match(pipe)` for each pipe whose subscription matches the first
  frame, then `sendToMatching`. XSUB uses `sendToAll` for subscriptions.
- A pipe attached, or reactivated, in the middle of a multipart message only
  becomes eligible: it starts with the next message, so it never receives a
  message's tail without its head.
- A full pipe drops the message and leaves all three prefixes. It returns
  with `activated` once the peer has read enough messages.
- Large messages are not copied: the payload gets one reference per
  receiving pipe (`addRefs`), minus the writes that failed.

## Inproc connect before bind

When a socket connects to an inproc address nobody has bound yet, both pipe
ends are created by the connecting thread, and the bind-side end can't have
its real thread id until the bind happens. libzmq lets the two threads touch
both ends during that window; ThreadSanitizer finds data races there
(`test_hwm`). This port keeps each end on its owning thread:

- The connecting end is marked `peer_pending`. Until the bind completes it
  sends no commands to its peer: `terminate` only stops writes and is
  replayed later (`deferred_term`), and HWM changes aren't propagated.
- The binding thread sets up its own end and sends the connecting socket an
  `inproc_connected` command carrying that end's HWMs. The connecting thread
  applies them in `Pipe.peerConnected` and replays a deferred termination.

```mermaid
sequenceDiagram
    participant C as connecting socket
    participant Ctx as ctx (pending list)
    participant B as binding socket

    C->>Ctx: connect: pipes created, pending entry, peer_pending = true
    C->>C: close / disconnect: terminate() deferred
    B->>Ctx: bind: connectPending
    Ctx->>B: attach bind-side pipe (own thread)
    B->>C: inproc_connected{pipe, hwms}
    C->>C: peerConnected: apply HWMs, replay terminate
    C->>B: pipe_term (now routed to the binding thread)
```
