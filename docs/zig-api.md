# Using zlibzmq from Zig

zlibzmq has two front doors to the same engine. The C library (`libzmq.{a,so,dylib}`)
is for programs written against libzmq's `zmq.h`. The Zig module `zmq`, described
here, is for Zig programs. It has the same features, but in Zig terms: handles
instead of `void *`, error unions instead of `-1` and errno, slices instead of pointer
and length, and typed options.

The full reference, generated from the source, comes from `zig build docs` (open
`zig-out/docs/index.html` through a local web server, e.g. `python3 -m http.server`
in that directory). Runnable examples are in [`examples/zig`](../examples/zig).

## Adding it to a project

```sh
zig fetch --save git+https://github.com/felipecruz/zlibzmq
```

```zig
// build.zig
const zlibzmq = b.dependency("zlibzmq", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("zmq", zlibzmq.module("zmq"));
```

The engine compiles into your program; nothing links against a shared libzmq.
Options pass through `b.dependency`: `.wss = true` adds the `wss://` transport
(fetching Mbed TLS), `.tsan = true` builds with ThreadSanitizer.

## A first program

```zig
const std = @import("std");
const zmq = @import("zmq");

pub fn main(init: std.process.Init) !void {
    const ctx = try zmq.Context.init(init.gpa);
    defer ctx.deinit();

    const server = try ctx.socket(.rep);
    defer server.close();
    try server.bind("tcp://127.0.0.1:5555");

    var buf: [256]u8 = undefined;
    while (true) {
        const n = try server.recv(&buf, .{});
        try server.send(buf[0..@min(n, buf.len)], .{});
    }
}
```

A client is the same with `.req`, `connect` and `send` before `recv`.
`examples/zig/hello.zig` has both in one program.

## Contexts

`zmq.Context.init(allocator)` starts a context. The context, its sockets and their
connections allocate from `allocator`, often from its I/O threads, so the allocator
must be thread-safe: `init.gpa` (from `std.process.Init`), `std.heap.smp_allocator`,
`std.heap.c_allocator`, a `std.heap.DebugAllocator` or `std.testing.allocator` all
are. Message payloads are allocated separately, with the C allocator, because a
message can outlive its socket and travel between contexts.

`ctx.deinit()` is `zmq_ctx_term`. It first makes blocking calls on the context's
sockets return `error.Term`, then waits until every socket is closed. Close
sockets before it, or from the threads that use them once they see `error.Term`.
`ctx.shutdown()` interrupts the blocking calls without waiting; `deinit` must
still follow.

Context options are set with `ctx.set(.io_threads, 2)` and read with
`ctx.get(.max_sockets)`.

## Sockets

`ctx.socket(.push)` returns a `zmq.Socket`. It is a small handle: pass it by value,
and close it once with `close()`. The socket types are the `zmq.SocketType` enum.
It includes the draft types (`.server`, `.client`, `.radio`, `.dish`, `.scatter`,
`.gather`, `.peer`, `.channel`, `.dgram`), which the Zig API always has. The
publisher is `.@"pub"`, because `pub` is a Zig keyword.

Endpoints are strings, as in libzmq: `"tcp://host:port"`, `"ipc:///path"`,
`"inproc://name"`, `"ws://host:port/path"`, `"udp://..."`, `"vsock://cid:port"`.
Bind to `"tcp://127.0.0.1:*"` for any free port and read the actual endpoint with
`lastEndpoint(&buf)`.

### Sending and receiving

| Call | What it does |
|---|---|
| `send(bytes, .{})` | Sends a copy of `bytes`. |
| `sendConst("literal", .{})` | Sends compile-time data without copying it. |
| `sendMultipart(&.{ "topic", "body" }, .{})` | Sends a multipart message. |
| `sendMsg(&msg, .{})` | Sends a `zmq.Message`, leaving it empty. |
| `recv(&buf, .{})` | Receives into `buf` and returns the part's full size, which is more than `buf.len` if the part was truncated. |
| `recvAlloc(allocator, .{})` | Receives into a fresh allocation. |
| `recvMultipart(allocator, .{})` | Receives every part of the next message; free them with `zmq.freeMultipart`. |
| `recvMsg(&msg, .{})` | Receives into a `zmq.Message`, keeping its metadata. |
| `more()` | Whether more parts of the current message follow. |

Flags are structs: `.{ .more = true }` for ZMQ_SNDMORE, and `.{ .dontwait = true }`
to fail with `error.Again` instead of blocking. Send and receive timeouts
(`.sndtimeo`, `.rcvtimeo`) also end in `error.Again`.

### Options

Options are typed. The value's type follows from the option:

```zig
try socket.set(.linger, 0);                    // c_int
try socket.set(.subscribe, "weather.");        // []const u8
try socket.set(.curve_server, true);           // bool
try socket.set(.maxmsgsize, 1 << 20);          // i64
const hwm = try socket.get(.rcvhwm);           // c_int
const kind = try socket.get(.type);            // zmq.SocketType
const ready = try socket.get(.events);         // zmq.PollEvents

var buf: [256]u8 = undefined;
const id = try socket.getBytes(.routing_id, &buf);  // byte-string options
```

`zmq.SocketOption.Type(option)` gives each option's value type. libzmq's
zmq_setsockopt(3) describes what each option does. The names are the same,
lowercase and without the `ZMQ_` prefix.

## Messages

`zmq.Message` is one message part, for when you want to avoid a copy, need
metadata, or route by routing id or group:

```zig
var msg = zmq.Message.init();
defer msg.deinit();
try socket.recvMsg(&msg, .{});
std.debug.print("{s} from a {s}\n", .{ msg.data(), msg.property("Socket-Type").? });
```

`initCopy(bytes)` and `initSize(n)` (fill `data()` yourself) make messages to send.
`clone()` makes a second message that shares the payload. Don't copy a `Message`
by assignment: both copies would own the same payload. Received messages carry
the properties "Socket-Type", "Routing-Id", "Peer-Address", "User-Id" (from
ZAP), and any a peer set with `.metadata`.

SERVER and PEER sockets address replies by routing id
(`msg.routingId()`, `reply.setRoutingId(id)`). RADIO sends to groups
(`msg.setGroup("name")`), and DISH receives the groups it `join`s.

## Polling

`zmq.Poller` waits on several sockets (and file descriptors) at once:

```zig
const poller = try zmq.Poller.init(allocator);
defer poller.deinit();
try poller.add(frontend, .{ .in = true }, null);
try poller.add(backend, .{ .in = true }, null);

var events: [2]zmq.PollEvent = undefined;
for (try poller.wait(&events, 1000)) |ev| {  // up to 1 s; null waits forever
    const s = ev.socket().?;
    // ev.events.in: s has a message
}
```

`wait` returns the slice of `events` that it filled in, which is empty on timeout.
`zmq.poll(&items, timeout)` is the one-shot form: build the items with
`zmq.PollItem.initSocket(socket, .{ .in = true })`, then read each item's `revents`.

## Security

CURVE encrypts and authenticates. The keys are 40-character Z85 strings:

```zig
const server_keys = zmq.curve.keyPair();
try server.set(.curve_server, true);
try server.set(.curve_secretkey, &server_keys.secret);

const client_keys = zmq.curve.keyPair();
try client.set(.curve_serverkey, &server_keys.public);
try client.set(.curve_publickey, &client_keys.public);
try client.set(.curve_secretkey, &client_keys.secret);
```

A ZAP handler decides who gets in, as in libzmq: a REP socket bound to
`"inproc://zeromq.zap.01"` in the same context. PLAIN uses `.plain_server`,
`.plain_username` and `.plain_password`. `zmq.z85` encodes and decodes Z85.
`examples/zig/curve.zig` shows a client getting through and one being refused.

## Monitoring

`socket.monitor("inproc://events", .{ .connected = true, .disconnected = true })`
reports those events to a PAIR socket that you connect to the given endpoint.
Read them with `zmq.MonitorEvent.recv(pair, &buf, .{})`. Each event says what
happened (`ev.event`, a `zmq.MonitorEvents` with one flag set), its value
(`ev.value()`: a file descriptor, an errno, a protocol or ZAP error), and the local
and remote addresses. `zmq.MonitorEvents.all` selects every event.

## Proxies

`zmq.proxy(frontend, backend, capture)` forwards between two sockets until the
context shuts down. `zmq.proxySteerable` also takes a control socket, which
accepts "PAUSE", "RESUME", "TERMINATE" and "STATISTICS".

## Errors

Every call that can fail returns `zmq.Error!T`. Each error is named after the
errno libzmq would set:

| Error | When |
|---|---|
| `error.Again` | Would block (`dontwait`, a timeout, or nothing to read). |
| `error.Term` | The context is shutting down: close the socket. |
| `error.Fsm` | Wrong state for the socket type, e.g. two sends in a row on REQ. |
| `error.Inval` | An invalid argument, option value or endpoint. |
| `error.AddrInUse` | The endpoint is already bound. |
| `error.ProtoNoSupport` | A transport this build or socket type doesn't have. |
| `error.HostUnreach` | ROUTER with `.router_mandatory` and an unknown peer. |
| `error.MFile` | Too many sockets (`.max_sockets`) or open files. |

## Threads

A `Context` can be used from any thread. A `Socket` is used by one thread at a time,
but it may move between threads. The draft types CLIENT, SERVER, RADIO, DISH,
SCATTER, GATHER, PEER and CHANNEL may be used by several threads at once.
Between threads, `inproc://` endpoints are the fastest way to talk.
`examples/zig/pipeline.zig` runs four worker threads this way.

## Differences from the C API

- Draft socket types and functions are always available.
- `Poller.wait` and `poll` return an empty slice or 0 on timeout. The C API fails
  with EAGAIN instead.
- `ctx.deinit()` retries if a signal interrupts it, where `zmq_ctx_term` returns
  EINTR.
- Monitors always use event format version 2 (64-bit events and values, local and
  remote addresses).
- Timers (`zmq_timers_*`), atomic counters, stopwatches and threads are
  left out, because Zig's standard library has them.
