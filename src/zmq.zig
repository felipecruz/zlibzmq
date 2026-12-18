// SPDX-License-Identifier: MPL-2.0
//! ZeroMQ for Zig: the native API of zlibzmq.
//!
//! The same engine as zlibzmq's C library (`libzmq.{a,so,dylib}`), without
//! going through the C ABI: handles instead of `void *`, error unions
//! instead of errno, slices instead of pointer and length, enums and
//! packed structs instead of `int` constants, and an explicit allocator for
//! each context.
//!
//! ```zig
//! const zmq = @import("zmq");
//!
//! const ctx = try zmq.Context.init(std.heap.smp_allocator);
//! defer ctx.deinit();
//!
//! const rep = try ctx.socket(.rep);
//! defer rep.close();
//! try rep.bind("tcp://127.0.0.1:5555");
//!
//! var buf: [256]u8 = undefined;
//! const n = try rep.recv(&buf, .{});
//! try rep.send(buf[0..@min(n, buf.len)], .{});
//! ```
//!
//! Threading follows libzmq: a `Context` may be shared by any number of
//! threads, a `Socket` is used by one thread at a time (the draft types
//! CLIENT, SERVER, RADIO, DISH, SCATTER, GATHER, PEER and CHANNEL may be
//! shared). Everything speaks the ZMTP wire protocol and interoperates with
//! libzmq and any other ZeroMQ implementation.
//!
//! A guide with examples: docs/zig-api.md.

const std = @import("std");
const core = @import("core");
const c = core.c;

/// Everything zlibzmq can fail with, named after the errno values libzmq
/// reports: `error.Again` for EAGAIN (a non-blocking call that would block,
/// or a timeout), `error.Term` for ETERM (the context is shutting down),
/// `error.Fsm` for EFSM (wrong state, such as two sends in a row on REQ),
/// `error.Inval` for EINVAL, and so on.
///
/// ```zig
/// socket.send(data, .{ .dontwait = true }) catch |e| switch (e) {
///     error.Again => {}, // queue full: drop it, or retry later
///     error.Term => return, // shutting down
///     else => return e,
/// };
/// ```
pub const Error = core.err.Error;

/// The libzmq version whose API and behaviour zlibzmq follows.
pub const version: std.SemanticVersion = .{
    .major = c.ZMQ_VERSION_MAJOR,
    .minor = c.ZMQ_VERSION_MINOR,
    .patch = c.ZMQ_VERSION_PATCH,
};

/// Whether this build has a capability, as `zmq_has`: "ipc", "curve",
/// "WS", "WSS" (with -Dwss=true), "vsock" (Linux) and "draft" (-Ddraft=true).
/// The Zig API always has the draft socket types and functions; "draft"
/// only describes the C library.
pub fn has(capability: []const u8) bool {
    return core.capabilities.has(capability);
}

// ---------------------------------------------------------------------------
// Context

/// The context: the I/O threads that move messages in the background, and
/// every socket made from it. Create one per process (or per independent
/// component), share it between threads, and `deinit` it last.
///
/// The allocator serves the context, its sockets and their connections,
/// from the I/O threads too, so it must be thread-safe.
///
/// ```zig
/// const ctx = try zmq.Context.init(std.heap.smp_allocator);
/// defer ctx.deinit(); // runs last: waits until every socket is closed
///
/// try ctx.set(.io_threads, 2); // before the first socket
/// const push = try ctx.socket(.push);
/// defer push.close();
/// try push.bind("inproc://jobs");
/// ```
///
/// Once `deinit` (or `shutdown`) starts, blocking calls on the context's
/// sockets fail with `error.Term`; a thread that owns a socket should then
/// close it and return:
///
/// ```zig
/// fn worker(ctx: zmq.Context) !void {
///     const pull = try ctx.socket(.pull);
///     defer pull.close();
///     try pull.connect("inproc://jobs");
///     var buf: [64]u8 = undefined;
///     while (true) {
///         const n = pull.recv(&buf, .{}) catch |e| switch (e) {
///             error.Term => return, // the context is going away
///             else => return e,
///         };
///         handle(buf[0..@min(n, buf.len)]);
///     }
/// }
/// ```
pub const Context = struct {
    /// The engine's object; not part of the API.
    impl: *core.Ctx,

    /// Creates a context. `allocator` is used for the context, its sockets
    /// and their connections, from several threads at once: it must be
    /// thread-safe (`std.heap.smp_allocator`, `std.heap.c_allocator`, a
    /// `std.heap.DebugAllocator` or `std.testing.allocator`). Message
    /// payloads are allocated separately, with the C allocator, so that
    /// messages can travel between contexts.
    pub fn init(allocator: std.mem.Allocator) Error!Context {
        return .{ .impl = try core.Ctx.create(allocator) };
    }

    /// Shuts the context down and frees it, as `zmq_ctx_term`: blocking calls
    /// on its sockets return `error.Term`, then this waits until every socket
    /// is closed and, by their linger period, has sent what it still holds.
    pub fn deinit(self: Context) void {
        // Interrupted by a signal: wait again.
        while (true) {
            self.impl.terminate() catch |e| switch (e) {
                error.Intr => continue,
                else => unreachable,
            };
            return;
        }
    }

    /// Makes blocking calls on the context's sockets return `error.Term`,
    /// without waiting, as `zmq_ctx_shutdown`. `deinit` still has to follow.
    pub fn shutdown(self: Context) void {
        self.impl.shutdown();
    }

    /// Creates a socket of the given type.
    pub fn socket(self: Context, socket_type: SocketType) Error!Socket {
        const base = try self.impl.createSocket(@backingInt(socket_type));
        return .{ .impl = base };
    }

    /// Sets a context option (`zmq_ctx_set`). Thread options apply to
    /// threads started afterwards, which are started with the first socket.
    pub fn set(self: Context, option: ContextOption, value: c_int) Error!void {
        try self.impl.set(@backingInt(option), std.mem.asBytes(&value));
    }

    /// Reads a context option (`zmq_ctx_get`).
    pub fn get(self: Context, option: ContextOption) Error!c_int {
        var value: c_int = undefined;
        try self.impl.get(@backingInt(option), std.mem.asBytes(&value));
        return value;
    }

    /// Names the context's threads "<prefix>/ZMQbg/..." (1 to 16 bytes).
    pub fn setThreadNamePrefix(self: Context, prefix: []const u8) Error!void {
        try self.impl.set(c.ZMQ_THREAD_NAME_PREFIX, prefix);
    }
};

/// Context options, as `ZMQ_*` for `zmq_ctx_set`/`zmq_ctx_get`. Values are
/// ints; thread options apply to the threads the first socket starts.
///
/// ```zig
/// try ctx.set(.io_threads, 4);    // for high throughput over TCP
/// try ctx.set(.max_sockets, 4096);
/// try ctx.setThreadNamePrefix("myapp");
/// const sockets = try ctx.get(.max_sockets);
/// ```
pub const ContextOption = enum(c_int) {
    /// Number of I/O threads (default 1). Set before the first socket.
    io_threads = c.ZMQ_IO_THREADS,
    /// Maximum number of sockets (default 1023).
    max_sockets = c.ZMQ_MAX_SOCKETS,
    /// Scheduling priority of the context's threads.
    thread_priority = c.ZMQ_THREAD_PRIORITY,
    /// Scheduling policy of the context's threads.
    thread_sched_policy = c.ZMQ_THREAD_SCHED_POLICY,
    /// Largest message size, in bytes.
    max_msgsz = c.ZMQ_MAX_MSGSZ,
    /// Size of the C `zmq_msg_t` (read only).
    msg_t_size = c.ZMQ_MSG_T_SIZE,
    /// Pins the context's threads to one more CPU (write only).
    thread_affinity_cpu_add = c.ZMQ_THREAD_AFFINITY_CPU_ADD,
    /// Removes a CPU from the context's threads' affinity (write only).
    thread_affinity_cpu_remove = c.ZMQ_THREAD_AFFINITY_CPU_REMOVE,
    /// Whether new sockets use IPv6 (0 or 1).
    ipv6 = c.ZMQ_IPV6,
    /// Whether `deinit` waits forever for unsent messages on sockets left
    /// with the default linger (1, the default) or drops them (0).
    blocky = c.ZMQ_BLOCKY,
    /// Whether large incoming messages may point into the receive buffer
    /// instead of being copied (default 1).
    zero_copy_recv = c.ZMQ_ZERO_COPY_RECV,
};

// ---------------------------------------------------------------------------
// Sockets

/// The socket types. A type decides the messaging pattern: which peer each
/// message goes to, and what may be sent when. Each one talks to the types
/// it pairs with:
///
/// | Pattern | Types | What it does |
/// |---|---|---|
/// | Request/reply | `.req` with `.rep`, `.router`; `.dealer` with `.rep`, `.router` | REQ and REP alternate one request and one reply; DEALER and ROUTER do the same without the lockstep, ROUTER addressing peers by routing id |
/// | Publish/subscribe | `.@"pub"`, `.xpub` with `.sub`, `.xsub` | Every subscriber gets the messages whose first part starts with one of its subscriptions; XPUB also receives the subscriptions |
/// | Pipeline | `.push` with `.pull` | Messages are spread over the connected workers, round robin |
/// | Exclusive pair | `.pair` with `.pair` | One connection, both directions (mostly between threads) |
/// | Raw TCP | `.stream` | Talks to non-ZeroMQ peers over TCP |
/// | Client/server | `.client` with `.server` | REQ/REP without the lockstep; the server replies by routing id |
/// | Groups | `.radio` with `.dish` | Publish/subscribe by group name, also over UDP |
/// | Others | `.scatter` with `.gather`, `.peer` with `.peer`, `.channel` with `.channel`, `.dgram` | Single-part versions of pipeline, peer to peer and pair; raw UDP datagrams |
///
/// `pub` is a Zig keyword, so the publisher is `.@"pub"`. The types from
/// `.server` on are libzmq's "draft" types. They are always available
/// here, whether or not the C library is built with -Ddraft=true. All but
/// `.dgram` are thread-safe and send single-part messages only.
///
/// ```zig
/// const publisher = try ctx.socket(.@"pub");
/// const subscriber = try ctx.socket(.sub);
/// const server = try ctx.socket(.server);
/// ```
pub const SocketType = enum(c_int) {
    pair = c.ZMQ_PAIR,
    @"pub" = c.ZMQ_PUB,
    sub = c.ZMQ_SUB,
    req = c.ZMQ_REQ,
    rep = c.ZMQ_REP,
    dealer = c.ZMQ_DEALER,
    router = c.ZMQ_ROUTER,
    pull = c.ZMQ_PULL,
    push = c.ZMQ_PUSH,
    xpub = c.ZMQ_XPUB,
    xsub = c.ZMQ_XSUB,
    stream = c.ZMQ_STREAM,
    server = c.ZMQ_SERVER,
    client = c.ZMQ_CLIENT,
    radio = c.ZMQ_RADIO,
    dish = c.ZMQ_DISH,
    gather = c.ZMQ_GATHER,
    scatter = c.ZMQ_SCATTER,
    dgram = c.ZMQ_DGRAM,
    peer = c.ZMQ_PEER,
    channel = c.ZMQ_CHANNEL,
};

/// Flags for sending.
pub const SendFlags = struct {
    /// More parts of the same message follow (ZMQ_SNDMORE).
    more: bool = false,
    /// Fail with `error.Again` instead of blocking (ZMQ_DONTWAIT).
    dontwait: bool = false,

    fn toInt(self: SendFlags) c_int {
        var flags: c_int = 0;
        if (self.more) flags |= c.ZMQ_SNDMORE;
        if (self.dontwait) flags |= c.ZMQ_DONTWAIT;
        return flags;
    }
};

/// Flags for receiving.
pub const RecvFlags = struct {
    /// Fail with `error.Again` instead of blocking (ZMQ_DONTWAIT).
    dontwait: bool = false,

    fn toInt(self: RecvFlags) c_int {
        return if (self.dontwait) c.ZMQ_DONTWAIT else 0;
    }
};

/// A ZeroMQ socket, made by `Context.socket`: one end of a messaging
/// pattern (see `SocketType`). It is a small handle: pass it by value, and
/// `close` it exactly once.
///
/// A socket can bind and connect to any number of endpoints at once. It
/// sends and receives whole messages of one or more parts, never a byte
/// stream. Connections are made, and remade after failures, in the
/// background, so `connect` succeeds before the peer is there. A socket is
/// used by one thread at a time, except the thread-safe draft types.
///
/// ```zig
/// const sub = try ctx.socket(.sub);
/// defer sub.close();
/// try sub.set(.subscribe, "weather."); // options are typed
/// try sub.set(.rcvtimeo, 1000);        // recv gives up after 1 s
/// try sub.connect("tcp://127.0.0.1:5556");
///
/// var buf: [256]u8 = undefined;
/// const n = sub.recv(&buf, .{}) catch |e| switch (e) {
///     error.Again => return, // nothing within a second
///     else => return e,
/// };
/// std.debug.print("{s}\n", .{buf[0..@min(n, buf.len)]}); // n > buf.len: truncated
/// ```
///
/// Messages with several parts carry envelopes and topics:
///
/// ```zig
/// try publisher.sendMultipart(&.{ "weather.lisbon", "18C" }, .{});
///
/// const parts = try sub.recvMultipart(allocator, .{});
/// defer zmq.freeMultipart(allocator, parts);
/// // parts[0].data() is the topic, parts[1].data() the payload
/// ```
pub const Socket = struct {
    /// The engine's object; not part of the API.
    impl: *core.SocketBase,

    /// Whether two handles are the same socket.
    pub fn eql(self: Socket, other: Socket) bool {
        return self.impl == other.impl;
    }

    /// Closes the socket. Messages it still has to send are sent in the
    /// background, for up to its linger period (`.linger`, default forever),
    /// before the context's `deinit` returns.
    pub fn close(self: Socket) void {
        self.impl.close();
    }

    /// Accepts connections on an endpoint: "tcp://127.0.0.1:5555",
    /// "tcp://*:*" (any interface, a free port; read it back with
    /// `lastEndpoint`), "ipc:///tmp/name", "inproc://name", "ws://...",
    /// "udp://..." (RADIO, DISH, DGRAM) and "vsock://..." (Linux).
    pub fn bind(self: Socket, endpoint: []const u8) Error!void {
        try self.impl.bind(endpoint);
    }

    /// Connects to an endpoint. Connecting doesn't wait for the peer: the
    /// connection is made, and remade, in the background.
    pub fn connect(self: Socket, endpoint: []const u8) Error!void {
        try self.impl.connect(endpoint);
    }

    /// Stops accepting connections on an endpoint passed to `bind` (or the
    /// one `lastEndpoint` returned for a wildcard).
    pub fn unbind(self: Socket, endpoint: []const u8) Error!void {
        try self.impl.termEndpoint(endpoint);
    }

    /// Disconnects from an endpoint passed to `connect`.
    pub fn disconnect(self: Socket, endpoint: []const u8) Error!void {
        try self.impl.termEndpoint(endpoint);
    }

    /// Sends a copy of `data` as one message part.
    pub fn send(self: Socket, data: []const u8, flags: SendFlags) Error!void {
        var msg: core.Msg = undefined;
        try msg.initBuffer(data);
        self.impl.send(&msg, flags.toInt()) catch |e| {
            msg.close() catch {};
            return e;
        };
    }

    /// Sends `data` without copying it: it must stay valid and unchanged
    /// until every peer has it, which in practice means for good (string
    /// literals and other constants).
    pub fn sendConst(self: Socket, comptime data: []const u8, flags: SendFlags) Error!void {
        var msg: core.Msg = undefined;
        try msg.initData(@constCast(data.ptr), data.len, null, null);
        self.impl.send(&msg, flags.toInt()) catch |e| {
            msg.close() catch {};
            return e;
        };
    }

    /// Sends a message. On success `msg` is left empty (the socket owns the
    /// payload); on error it is unchanged and still the caller's.
    pub fn sendMsg(self: Socket, msg: *Message, flags: SendFlags) Error!void {
        try self.impl.send(&msg.impl, flags.toInt());
    }

    /// Sends each slice as one part of a multipart message. `flags.more`
    /// applies to the last part.
    pub fn sendMultipart(self: Socket, parts: []const []const u8, flags: SendFlags) Error!void {
        for (parts, 0..) |part, i| {
            var part_flags = flags;
            if (i + 1 < parts.len) part_flags.more = true;
            try self.send(part, part_flags);
        }
    }

    /// Receives one message part into `buf` and returns the part's size,
    /// which is larger than `buf.len` if the part was truncated.
    pub fn recv(self: Socket, buf: []u8, flags: RecvFlags) Error!usize {
        var msg: Message = .init();
        defer msg.deinit();
        try self.recvMsg(&msg, flags);
        const n = @min(msg.size(), buf.len);
        @memcpy(buf[0..n], msg.data()[0..n]);
        return msg.size();
    }

    /// Receives one message part into `msg`, replacing what it held.
    pub fn recvMsg(self: Socket, msg: *Message, flags: RecvFlags) Error!void {
        try self.impl.recv(&msg.impl, flags.toInt());
    }

    /// Receives one message part into memory from `allocator`, which the
    /// caller frees.
    pub fn recvAlloc(self: Socket, allocator: std.mem.Allocator, flags: RecvFlags) (Error || std.mem.Allocator.Error)![]u8 {
        var msg: Message = .init();
        defer msg.deinit();
        try self.recvMsg(&msg, flags);
        return allocator.dupe(u8, msg.data());
    }

    /// Receives every part of the next message; `flags` applies to the
    /// first part. Free the result with `freeMultipart`.
    pub fn recvMultipart(self: Socket, allocator: std.mem.Allocator, flags: RecvFlags) (Error || std.mem.Allocator.Error)![]Message {
        var parts: std.ArrayList(Message) = .empty;
        errdefer {
            for (parts.items) |*p| p.deinit();
            parts.deinit(allocator);
        }
        var part_flags = flags;
        while (true) {
            try parts.ensureUnusedCapacity(allocator, 1);
            var msg: Message = .init();
            self.recvMsg(&msg, part_flags) catch |e| {
                msg.deinit();
                return e;
            };
            parts.appendAssumeCapacity(msg);
            if (!msg.more()) break;
            // The other parts are already here.
            part_flags = .{};
        }
        return parts.toOwnedSlice(allocator);
    }

    /// Whether the last part received has more parts after it (ZMQ_RCVMORE).
    pub fn more(self: Socket) Error!bool {
        return self.get(.rcvmore);
    }

    /// The endpoint last bound or connected, with wildcards resolved:
    /// "tcp://*:*" comes back as "tcp://0.0.0.0:54321". Copied into `buf`.
    pub fn lastEndpoint(self: Socket, buf: []u8) Error![]const u8 {
        const s = try self.getBytes(.last_endpoint, buf);
        // Without the C string's terminator.
        return if (s.len > 0 and s[s.len - 1] == 0) s[0 .. s.len - 1] else s;
    }

    /// Sets a socket option: `socket.set(.linger, 0)`,
    /// `socket.set(.subscribe, "topic")`, `socket.set(.curve_server, true)`.
    /// The value's type comes from the option (see `SocketOption.Type`).
    pub fn set(self: Socket, comptime option: SocketOption, value: option.Type()) Error!void {
        const id = @backingInt(option);
        switch (option.Type()) {
            []const u8 => try self.impl.setsockopt(id, value),
            bool => {
                const int: c_int = @intFromBool(value);
                try self.impl.setsockopt(id, std.mem.asBytes(&int));
            },
            SocketType, Mechanism => {
                const int: c_int = @backingInt(value);
                try self.impl.setsockopt(id, std.mem.asBytes(&int));
            },
            PollEvents => {
                const int: c_int = @as(c_short, @bitCast(value));
                try self.impl.setsockopt(id, std.mem.asBytes(&int));
            },
            else => try self.impl.setsockopt(id, std.mem.asBytes(&value)),
        }
    }

    /// Reads a socket option whose value is a number, a flag or an enum:
    /// `try socket.get(.rcvhwm)`, `try socket.get(.type)`. Byte-string
    /// options are read with `getBytes`.
    pub fn get(self: Socket, comptime option: SocketOption) Error!option.Type() {
        const T = option.Type();
        if (T == []const u8) @compileError("read ." ++ @tagName(option) ++ " with getBytes");
        const Raw = switch (T) {
            u64, i64 => T,
            else => c_int,
        };
        var raw: Raw = undefined;
        var len: usize = @sizeOf(Raw);
        try self.impl.getsockopt(@backingInt(option), std.mem.asBytes(&raw), &len);
        return switch (T) {
            bool => raw != 0,
            SocketType, Mechanism => @fromBackingInt(@intCast(raw)),
            PollEvents => @bitCast(@as(c_short, @intCast(raw))),
            else => raw,
        };
    }

    /// Reads a byte-string option into `buf` and returns the part used.
    /// CURVE keys come back binary into a 32-byte buffer and as Z85 text
    /// (with a terminating 0) into a 41-byte one.
    pub fn getBytes(self: Socket, option: SocketOption, buf: []u8) Error![]u8 {
        var len = buf.len;
        try self.impl.getsockopt(@backingInt(option), buf, &len);
        return buf[0..len];
    }

    /// Reports the socket's events to a new PAIR socket bound to `endpoint`
    /// (an "inproc://" name), as `zmq_socket_monitor_versioned` with event
    /// version 2. Connect a PAIR socket to it and read with
    /// `MonitorEvent.recv`. `null` stops monitoring.
    pub fn monitor(self: Socket, endpoint: ?[]const u8, events: MonitorEvents) Error!void {
        try self.impl.monitor(endpoint, @bitCast(events), 2, c.ZMQ_PAIR);
    }

    /// Asks every pipe for its queue statistics, which arrive as
    /// `.pipes_stats` monitor events.
    pub fn monitorPipesStats(self: Socket) Error!void {
        try self.impl.queryPipesStats();
    }

    /// Joins a group (DISH). Group names are at most 255 bytes.
    pub fn join(self: Socket, group: []const u8) Error!void {
        try self.impl.join(group);
    }

    /// Leaves a group (DISH).
    pub fn leave(self: Socket, group: []const u8) Error!void {
        try self.impl.leave(group);
    }

    /// Connects a PEER socket and returns the routing id to send to it with.
    pub fn connectPeer(self: Socket, endpoint: []const u8) Error!u32 {
        return self.impl.connectPeer(endpoint);
    }

    /// Drops the connection to a peer by routing id (SERVER, PEER).
    pub fn disconnectPeer(self: Socket, routing_id: u32) Error!void {
        try self.impl.disconnectPeer(routing_id);
    }

    /// Whether a ROUTER could send to a peer right now without blocking.
    /// Fails with `error.HostUnreach` for an unknown routing id.
    pub fn peerState(self: Socket, routing_id: []const u8) Error!PollEvents {
        const events = try self.impl.getPeerState(routing_id);
        return @bitCast(@as(c_short, @intCast(events)));
    }
};

/// Security mechanisms, as read with `socket.get(.mechanism)`. A socket
/// gets one by its options: `.plain_server` or `.plain_username` for PLAIN,
/// `.curve_server` or `.curve_serverkey` for CURVE, NULL otherwise.
pub const Mechanism = enum(c_int) {
    null = c.ZMQ_NULL,
    plain = c.ZMQ_PLAIN,
    curve = c.ZMQ_CURVE,
    gssapi = c.ZMQ_GSSAPI,
};

/// Socket options, as `ZMQ_*` for `zmq_setsockopt`/`zmq_getsockopt`, named
/// in lowercase without the prefix. libzmq's zmq_setsockopt(3) describes
/// each one. `Type` gives the value type that `Socket.set` takes and
/// `Socket.get` returns, so a wrong value is a compile error:
///
/// ```zig
/// try socket.set(.linger, 0);               // c_int: ms, -1 forever
/// try socket.set(.sndhwm, 10_000);          // c_int: messages queued per peer
/// try socket.set(.routing_id, "worker-1");  // []const u8
/// try socket.set(.immediate, true);         // bool
/// try socket.set(.maxmsgsize, 1 << 20);     // i64
///
/// const kind = try socket.get(.type);       // zmq.SocketType
/// const events = try socket.get(.events);   // zmq.PollEvents
/// var buf: [256]u8 = undefined;
/// const id = try socket.getBytes(.routing_id, &buf); // byte strings
/// ```
///
/// Some options only make sense for some types (`.subscribe` for SUB,
/// `.router_mandatory` for ROUTER), and some can only be read (`.type`,
/// `.events`, `.rcvmore`, `.last_endpoint`); the others fail with
/// `error.Inval`.
pub const SocketOption = enum(c_int) {
    affinity = c.ZMQ_AFFINITY,
    routing_id = c.ZMQ_ROUTING_ID,
    subscribe = c.ZMQ_SUBSCRIBE,
    unsubscribe = c.ZMQ_UNSUBSCRIBE,
    rate = c.ZMQ_RATE,
    recovery_ivl = c.ZMQ_RECOVERY_IVL,
    sndbuf = c.ZMQ_SNDBUF,
    rcvbuf = c.ZMQ_RCVBUF,
    rcvmore = c.ZMQ_RCVMORE,
    fd = c.ZMQ_FD,
    events = c.ZMQ_EVENTS,
    type = c.ZMQ_TYPE,
    linger = c.ZMQ_LINGER,
    reconnect_ivl = c.ZMQ_RECONNECT_IVL,
    backlog = c.ZMQ_BACKLOG,
    reconnect_ivl_max = c.ZMQ_RECONNECT_IVL_MAX,
    maxmsgsize = c.ZMQ_MAXMSGSIZE,
    sndhwm = c.ZMQ_SNDHWM,
    rcvhwm = c.ZMQ_RCVHWM,
    multicast_hops = c.ZMQ_MULTICAST_HOPS,
    rcvtimeo = c.ZMQ_RCVTIMEO,
    sndtimeo = c.ZMQ_SNDTIMEO,
    last_endpoint = c.ZMQ_LAST_ENDPOINT,
    router_mandatory = c.ZMQ_ROUTER_MANDATORY,
    tcp_keepalive = c.ZMQ_TCP_KEEPALIVE,
    tcp_keepalive_cnt = c.ZMQ_TCP_KEEPALIVE_CNT,
    tcp_keepalive_idle = c.ZMQ_TCP_KEEPALIVE_IDLE,
    tcp_keepalive_intvl = c.ZMQ_TCP_KEEPALIVE_INTVL,
    immediate = c.ZMQ_IMMEDIATE,
    xpub_verbose = c.ZMQ_XPUB_VERBOSE,
    router_raw = c.ZMQ_ROUTER_RAW,
    ipv6 = c.ZMQ_IPV6,
    mechanism = c.ZMQ_MECHANISM,
    plain_server = c.ZMQ_PLAIN_SERVER,
    plain_username = c.ZMQ_PLAIN_USERNAME,
    plain_password = c.ZMQ_PLAIN_PASSWORD,
    curve_server = c.ZMQ_CURVE_SERVER,
    curve_publickey = c.ZMQ_CURVE_PUBLICKEY,
    curve_secretkey = c.ZMQ_CURVE_SECRETKEY,
    curve_serverkey = c.ZMQ_CURVE_SERVERKEY,
    probe_router = c.ZMQ_PROBE_ROUTER,
    req_correlate = c.ZMQ_REQ_CORRELATE,
    req_relaxed = c.ZMQ_REQ_RELAXED,
    conflate = c.ZMQ_CONFLATE,
    zap_domain = c.ZMQ_ZAP_DOMAIN,
    router_handover = c.ZMQ_ROUTER_HANDOVER,
    tos = c.ZMQ_TOS,
    connect_routing_id = c.ZMQ_CONNECT_ROUTING_ID,
    handshake_ivl = c.ZMQ_HANDSHAKE_IVL,
    socks_proxy = c.ZMQ_SOCKS_PROXY,
    xpub_nodrop = c.ZMQ_XPUB_NODROP,
    xpub_manual = c.ZMQ_XPUB_MANUAL,
    xpub_welcome_msg = c.ZMQ_XPUB_WELCOME_MSG,
    stream_notify = c.ZMQ_STREAM_NOTIFY,
    invert_matching = c.ZMQ_INVERT_MATCHING,
    heartbeat_ivl = c.ZMQ_HEARTBEAT_IVL,
    heartbeat_ttl = c.ZMQ_HEARTBEAT_TTL,
    heartbeat_timeout = c.ZMQ_HEARTBEAT_TIMEOUT,
    xpub_verboser = c.ZMQ_XPUB_VERBOSER,
    connect_timeout = c.ZMQ_CONNECT_TIMEOUT,
    tcp_maxrt = c.ZMQ_TCP_MAXRT,
    thread_safe = c.ZMQ_THREAD_SAFE,
    multicast_maxtpdu = c.ZMQ_MULTICAST_MAXTPDU,
    use_fd = c.ZMQ_USE_FD,
    bindtodevice = c.ZMQ_BINDTODEVICE,
    zap_enforce_domain = c.ZMQ_ZAP_ENFORCE_DOMAIN,
    loopback_fastpath = c.ZMQ_LOOPBACK_FASTPATH,
    metadata = c.ZMQ_METADATA,
    multicast_loop = c.ZMQ_MULTICAST_LOOP,
    router_notify = c.ZMQ_ROUTER_NOTIFY,
    xpub_manual_last_value = c.ZMQ_XPUB_MANUAL_LAST_VALUE,
    socks_username = c.ZMQ_SOCKS_USERNAME,
    socks_password = c.ZMQ_SOCKS_PASSWORD,
    in_batch_size = c.ZMQ_IN_BATCH_SIZE,
    out_batch_size = c.ZMQ_OUT_BATCH_SIZE,
    wss_key_pem = c.ZMQ_WSS_KEY_PEM,
    wss_cert_pem = c.ZMQ_WSS_CERT_PEM,
    wss_trust_pem = c.ZMQ_WSS_TRUST_PEM,
    wss_hostname = c.ZMQ_WSS_HOSTNAME,
    wss_trust_system = c.ZMQ_WSS_TRUST_SYSTEM,
    only_first_subscribe = c.ZMQ_ONLY_FIRST_SUBSCRIBE,
    reconnect_stop = c.ZMQ_RECONNECT_STOP,
    hello_msg = c.ZMQ_HELLO_MSG,
    disconnect_msg = c.ZMQ_DISCONNECT_MSG,
    priority = c.ZMQ_PRIORITY,
    busy_poll = c.ZMQ_BUSY_POLL,
    hiccup_msg = c.ZMQ_HICCUP_MSG,
    xsub_verbose_unsubscribe = c.ZMQ_XSUB_VERBOSE_UNSUBSCRIBE,
    topics_count = c.ZMQ_TOPICS_COUNT,

    /// The value type of an option: `[]const u8` for byte strings
    /// (subscriptions, routing ids, credentials, keys, endpoints), `bool` for
    /// on/off options, `u64` for `.affinity`, `i64` for `.maxmsgsize`,
    /// `PollEvents` for `.events`, `SocketType` for `.type`, `Mechanism` for
    /// `.mechanism`, and `c_int` for the rest (counts, sizes, milliseconds
    /// where -1 means forever, `.fd`).
    pub fn Type(comptime self: SocketOption) type {
        return switch (self) {
            .routing_id,
            .subscribe,
            .unsubscribe,
            .last_endpoint,
            .plain_username,
            .plain_password,
            .curve_publickey,
            .curve_secretkey,
            .curve_serverkey,
            .zap_domain,
            .connect_routing_id,
            .socks_proxy,
            .xpub_welcome_msg,
            .bindtodevice,
            .metadata,
            .socks_username,
            .socks_password,
            .wss_key_pem,
            .wss_cert_pem,
            .wss_trust_pem,
            .wss_hostname,
            .hello_msg,
            .disconnect_msg,
            .hiccup_msg,
            => []const u8,
            .rcvmore,
            .router_mandatory,
            .immediate,
            .xpub_verbose,
            .router_raw,
            .ipv6,
            .plain_server,
            .curve_server,
            .probe_router,
            .req_correlate,
            .req_relaxed,
            .conflate,
            .router_handover,
            .xpub_nodrop,
            .xpub_manual,
            .stream_notify,
            .invert_matching,
            .xpub_verboser,
            .thread_safe,
            .zap_enforce_domain,
            .loopback_fastpath,
            .multicast_loop,
            .xpub_manual_last_value,
            .wss_trust_system,
            .only_first_subscribe,
            .xsub_verbose_unsubscribe,
            => bool,
            .affinity => u64,
            .maxmsgsize => i64,
            .events => PollEvents,
            .type => SocketType,
            .mechanism => Mechanism,
            else => c_int,
        };
    }
};

// ---------------------------------------------------------------------------
// Messages

/// One message part: a payload, the `more` flag that ties it to the next
/// part and, once received over the network (not `inproc://`), the
/// connection's metadata. Use it rather than
/// slices to avoid copies, to read metadata, or to address SERVER, PEER
/// and RADIO messages.
///
/// Payloads up to 33 bytes live in the struct itself. Larger ones are
/// reference counted, so `clone` shares them. A `Message` is moved, never
/// copied by assignment, which would make a second owner of the payload.
///
/// ```zig
/// var msg = zmq.Message.init();
/// defer msg.deinit();
/// try socket.recvMsg(&msg, .{});
/// std.debug.print("{d} bytes from a {s}\n", .{
///     msg.size(),
///     msg.property("Socket-Type") orelse "?",
/// });
/// ```
///
/// Building one to send, filled in place:
///
/// ```zig
/// var out = try zmq.Message.initSize(1024);
/// defer out.deinit();          // harmless once sent
/// @memset(out.data(), 0);
/// try socket.sendMsg(&out, .{}); // out is empty from here on
/// ```
pub const Message = struct {
    /// The engine's message; not part of the API.
    impl: core.Msg,

    /// An empty message, to receive into.
    pub fn init() Message {
        return .{ .impl = .empty() };
    }

    /// A message with an uninitialised payload of `len` bytes, to fill
    /// through `data()` before sending.
    pub fn initSize(len: usize) Error!Message {
        var m: Message = undefined;
        try m.impl.initSize(len);
        return m;
    }

    /// A message holding a copy of `bytes`.
    pub fn initCopy(bytes: []const u8) Error!Message {
        var m: Message = undefined;
        try m.impl.initBuffer(bytes);
        return m;
    }

    /// Releases the message's payload.
    pub fn deinit(self: *Message) void {
        self.impl.close() catch unreachable;
    }

    /// Another message sharing this one's payload, metadata and group.
    pub fn clone(self: *Message) Error!Message {
        var m: Message = .init();
        try m.impl.copy(&self.impl);
        return m;
    }

    /// The payload. Don't change a payload that `clone` shares.
    pub fn data(self: *Message) []u8 {
        return self.impl.slice();
    }

    /// The payload's size in bytes.
    pub fn size(self: *const Message) usize {
        return self.impl.size();
    }

    /// Whether more parts of the same message follow this one.
    pub fn more(self: *const Message) bool {
        return self.impl.hasMore();
    }

    /// A metadata property of a message received over a network transport
    /// (`inproc://` has none): "Socket-Type",
    /// "Routing-Id", "User-Id" (from ZAP), "Peer-Address", or one a peer set
    /// with `.metadata`. Valid while the message is.
    pub fn property(self: *const Message, name: []const u8) ?[:0]const u8 {
        const md = self.impl.metadata orelse return null;
        return md.get(name);
    }

    /// The routing id of a message received on a SERVER or PEER socket,
    /// which a reply must carry; 0 if none.
    pub fn routingId(self: *const Message) u32 {
        return self.impl.routingId();
    }

    /// Addresses a message sent on a SERVER or PEER socket (non-zero).
    pub fn setRoutingId(self: *Message, routing_id: u32) Error!void {
        try self.impl.setRoutingId(routing_id);
    }

    /// The group of a message received on a DISH socket.
    pub fn group(self: *const Message) []const u8 {
        return std.mem.span(self.impl.groupName());
    }

    /// Sets the group a RADIO socket sends the message to (at most 255 bytes).
    pub fn setGroup(self: *Message, name: []const u8) Error!void {
        try self.impl.setGroup(name);
    }
};

/// Releases the parts from `Socket.recvMultipart` and the slice holding them.
pub fn freeMultipart(allocator: std.mem.Allocator, parts: []Message) void {
    for (parts) |*p| p.deinit();
    allocator.free(parts);
}

// ---------------------------------------------------------------------------
// Polling

/// Events to wait for and events that happened, as ZMQ_POLLIN, ZMQ_POLLOUT,
/// ZMQ_POLLERR and ZMQ_POLLPRI.
///
/// ```zig
/// try poller.add(socket, .{ .in = true, .out = true }, null);
/// const now = try socket.get(.events);
/// if (now.in) {} // a message is waiting
/// ```
pub const PollEvents = packed struct(c_short) {
    /// A message can be received without blocking.
    in: bool = false,
    /// A message can be sent without blocking.
    out: bool = false,
    /// An error condition (file descriptors only).
    err: bool = false,
    /// Urgent data (file descriptors only).
    pri: bool = false,
    _padding: u12 = 0,

    pub const none: PollEvents = .{};

    pub fn any(self: PollEvents) bool {
        return @as(c_short, @bitCast(self)) != 0;
    }

    comptime {
        std.debug.assert(@as(c_short, @bitCast(PollEvents{ .in = true })) == c.ZMQ_POLLIN);
        std.debug.assert(@as(c_short, @bitCast(PollEvents{ .out = true })) == c.ZMQ_POLLOUT);
        std.debug.assert(@as(c_short, @bitCast(PollEvents{ .err = true })) == c.ZMQ_POLLERR);
        std.debug.assert(@as(c_short, @bitCast(PollEvents{ .pri = true })) == c.ZMQ_POLLPRI);
    }
};

/// A file descriptor, for polling sockets of other libraries.
pub const Fd = c.zmq_fd_t;

/// Waits on several sockets at once, and on file descriptors of other
/// libraries: the event loop of a ZeroMQ program, as `zmq_poller_*`.
/// Register what to watch once, then `wait` again and again. A poller is
/// used by one thread at a time.
///
/// ```zig
/// const poller = try zmq.Poller.init(allocator);
/// defer poller.deinit();
/// try poller.add(jobs, .{ .in = true }, null);
/// try poller.add(control, .{ .in = true }, null);
///
/// var events: [2]zmq.PollEvent = undefined;
/// while (true) {
///     const ready = try poller.wait(&events, 1000); // ms; null waits forever
///     if (ready.len == 0) continue; // timed out
///     for (ready) |ev| {
///         const s = ev.socket().?;
///         if (s.eql(control)) return;
///         var buf: [256]u8 = undefined;
///         const n = try s.recv(&buf, .{});
///         handle(buf[0..@min(n, buf.len)]);
///     }
/// }
/// ```
///
/// `user_data` (the last argument of `add`) comes back in each event,
/// pointing at whatever the caller wants, such as a handler.
pub const Poller = struct {
    /// The engine's object; not part of the API.
    impl: *core.SocketPoller,

    pub fn init(allocator: std.mem.Allocator) Error!Poller {
        return .{ .impl = try core.SocketPoller.create(allocator) };
    }

    pub fn deinit(self: Poller) void {
        self.impl.destroy();
    }

    /// Watches a socket for `events`; `user_data` comes back with its events.
    pub fn add(self: Poller, socket: Socket, events: PollEvents, user_data: ?*anyopaque) Error!void {
        try self.impl.add(socket.impl, user_data, @bitCast(events));
    }

    pub fn modify(self: Poller, socket: Socket, events: PollEvents) Error!void {
        try self.impl.modify(socket.impl, @bitCast(events));
    }

    pub fn remove(self: Poller, socket: Socket) Error!void {
        try self.impl.remove(socket.impl);
    }

    /// Watches a file descriptor for `events`.
    pub fn addFd(self: Poller, fd: Fd, events: PollEvents, user_data: ?*anyopaque) Error!void {
        try self.impl.addFd(fd, user_data, @bitCast(events));
    }

    pub fn modifyFd(self: Poller, fd: Fd, events: PollEvents) Error!void {
        try self.impl.modifyFd(fd, @bitCast(events));
    }

    pub fn removeFd(self: Poller, fd: Fd) Error!void {
        try self.impl.removeFd(fd);
    }

    /// How many sockets and file descriptors are watched.
    pub fn size(self: Poller) usize {
        return self.impl.size();
    }

    /// Waits up to `timeout_ms` (`null`: forever) until a watched item has
    /// events, and returns the part of `events` filled in, which is empty
    /// on timeout.
    pub fn wait(self: Poller, events: []PollEvent, timeout_ms: ?u31) Error![]PollEvent {
        const raw: []core.SocketPoller.Event = @ptrCast(events);
        const timeout: c_long = if (timeout_ms) |t| t else -1;
        const n = self.impl.wait(raw, timeout) catch |e| switch (e) {
            error.Again => return events[0..0],
            else => return e,
        };
        return events[0..n];
    }
};

/// An item with events, from `Poller.wait`: its socket (`socket()`) or file
/// descriptor, the `user_data` given to `add`, and the `events` that
/// happened.
pub const PollEvent = extern struct {
    handle: ?*anyopaque,
    /// The file descriptor, for items added with `addFd`.
    fd: Fd,
    /// What was passed to `add` or `addFd`.
    user_data: ?*anyopaque,
    events: PollEvents,

    /// The socket, for items added with `add`.
    pub fn socket(self: PollEvent) ?Socket {
        return .{ .impl = core.SocketBase.fromCHandle(self.handle orelse return null) };
    }

    comptime {
        assertSameLayout(PollEvent, c.zmq_poller_event_t);
    }
};

/// An entry for `poll`: a socket or a file descriptor, the events to wait
/// for, and, afterwards, the events that happened (`revents`). For a set
/// polled once, or rebuilt each time; a `Poller` is cheaper otherwise.
///
/// ```zig
/// var items = [_]zmq.PollItem{
///     .initSocket(frontend, .{ .in = true }),
///     .initSocket(backend, .{ .in = true }),
/// };
/// if (try zmq.poll(&items, 100) > 0) {
///     if (items[0].revents.in) {} // frontend has a message
///     if (items[1].revents.in) {} // backend has a message
/// }
/// ```
pub const PollItem = extern struct {
    handle: ?*anyopaque,
    fd: Fd,
    events: PollEvents,
    revents: PollEvents = .{},

    pub fn initSocket(s: Socket, events: PollEvents) PollItem {
        return .{ .handle = s.impl.cHandle(), .fd = 0, .events = events };
    }

    pub fn initFd(fd: Fd, events: PollEvents) PollItem {
        return .{ .handle = null, .fd = fd, .events = events };
    }

    comptime {
        assertSameLayout(PollItem, c.zmq_pollitem_t);
    }
};

/// Waits up to `timeout_ms` (`null`: forever) for events on any of `items`,
/// as `zmq_poll`, sets their `revents`, and returns how many have some.
/// `Poller` is cheaper for a set polled repeatedly.
pub fn poll(items: []PollItem, timeout_ms: ?u31) Error!usize {
    const timeout: c_long = if (timeout_ms) |t| t else -1;
    return core.zmq_poll.poll(@ptrCast(items.ptr), @intCast(items.len), timeout);
}

fn assertSameLayout(comptime A: type, comptime B: type) void {
    std.debug.assert(@sizeOf(A) == @sizeOf(B));
    const a = @typeInfo(A).@"struct";
    const b = @typeInfo(B).@"struct";
    std.debug.assert(a.field_names.len == b.field_names.len);
    for (a.field_names, b.field_names, a.field_types, b.field_types) |na, nb, ta, tb| {
        std.debug.assert(@offsetOf(A, na) == @offsetOf(B, nb));
        std.debug.assert(@sizeOf(ta) == @sizeOf(tb));
    }
}

// ---------------------------------------------------------------------------
// Proxy

/// Forwards messages between `frontend` and `backend` in both directions,
/// copying each to `capture` if given, until the context shuts down
/// (`error.Term`), as `zmq_proxy`.
pub fn proxy(frontend: Socket, backend: Socket, capture: ?Socket) Error!void {
    try core.proxy.run(frontend.impl, backend.impl, if (capture) |s| s.impl else null, null);
}

/// `proxy`, controlled through `control`: "PAUSE", "RESUME", "TERMINATE"
/// (returns), "STATISTICS" (replies with 8 counters), as
/// `zmq_proxy_steerable`.
pub fn proxySteerable(frontend: Socket, backend: Socket, capture: ?Socket, control: Socket) Error!void {
    try core.proxy.run(frontend.impl, backend.impl, if (capture) |s| s.impl else null, control.impl);
}

// ---------------------------------------------------------------------------
// Monitoring

/// Socket events, as `ZMQ_EVENT_*`: which ones a monitor reports
/// (`Socket.monitor`), and which one happened (`MonitorEvent.event`).
///
/// ```zig
/// try socket.monitor("inproc://events", .{ .connected = true, .disconnected = true });
/// try socket.monitor("inproc://everything", .all);
/// ```
pub const MonitorEvents = packed struct(u64) {
    connected: bool = false,
    connect_delayed: bool = false,
    connect_retried: bool = false,
    listening: bool = false,
    bind_failed: bool = false,
    accepted: bool = false,
    accept_failed: bool = false,
    closed: bool = false,
    close_failed: bool = false,
    disconnected: bool = false,
    monitor_stopped: bool = false,
    handshake_failed_no_detail: bool = false,
    handshake_succeeded: bool = false,
    handshake_failed_protocol: bool = false,
    handshake_failed_auth: bool = false,
    _reserved: u1 = 0,
    pipes_stats: bool = false,
    _padding: u47 = 0,

    /// Every event but `.pipes_stats` (ZMQ_EVENT_ALL).
    pub const all: MonitorEvents = @bitCast(@as(u64, c.ZMQ_EVENT_ALL & ~@as(u64, 1 << 15)));

    comptime {
        std.debug.assert(@as(u64, @bitCast(MonitorEvents{ .handshake_failed_auth = true })) == c.ZMQ_EVENT_HANDSHAKE_FAILED_AUTH);
        std.debug.assert(@as(u64, @bitCast(MonitorEvents{ .pipes_stats = true })) == c.ZMQ_EVENT_PIPES_STATS);
    }
};

/// One event from a socket monitor. Monitors report what happens to a
/// socket's connections: listening, connecting, accepting, handshakes
/// (and why they failed), disconnections. `Socket.monitor` sends the events
/// to a PAIR socket, connected to the monitor's endpoint, which `recv` reads:
///
/// ```zig
/// try server.monitor("inproc://server-events", .{
///     .accepted = true,
///     .handshake_succeeded = true,
///     .disconnected = true,
/// });
/// const events = try ctx.socket(.pair);
/// defer events.close();
/// try events.connect("inproc://server-events");
///
/// var buf: [256]u8 = undefined;
/// const ev = try zmq.MonitorEvent.recv(events, &buf, .{});
/// if (ev.event.accepted) std.debug.print("{s} accepted {s}\n", .{ ev.local, ev.remote });
/// ```
///
/// Keep reading the events: a monitor's sends block, as libzmq's do, so the
/// socket waits for a monitor whose events nobody reads.
pub const MonitorEvent = struct {
    /// Which event (exactly one field set).
    event: MonitorEvents,
    /// The event's values: a file descriptor (connected, listening,
    /// accepted, closed, disconnected), an errno (the *_failed events), a
    /// reconnect interval in ms (connect_retried), the ZMTP handshake error
    /// (handshake_failed_protocol), the ZAP status code
    /// (handshake_failed_auth), or the outbound and inbound queue sizes
    /// (pipes_stats).
    values: [2]u64,
    values_len: usize,
    /// The socket's side of the connection or the bound endpoint.
    local: []const u8,
    /// The peer's address, for connection events.
    remote: []const u8,

    /// The first value; most events have exactly one.
    pub fn value(self: *const MonitorEvent) u64 {
        return if (self.values_len > 0) self.values[0] else 0;
    }

    /// Receives the next event from a PAIR socket connected to a monitor
    /// endpoint. `local` and `remote` point into `buf`, which takes both.
    pub fn recv(pair: Socket, buf: []u8, flags: RecvFlags) Error!MonitorEvent {
        var ev: MonitorEvent = .{ .event = .{}, .values = @splat(0), .values_len = 0, .local = &.{}, .remote = &.{} };
        var head: [8]u8 = undefined;
        if (try pair.recv(&head, flags) != 8) return error.Proto;
        ev.event = @bitCast(std.mem.readInt(u64, &head, .native));
        if (try pair.recv(&head, .{}) != 8) return error.Proto;
        const count = std.mem.readInt(u64, &head, .native);
        for (0..count) |i| {
            if (try pair.recv(&head, .{}) != 8) return error.Proto;
            if (i < ev.values.len) ev.values[i] = std.mem.readInt(u64, &head, .native);
        }
        ev.values_len = @min(count, ev.values.len);
        const half = buf.len / 2;
        const local_len = @min(try pair.recv(buf[0..half], .{}), half);
        ev.local = buf[0..local_len];
        const remote_len = @min(try pair.recv(buf[half..], .{}), buf.len - half);
        ev.remote = buf[half..][0..remote_len];
        return ev;
    }
};

// ---------------------------------------------------------------------------
// CURVE keys and Z85

/// CurveZMQ keys. CURVE encrypts every message and authenticates both ends.
/// The server has a key pair; each client knows the server's public key and
/// has a key pair of its own. Keys are 40-character Z85 text, so they can
/// be printed, stored and passed straight to the options.
///
/// ```zig
/// const server_keys = zmq.curve.keyPair();
/// try server.set(.curve_server, true);
/// try server.set(.curve_secretkey, &server_keys.secret);
///
/// const client_keys = zmq.curve.keyPair();
/// try client.set(.curve_serverkey, &server_keys.public);
/// try client.set(.curve_publickey, &client_keys.public);
/// try client.set(.curve_secretkey, &client_keys.secret);
/// ```
///
/// Which clients get in is up to a ZAP handler, as in libzmq. Without one,
/// any client that knows the server's key does.
pub const curve = struct {
    pub const Key = [40]u8;

    pub const KeyPair = struct {
        public: Key,
        secret: Key,
    };

    /// A new random key pair, as `zmq_curve_keypair`.
    pub fn keyPair() KeyPair {
        var kp = core.curve.keypair();
        defer std.crypto.secureZero(u8, &kp.secret);
        return .{ .public = toZ85(&kp.public), .secret = toZ85(&kp.secret) };
    }

    /// The public key of a secret key, as `zmq_curve_public`.
    pub fn publicKey(secret: *const Key) Error!Key {
        var raw: [32]u8 = undefined;
        defer std.crypto.secureZero(u8, &raw);
        _ = try core.z85.decode(&raw, secret);
        return toZ85(&core.curve.publicKey(raw));
    }

    fn toZ85(raw: *const [32]u8) Key {
        var key: Key = undefined;
        _ = core.z85.encode(&key, raw) catch unreachable;
        return key;
    }
};

/// Z85, ZeroMQ's Base85 encoding (RFC 32): 4 bytes become 5 printable
/// characters that are safe in source code, JSON and command lines. CURVE
/// keys are carried this way.
///
/// ```zig
/// var text: [10]u8 = undefined;
/// const encoded = try zmq.z85.encode(&text, &.{ 0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B });
/// // encoded is "HelloWorld"
/// var bytes: [8]u8 = undefined;
/// const decoded = try zmq.z85.decode(&bytes, encoded);
/// ```
pub const z85 = struct {
    /// The encoded length of `len` bytes (a multiple of 4).
    pub fn encodedLen(len: usize) usize {
        return core.z85.encodedLen(len);
    }

    /// The decoded length of `len` characters (a multiple of 5).
    pub fn decodedLen(len: usize) usize {
        return len / 5 * 4;
    }

    /// Encodes `data` (a multiple of 4 bytes) into `dest`, at least
    /// `encodedLen(data.len)` long, and returns the text.
    pub fn encode(dest: []u8, data: []const u8) Error![]u8 {
        return core.z85.encode(dest, data);
    }

    /// Decodes `text` (a multiple of 5 characters) into `dest`, at least
    /// `decodedLen(text.len)` long, and returns the bytes.
    pub fn decode(dest: []u8, text: []const u8) Error![]u8 {
        return core.z85.decode(dest, text);
    }
};

test {
    _ = @import("zmq_test.zig");
}
