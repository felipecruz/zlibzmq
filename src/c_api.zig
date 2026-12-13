// SPDX-License-Identifier: MPL-2.0
//! The libzmq C ABI. Every `zmq_*` function declared in include/zmq.h is
//! defined here with exactly the signature translate-c derives from the header
//! (checked at compile time) and exported from libzmq.{a,so,dylib}.
//! Draft functions are exported only with -Ddraft=true.
//! Diagrams: docs/architecture.md.

const std = @import("std");
const zmq = @import("zmq");
const c = zmq.c;
const err = zmq.err;

const Msg = c.zmq_msg_t;

// ---------------------------------------------------------------------------
// Export table

comptime {
    @setEvalBranchQuota(1_000_000);
    for (std.meta.declarations(c)) |name| {
        if (!std.mem.startsWith(u8, name, "zmq_")) continue;
        // Skip draft functions in stable builds *before* touching the header
        // declaration: referencing an extern leaves an undefined symbol in the
        // shared library. Test binaries check (and export) everything.
        if (!@import("builtin").is_test and !zmq.build_options.draft and isDraft(name)) continue;
        const Decl = @TypeOf(@field(c, name));
        if (@typeInfo(Decl) != .@"fn") continue;
        if (!@hasDecl(@This(), name))
            @compileError("missing C API function " ++ name);
        const impl = @field(@This(), name);
        if (@TypeOf(impl) != Decl)
            @compileError("signature mismatch for " ++ name ++ ": header has " ++
                @typeName(Decl) ++ ", implementation has " ++ @typeName(@TypeOf(impl)));
        @export(&impl, .{ .name = name });
    }
}

/// Functions declared only under ZMQ_BUILD_DRAFT_API in zmq.h.
fn isDraft(comptime name: []const u8) bool {
    const drafts = [_][]const u8{
        "zmq_ctx_set_ext",              "zmq_ctx_get_ext",                "zmq_join",
        "zmq_leave",                    "zmq_connect_peer",               "zmq_disconnect_peer",
        "zmq_msg_set_routing_id",       "zmq_msg_routing_id",             "zmq_msg_set_group",
        "zmq_msg_group",                "zmq_msg_init_buffer",            "zmq_socket_get_peer_state",
        "zmq_socket_monitor_versioned", "zmq_socket_monitor_pipes_stats", "zmq_ppoll",
    };
    if (std.mem.startsWith(u8, name, "zmq_poller_")) return true;
    for (drafts) |d| if (std.mem.eql(u8, d, name)) return true;
    return false;
}

// ---------------------------------------------------------------------------
// Helpers

/// Sets errno for `e` and returns the conventional failure value for `T`.
fn fail(comptime T: type, e: err.Error) T {
    err.setErrno(err.toErrno(e));
    return failValue(T);
}

fn failValue(comptime T: type) T {
    return switch (@typeInfo(T)) {
        .int => if (T == u32) 0 else @as(T, -1),
        .optional, .pointer => null,
        .void => {},
        else => @compileError("no failure value for " ++ @typeName(T)),
    };
}

// ---------------------------------------------------------------------------
// Errors, version, capabilities

pub fn zmq_errno() callconv(.c) c_int {
    return err.errno();
}

pub fn zmq_strerror(errnum: c_int) callconv(.c) [*c]const u8 {
    return err.strError(errnum);
}

pub fn zmq_version(major: [*c]c_int, minor: [*c]c_int, patch: [*c]c_int) callconv(.c) void {
    major.* = c.ZMQ_VERSION_MAJOR;
    minor.* = c.ZMQ_VERSION_MINOR;
    patch.* = c.ZMQ_VERSION_PATCH;
}

pub fn zmq_has(capability: [*c]const u8) callconv(.c) c_int {
    return @intFromBool(zmq.capabilities.has(std.mem.span(capability)));
}

// ---------------------------------------------------------------------------
// Context

fn asCtx(p: ?*anyopaque) ?*zmq.Ctx {
    const ctx: *zmq.Ctx = @ptrCast(@alignCast(p orelse return null));
    return if (ctx.checkTag()) ctx else null;
}

pub fn zmq_ctx_new() callconv(.c) ?*anyopaque {
    return zmq.Ctx.create(std.heap.c_allocator) catch |e| fail(?*anyopaque, e);
}
pub fn zmq_ctx_term(ctx: ?*anyopaque) callconv(.c) c_int {
    const context = asCtx(ctx) orelse return fail(c_int, error.Fault);
    context.terminate() catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_ctx_shutdown(ctx: ?*anyopaque) callconv(.c) c_int {
    const context = asCtx(ctx) orelse return fail(c_int, error.Fault);
    context.shutdown();
    return 0;
}
pub fn zmq_ctx_set(ctx: ?*anyopaque, option: c_int, optval: c_int) callconv(.c) c_int {
    return zmq_ctx_set_ext(ctx, option, &optval, @sizeOf(c_int));
}
pub fn zmq_ctx_get(ctx: ?*anyopaque, option: c_int) callconv(.c) c_int {
    const context = asCtx(ctx) orelse return fail(c_int, error.Fault);
    var value: c_int = undefined;
    context.get(option, std.mem.asBytes(&value)) catch |e| return fail(c_int, e);
    return value;
}
pub fn zmq_init(io_threads: c_int) callconv(.c) ?*anyopaque {
    if (io_threads < 0) return fail(?*anyopaque, error.Inval);
    const ctx = zmq_ctx_new() orelse return null;
    _ = zmq_ctx_set(ctx, c.ZMQ_IO_THREADS, io_threads);
    return ctx;
}
pub fn zmq_term(ctx: ?*anyopaque) callconv(.c) c_int {
    return zmq_ctx_term(ctx);
}
pub fn zmq_ctx_destroy(ctx: ?*anyopaque) callconv(.c) c_int {
    return zmq_ctx_term(ctx);
}
pub fn zmq_ctx_set_ext(ctx: ?*anyopaque, option: c_int, optval: ?*const anyopaque, optvallen: usize) callconv(.c) c_int {
    const context = asCtx(ctx) orelse return fail(c_int, error.Fault);
    const bytes: []const u8 = if (optval) |p| @as([*]const u8, @ptrCast(p))[0..optvallen] else &.{};
    context.set(option, bytes) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_ctx_get_ext(ctx: ?*anyopaque, option: c_int, optval: ?*anyopaque, optvallen: [*c]usize) callconv(.c) c_int {
    const context = asCtx(ctx) orelse return fail(c_int, error.Fault);
    if (optvallen == null) return fail(c_int, error.Fault);
    const buf: []u8 = if (optval) |p| @as([*]u8, @ptrCast(p))[0..optvallen.*] else &.{};
    context.get(option, buf) catch |e| return fail(c_int, e);
    return 0;
}

// ---------------------------------------------------------------------------
// Messages

fn asMsg(m: [*c]Msg) *zmq.Msg {
    return zmq.Msg.fromC(m);
}

fn asConstMsg(m: [*c]const Msg) *const zmq.Msg {
    return zmq.Msg.fromConstC(m);
}

pub fn zmq_msg_init(msg: [*c]Msg) callconv(.c) c_int {
    asMsg(msg).init();
    return 0;
}
pub fn zmq_msg_init_size(msg: [*c]Msg, size: usize) callconv(.c) c_int {
    asMsg(msg).initSize(size) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_msg_init_buffer(msg: [*c]Msg, buf: ?*const anyopaque, size: usize) callconv(.c) c_int {
    const bytes: []const u8 = if (size == 0) &.{} else @as([*]const u8, @ptrCast(buf.?))[0..size];
    asMsg(msg).initBuffer(bytes) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_msg_init_data(msg: [*c]Msg, data: ?*anyopaque, size: usize, ffn: ?*const c.zmq_free_fn, hint: ?*anyopaque) callconv(.c) c_int {
    asMsg(msg).initData(data, size, ffn, hint) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_msg_send(msg: [*c]Msg, s: ?*anyopaque, flags: c_int) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    return sendMsg(socket, asMsg(msg), flags);
}
pub fn zmq_msg_recv(msg: [*c]Msg, s: ?*anyopaque, flags: c_int) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    return recvMsg(socket, asMsg(msg), flags);
}
pub fn zmq_sendmsg(s: ?*anyopaque, msg: [*c]Msg, flags: c_int) callconv(.c) c_int {
    return zmq_msg_send(msg, s, flags);
}
pub fn zmq_recvmsg(s: ?*anyopaque, msg: [*c]Msg, flags: c_int) callconv(.c) c_int {
    return zmq_msg_recv(msg, s, flags);
}
pub fn zmq_msg_close(msg: [*c]Msg) callconv(.c) c_int {
    asMsg(msg).close() catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_msg_move(dest: [*c]Msg, src: [*c]Msg) callconv(.c) c_int {
    asMsg(dest).move(asMsg(src)) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_msg_copy(dest: [*c]Msg, src: [*c]Msg) callconv(.c) c_int {
    asMsg(dest).copy(asMsg(src)) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_msg_data(msg: [*c]Msg) callconv(.c) ?*anyopaque {
    return asMsg(msg).data();
}
pub fn zmq_msg_size(msg: [*c]const Msg) callconv(.c) usize {
    return asConstMsg(msg).size();
}
pub fn zmq_msg_more(msg: [*c]const Msg) callconv(.c) c_int {
    return zmq_msg_get(msg, c.ZMQ_MORE);
}
pub fn zmq_msg_get(msg: [*c]const Msg, property: c_int) callconv(.c) c_int {
    const m = asConstMsg(msg);
    switch (property) {
        c.ZMQ_MORE => return @intFromBool(m.hasMore()),
        c.ZMQ_SHARED => return @intFromBool(m.isShared()),
        c.ZMQ_SRCFD => {
            const md = m.metadata orelse return -1;
            const fd = md.get("__fd") orelse return -1;
            return std.fmt.parseInt(c_int, fd, 10) catch -1;
        },
        else => return fail(c_int, error.Inval),
    }
}
pub fn zmq_msg_set(msg: [*c]Msg, property: c_int, optval: c_int) callconv(.c) c_int {
    // No settable properties at present.
    _ = .{ msg, property, optval };
    return fail(c_int, error.Inval);
}
pub fn zmq_msg_gets(msg: [*c]const Msg, property: [*c]const u8) callconv(.c) [*c]const u8 {
    if (asConstMsg(msg).metadata) |md| {
        if (md.get(std.mem.span(property))) |value| return value.ptr;
    }
    return fail([*c]const u8, error.Inval);
}
pub fn zmq_msg_set_routing_id(msg: [*c]Msg, routing_id: u32) callconv(.c) c_int {
    asMsg(msg).setRoutingId(routing_id) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_msg_routing_id(msg: [*c]Msg) callconv(.c) u32 {
    return asMsg(msg).routingId();
}
pub fn zmq_msg_set_group(msg: [*c]Msg, group: [*c]const u8) callconv(.c) c_int {
    // strnlen: never read past group_max_length + 1 bytes.
    var len: usize = 0;
    while (len <= zmq.msg.group_max_length and group[len] != 0) len += 1;
    const name = group[0..len];
    asMsg(msg).setGroup(name) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_msg_group(msg: [*c]Msg) callconv(.c) [*c]const u8 {
    return asMsg(msg).groupName();
}

// ---------------------------------------------------------------------------
// Sockets

fn asSocket(p: ?*anyopaque) ?*zmq.SocketBase {
    const socket = zmq.SocketBase.fromCHandle(p orelse return null);
    return if (socket.checkTag()) socket else null;
}

/// Returns the message size clipped to INT_MAX, as libzmq does.
fn clippedSize(size: usize) c_int {
    return @intCast(@min(size, std.math.maxInt(c_int)));
}

fn sendMsg(socket: *zmq.SocketBase, msg: *zmq.Msg, flags: c_int) c_int {
    const size = if (msg.check()) msg.size() else 0;
    socket.send(msg, flags) catch |e| return fail(c_int, e);
    return clippedSize(size);
}

fn recvMsg(socket: *zmq.SocketBase, msg: *zmq.Msg, flags: c_int) c_int {
    socket.recv(msg, flags) catch |e| return fail(c_int, e);
    return clippedSize(msg.size());
}

pub fn zmq_socket(ctx: ?*anyopaque, socket_type: c_int) callconv(.c) ?*anyopaque {
    const context = asCtx(ctx) orelse return fail(?*anyopaque, error.Fault);
    const socket = context.createSocket(socket_type) catch |e| return fail(?*anyopaque, e);
    return socket.cHandle();
}
pub fn zmq_close(s: ?*anyopaque) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    socket.close();
    return 0;
}
pub fn zmq_setsockopt(s: ?*anyopaque, option: c_int, optval: ?*const anyopaque, optvallen: usize) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    const bytes: []const u8 = if (optval) |p| @as([*]const u8, @ptrCast(p))[0..optvallen] else &.{};
    // libzmq: NULL clears the SOCKS proxy, an empty string is invalid.
    if (option == c.ZMQ_SOCKS_PROXY and optval != null and optvallen == 0) return fail(c_int, error.Inval);
    socket.setsockopt(option, bytes) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_getsockopt(s: ?*anyopaque, option: c_int, optval: ?*anyopaque, optvallen: [*c]usize) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    if (optvallen == null) return fail(c_int, error.Fault);
    const buf: []u8 = if (optval) |p| @as([*]u8, @ptrCast(p))[0..optvallen.*] else &.{};
    const len_ptr: *usize = @ptrCast(optvallen);
    socket.getsockopt(option, buf, len_ptr) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_bind(s: ?*anyopaque, addr: [*c]const u8) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    if (addr == null) return fail(c_int, error.Inval);
    socket.bind(std.mem.span(addr)) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_connect(s: ?*anyopaque, addr: [*c]const u8) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    if (addr == null) return fail(c_int, error.Inval);
    socket.connect(std.mem.span(addr)) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_unbind(s: ?*anyopaque, addr: [*c]const u8) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    if (addr == null) return fail(c_int, error.Inval);
    socket.termEndpoint(std.mem.span(addr)) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_disconnect(s: ?*anyopaque, addr: [*c]const u8) callconv(.c) c_int {
    return zmq_unbind(s, addr);
}
pub fn zmq_send(s: ?*anyopaque, buf: ?*const anyopaque, len: usize, flags: c_int) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    var msg: zmq.Msg = undefined;
    const bytes: []const u8 = if (len == 0) &.{} else @as([*]const u8, @ptrCast(buf.?))[0..len];
    msg.initBuffer(bytes) catch |e| return fail(c_int, e);
    const rc = sendMsg(socket, &msg, flags);
    if (rc < 0) {
        const saved = err.errno();
        msg.close() catch {};
        err.setErrno(saved);
    }
    return rc;
}
pub fn zmq_send_const(s: ?*anyopaque, buf: ?*const anyopaque, len: usize, flags: c_int) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    var msg: zmq.Msg = undefined;
    msg.initData(@constCast(buf), len, null, null) catch |e| return fail(c_int, e);
    const rc = sendMsg(socket, &msg, flags);
    if (rc < 0) {
        const saved = err.errno();
        msg.close() catch {};
        err.setErrno(saved);
    }
    return rc;
}
pub fn zmq_recv(s: ?*anyopaque, buf: ?*anyopaque, len: usize, flags: c_int) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    var msg: zmq.Msg = .empty();
    const nbytes = recvMsg(socket, &msg, flags);
    if (nbytes < 0) {
        const saved = err.errno();
        msg.close() catch {};
        err.setErrno(saved);
        return -1;
    }
    // The message is truncated to the buffer; the full size is returned.
    const to_copy = @min(msg.size(), len);
    if (to_copy > 0) @memcpy(@as([*]u8, @ptrCast(buf.?))[0..to_copy], msg.slice()[0..to_copy]);
    msg.close() catch {};
    return nbytes;
}
/// POSIX `struct iovec`; zmq.h only forward-declares it.
const Iovec = extern struct { iov_base: ?*anyopaque, iov_len: usize };

/// Sends each buffer as one part of a multipart message. Returns the size of
/// the last part.
pub fn zmq_sendiov(s: ?*anyopaque, iov: ?*c.struct_iovec, count: usize, flags: c_int) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    if (count == 0 or iov == null) return fail(c_int, error.Inval);
    const parts: [*]Iovec = @ptrCast(@alignCast(iov.?));
    var rc: c_int = 0;
    for (parts[0..count], 0..) |part, i| {
        var msg: zmq.Msg = undefined;
        const bytes: []const u8 = if (part.iov_len == 0) &.{} else @as([*]const u8, @ptrCast(part.iov_base.?))[0..part.iov_len];
        msg.initBuffer(bytes) catch |e| return fail(c_int, e);
        const part_flags = if (i == count - 1) flags & ~@as(c_int, c.ZMQ_SNDMORE) else flags;
        rc = sendMsg(socket, &msg, part_flags);
        if (rc < 0) {
            const saved = err.errno();
            msg.close() catch {};
            err.setErrno(saved);
            return -1;
        }
    }
    return rc;
}
/// Receives up to `count.*` parts of a multipart message into malloc'ed
/// buffers (freed by the caller). Returns and stores the number of parts.
pub fn zmq_recviov(s: ?*anyopaque, iov: ?*c.struct_iovec, count: [*c]usize, flags: c_int) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    if (count == null or count.* == 0 or iov == null) return fail(c_int, error.Inval);
    const parts: [*]Iovec = @ptrCast(@alignCast(iov.?));
    const max = count.*;
    count.* = 0;
    var nread: c_int = 0;
    for (parts[0..max]) |*part| {
        var msg: zmq.Msg = .empty();
        if (recvMsg(socket, &msg, flags) < 0) {
            const saved = err.errno();
            msg.close() catch {};
            err.setErrno(saved);
            return -1;
        }
        defer msg.close() catch {};
        const buf = std.c.malloc(msg.size()) orelse return fail(c_int, error.NoMem);
        @memcpy(@as([*]u8, @ptrCast(buf))[0..msg.size()], msg.slice());
        part.iov_base = buf;
        part.iov_len = msg.size();
        count.* += 1;
        nread += 1;
        if (!msg.hasMore()) break;
    }
    return nread;
}
pub fn zmq_socket_monitor(s: ?*anyopaque, addr: [*c]const u8, events: c_int) callconv(.c) c_int {
    // An int event mask sign-extends, like libzmq's implicit conversion.
    return zmq_socket_monitor_versioned(s, addr, @bitCast(@as(i64, events)), 1, c.ZMQ_PAIR);
}
pub fn zmq_socket_monitor_versioned(s: ?*anyopaque, addr: [*c]const u8, events: u64, event_version: c_int, socket_type: c_int) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    const endpoint: ?[]const u8 = if (addr == null) null else std.mem.span(addr);
    socket.monitor(endpoint, events, event_version, socket_type) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_socket_monitor_pipes_stats(s: ?*anyopaque) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    socket.queryPipesStats() catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_socket_get_peer_state(s: ?*anyopaque, routing_id: ?*const anyopaque, routing_id_size: usize) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    const id: []const u8 = if (routing_id) |p| @as([*]const u8, @ptrCast(p))[0..routing_id_size] else &.{};
    return socket.getPeerState(id) catch |e| fail(c_int, e);
}
pub fn zmq_join(s: ?*anyopaque, group: [*c]const u8) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    if (group == null) return fail(c_int, error.Inval);
    socket.join(std.mem.span(group)) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_leave(s: ?*anyopaque, group: [*c]const u8) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    if (group == null) return fail(c_int, error.Inval);
    socket.leave(std.mem.span(group)) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_connect_peer(s: ?*anyopaque, addr: [*c]const u8) callconv(.c) u32 {
    const socket = asSocket(s) orelse return fail(u32, error.NotSock);
    if (addr == null) return fail(u32, error.Inval);
    return socket.connectPeer(std.mem.span(addr)) catch |e| fail(u32, e);
}
pub fn zmq_disconnect_peer(s: ?*anyopaque, routing_id: u32) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    socket.disconnectPeer(routing_id) catch |e| return fail(c_int, e);
    return 0;
}

// ---------------------------------------------------------------------------
// Polling, proxy

pub fn zmq_poll(items: [*c]c.zmq_pollitem_t, nitems: c_int, timeout: c_long) callconv(.c) c_int {
    const n = zmq.zmq_poll.poll(items, nitems, timeout) catch |e| return fail(c_int, e);
    return @intCast(n);
}
pub fn zmq_ppoll(items: [*c]c.zmq_pollitem_t, nitems: c_int, timeout: c_long, sigmask: [*c]const c.sigset_t) callconv(.c) c_int {
    const n = zmq.zmq_poll.ppoll(items, nitems, timeout, @ptrCast(sigmask)) catch |e| return fail(c_int, e);
    return @intCast(n);
}
pub fn zmq_proxy(frontend: ?*anyopaque, backend: ?*anyopaque, capture: ?*anyopaque) callconv(.c) c_int {
    return zmq_proxy_steerable(frontend, backend, capture, null);
}
pub fn zmq_proxy_steerable(frontend: ?*anyopaque, backend: ?*anyopaque, capture: ?*anyopaque, control: ?*anyopaque) callconv(.c) c_int {
    if (frontend == null or backend == null) return fail(c_int, error.Fault);
    // libzmq doesn't check the others; a stale pointer gets ENOTSOCK here.
    const f = asSocket(frontend) orelse return fail(c_int, error.NotSock);
    const b = asSocket(backend) orelse return fail(c_int, error.NotSock);
    const cap = if (capture == null) null else asSocket(capture) orelse return fail(c_int, error.NotSock);
    const ctl = if (control == null) null else asSocket(control) orelse return fail(c_int, error.NotSock);
    zmq.proxy.run(f, b, cap, ctl) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_device(device_type: c_int, frontend: ?*anyopaque, backend: ?*anyopaque) callconv(.c) c_int {
    _ = device_type;
    return zmq_proxy(frontend, backend, null);
}

fn asPoller(p: ?*anyopaque) ?*zmq.SocketPoller {
    const poller = p orelse return null;
    return if (zmq.SocketPoller.checkTag(poller)) @ptrCast(@alignCast(poller)) else null;
}

/// libzmq's check_poller_registration_args.
fn pollerAndSocket(poller: ?*anyopaque, s: ?*anyopaque) err.Error!struct { *zmq.SocketPoller, *zmq.SocketBase } {
    const p = asPoller(poller) orelse return error.Fault;
    return .{ p, asSocket(s) orelse return error.NotSock };
}

/// libzmq's check_poller_fd_registration_args.
fn pollerForFd(poller: ?*anyopaque, fd: c.zmq_fd_t) err.Error!*zmq.SocketPoller {
    const p = asPoller(poller) orelse return error.Fault;
    if (fd == zmq.fd.retired) return error.BadF;
    return p;
}

pub fn zmq_poller_new() callconv(.c) ?*anyopaque {
    return zmq.SocketPoller.create(std.heap.c_allocator) catch |e| fail(?*anyopaque, e);
}
pub fn zmq_poller_destroy(poller_p: [*c]?*anyopaque) callconv(.c) c_int {
    if (poller_p == null) return fail(c_int, error.Fault);
    const poller = asPoller(poller_p.*) orelse return fail(c_int, error.Fault);
    poller.destroy();
    poller_p.* = null;
    return 0;
}
pub fn zmq_poller_size(poller: ?*anyopaque) callconv(.c) c_int {
    const p = asPoller(poller) orelse return fail(c_int, error.Fault);
    return @intCast(p.size());
}
pub fn zmq_poller_add(poller: ?*anyopaque, s: ?*anyopaque, user_data: ?*anyopaque, events: c_short) callconv(.c) c_int {
    const p, const socket = pollerAndSocket(poller, s) catch |e| return fail(c_int, e);
    zmq.zmq_poll.checkEvents(events) catch |e| return fail(c_int, e);
    p.add(socket, user_data, events) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_poller_modify(poller: ?*anyopaque, s: ?*anyopaque, events: c_short) callconv(.c) c_int {
    const p, const socket = pollerAndSocket(poller, s) catch |e| return fail(c_int, e);
    zmq.zmq_poll.checkEvents(events) catch |e| return fail(c_int, e);
    p.modify(socket, events) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_poller_remove(poller: ?*anyopaque, s: ?*anyopaque) callconv(.c) c_int {
    const p, const socket = pollerAndSocket(poller, s) catch |e| return fail(c_int, e);
    p.remove(socket) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_poller_wait(poller: ?*anyopaque, event: [*c]c.zmq_poller_event_t, timeout: c_long) callconv(.c) c_int {
    const rc = zmq_poller_wait_all(poller, event, 1, timeout);
    if (rc < 0 and event != null) {
        event.* = .{ .socket = null, .fd = zmq.fd.retired, .user_data = null, .events = 0 };
    }
    // wait_all returns the number of events; wait returns 0 on success.
    return if (rc >= 0) 0 else rc;
}
pub fn zmq_poller_wait_all(poller: ?*anyopaque, events: [*c]c.zmq_poller_event_t, n_events: c_int, timeout: c_long) callconv(.c) c_int {
    const p = asPoller(poller) orelse return fail(c_int, error.Fault);
    if (events == null) return fail(c_int, error.Fault);
    if (n_events < 0) return fail(c_int, error.Inval);
    const n = p.wait(events[0..@intCast(n_events)], timeout) catch |e| return fail(c_int, e);
    return @intCast(n);
}
pub fn zmq_poller_fd(poller: ?*anyopaque, fd: [*c]c.zmq_fd_t) callconv(.c) c_int {
    const p = asPoller(poller) orelse return fail(c_int, error.Fault);
    fd.* = p.signalerFd() catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_poller_add_fd(poller: ?*anyopaque, fd: c.zmq_fd_t, user_data: ?*anyopaque, events: c_short) callconv(.c) c_int {
    const p = pollerForFd(poller, fd) catch |e| return fail(c_int, e);
    zmq.zmq_poll.checkEvents(events) catch |e| return fail(c_int, e);
    p.addFd(fd, user_data, events) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_poller_modify_fd(poller: ?*anyopaque, fd: c.zmq_fd_t, events: c_short) callconv(.c) c_int {
    const p = pollerForFd(poller, fd) catch |e| return fail(c_int, e);
    zmq.zmq_poll.checkEvents(events) catch |e| return fail(c_int, e);
    p.modifyFd(fd, events) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_poller_remove_fd(poller: ?*anyopaque, fd: c.zmq_fd_t) callconv(.c) c_int {
    const p = pollerForFd(poller, fd) catch |e| return fail(c_int, e);
    p.removeFd(fd) catch |e| return fail(c_int, e);
    return 0;
}

// ---------------------------------------------------------------------------
// Timers

fn asTimers(p: ?*anyopaque) ?*zmq.Timers {
    const timers = p orelse return null;
    return if (zmq.Timers.checkTag(timers)) @ptrCast(@alignCast(timers)) else null;
}

pub fn zmq_timers_new() callconv(.c) ?*anyopaque {
    return zmq.Timers.create(std.heap.c_allocator) catch |e| fail(?*anyopaque, e);
}
pub fn zmq_timers_destroy(timers_p: [*c]?*anyopaque) callconv(.c) c_int {
    // libzmq dereferences a NULL timers_p; fail like zmq_poller_destroy.
    if (timers_p == null) return fail(c_int, error.Fault);
    const timers = asTimers(timers_p.*) orelse return fail(c_int, error.Fault);
    timers.destroy();
    timers_p.* = null;
    return 0;
}
pub fn zmq_timers_add(timers: ?*anyopaque, interval: usize, handler: ?*const c.zmq_timer_fn, arg: ?*anyopaque) callconv(.c) c_int {
    const t = asTimers(timers) orelse return fail(c_int, error.Fault);
    return t.add(interval, handler, arg) catch |e| fail(c_int, e);
}
pub fn zmq_timers_cancel(timers: ?*anyopaque, timer_id: c_int) callconv(.c) c_int {
    const t = asTimers(timers) orelse return fail(c_int, error.Fault);
    t.cancel(timer_id) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_timers_set_interval(timers: ?*anyopaque, timer_id: c_int, interval: usize) callconv(.c) c_int {
    const t = asTimers(timers) orelse return fail(c_int, error.Fault);
    t.setInterval(timer_id, interval) catch |e| return fail(c_int, e);
    return 0;
}
pub fn zmq_timers_reset(timers: ?*anyopaque, timer_id: c_int) callconv(.c) c_int {
    const t = asTimers(timers) orelse return fail(c_int, error.Fault);
    t.reset(timer_id) catch |e| return fail(c_int, e);
    return 0;
}
/// Returns -1 without setting errno when no timer is active, as libzmq does.
pub fn zmq_timers_timeout(timers: ?*anyopaque) callconv(.c) c_long {
    const t = asTimers(timers) orelse return fail(c_long, error.Fault);
    return t.timeout() orelse -1;
}
pub fn zmq_timers_execute(timers: ?*anyopaque) callconv(.c) c_int {
    const t = asTimers(timers) orelse return fail(c_int, error.Fault);
    t.execute() catch |e| return fail(c_int, e);
    return 0;
}

// ---------------------------------------------------------------------------
// Z85 and CURVE keys

pub fn zmq_z85_encode(dest: [*c]u8, data: [*c]const u8, size: usize) callconv(.c) [*c]u8 {
    if (size % 4 != 0) return fail([*c]u8, error.Inval);
    const out = zmq.z85.encode(dest[0 .. zmq.z85.encodedLen(size) + 1], data[0..size]) catch |e|
        return fail([*c]u8, e);
    dest[out.len] = 0;
    return dest;
}

pub fn zmq_z85_decode(dest: [*c]u8, string: [*c]const u8) callconv(.c) [*c]u8 {
    const s = std.mem.span(string);
    _ = zmq.z85.decode(dest[0 .. s.len * 4 / 5], s) catch |e| return fail([*c]u8, e);
    return dest;
}

/// Z85 keypair (two 41-byte buffers: 40 characters and a NUL).
pub fn zmq_curve_keypair(public_key: [*c]u8, secret_key: [*c]u8) callconv(.c) c_int {
    var kp = zmq.curve.keypair();
    defer std.crypto.secureZero(u8, &kp.secret);
    writeZ85Key(public_key, &kp.public);
    writeZ85Key(secret_key, &kp.secret);
    return 0;
}
/// The Z85 public key of a Z85 secret key.
pub fn zmq_curve_public(public_key: [*c]u8, secret_key: [*c]const u8) callconv(.c) c_int {
    const text = std.mem.span(secret_key);
    var secret: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &secret);
    if (text.len != 40) return fail(c_int, error.Inval);
    _ = zmq.z85.decode(&secret, text) catch |e| return fail(c_int, e);
    writeZ85Key(public_key, &zmq.curve.publicKey(secret));
    return 0;
}
fn writeZ85Key(dest: [*c]u8, key: *const [32]u8) void {
    _ = zmq.z85.encode(dest[0..40], key) catch unreachable;
    dest[40] = 0;
}

// ---------------------------------------------------------------------------
// Atomic counters

const AtomicCounter = std.atomic.Value(c_int);

pub fn zmq_atomic_counter_new() callconv(.c) ?*anyopaque {
    const counter = std.heap.c_allocator.create(AtomicCounter) catch return fail(?*anyopaque, error.NoMem);
    counter.* = .init(0);
    return counter;
}
pub fn zmq_atomic_counter_set(counter: ?*anyopaque, value: c_int) callconv(.c) void {
    asCounter(counter).store(value, .release);
}
/// Returns the value before incrementing.
pub fn zmq_atomic_counter_inc(counter: ?*anyopaque) callconv(.c) c_int {
    return asCounter(counter).fetchAdd(1, .acq_rel);
}
/// Returns 1 if the counter is still non-zero after decrementing, else 0.
pub fn zmq_atomic_counter_dec(counter: ?*anyopaque) callconv(.c) c_int {
    return @intFromBool(asCounter(counter).fetchSub(1, .acq_rel) - 1 != 0);
}
pub fn zmq_atomic_counter_value(counter: ?*anyopaque) callconv(.c) c_int {
    return asCounter(counter).load(.acquire);
}
pub fn zmq_atomic_counter_destroy(counter_p: [*c]?*anyopaque) callconv(.c) void {
    std.heap.c_allocator.destroy(asCounter(counter_p.*));
    counter_p.* = null;
}

fn asCounter(p: ?*anyopaque) *AtomicCounter {
    return @ptrCast(@alignCast(p.?));
}

// ---------------------------------------------------------------------------
// Utilities (zmq_utils.h)

pub fn zmq_stopwatch_start() callconv(.c) ?*anyopaque {
    const watch = std.heap.c_allocator.create(u64) catch return fail(?*anyopaque, error.NoMem);
    watch.* = zmq.clock.nowUs();
    return watch;
}
pub fn zmq_stopwatch_intermediate(watch: ?*anyopaque) callconv(.c) c_ulong {
    const start: *u64 = @ptrCast(@alignCast(watch.?));
    return @intCast(zmq.clock.nowUs() - start.*);
}
pub fn zmq_stopwatch_stop(watch: ?*anyopaque) callconv(.c) c_ulong {
    const elapsed = zmq_stopwatch_intermediate(watch);
    std.heap.c_allocator.destroy(@as(*u64, @ptrCast(@alignCast(watch.?))));
    return elapsed;
}

extern "c" fn sleep(seconds: c_uint) c_uint;

pub fn zmq_sleep(seconds: c_int) callconv(.c) void {
    _ = sleep(@intCast(seconds));
}

pub fn zmq_threadstart(func: ?*const c.zmq_thread_fn, arg: ?*anyopaque) callconv(.c) ?*anyopaque {
    const thread = std.heap.c_allocator.create(std.Thread) catch return fail(?*anyopaque, error.NoMem);
    thread.* = std.Thread.spawn(.{}, struct {
        fn run(f: *const c.zmq_thread_fn, a: ?*anyopaque) void {
            f(a);
        }
    }.run, .{ func.?, arg }) catch {
        std.heap.c_allocator.destroy(thread);
        return fail(?*anyopaque, error.Again);
    };
    return thread;
}
pub fn zmq_threadclose(thread: ?*anyopaque) callconv(.c) void {
    const t: *std.Thread = @ptrCast(@alignCast(thread.?));
    t.join();
    std.heap.c_allocator.destroy(t);
}

test {
    std.testing.refAllDecls(@This());
}

// ---------------------------------------------------------------------------
// Tests through the C API

extern "c" fn usleep(usec: c_uint) c_int;

/// Lets pipe termination commands settle (libzmq tests' SETTLE_TIME).
fn settle() void {
    _ = usleep(300 * std.time.us_per_ms);
}

fn expectErrno(expected: c_int, rc: c_int) !void {
    try std.testing.expectEqual(@as(c_int, -1), rc);
    try std.testing.expectEqual(expected, zmq_errno());
}

fn sendStr(s: ?*anyopaque, str: []const u8, flags: c_int) c_int {
    return zmq_send(s, str.ptr, str.len, flags);
}

fn expectRecv(s: ?*anyopaque, expected: []const u8) !void {
    var buf: [64]u8 = undefined;
    const n = zmq_recv(s, &buf, buf.len, 0);
    try std.testing.expect(n >= 0);
    try std.testing.expectEqualStrings(expected, buf[0..@intCast(n)]);
}

test "inproc disconnect terminates the connection" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const push = zmq_socket(ctx, c.ZMQ_PUSH).?;
    const pull = zmq_socket(ctx, c.ZMQ_PULL).?;
    defer _ = zmq_close(push);
    defer _ = zmq_close(pull);

    try std.testing.expectEqual(0, zmq_bind(pull, "inproc://disconnect"));
    try std.testing.expectEqual(0, zmq_connect(push, "inproc://disconnect"));
    try std.testing.expectEqual(3, sendStr(push, "ABC", 0));
    try expectRecv(pull, "ABC");

    try std.testing.expectEqual(0, zmq_disconnect(push, "inproc://disconnect"));
    try expectErrno(c.ENOENT, zmq_disconnect(push, "inproc://disconnect"));
    settle();
    try expectErrno(c.EAGAIN, sendStr(push, "ABC", c.ZMQ_DONTWAIT));

    // The endpoint is still bound: reconnecting works.
    try std.testing.expectEqual(0, zmq_connect(push, "inproc://disconnect"));
    try std.testing.expectEqual(3, sendStr(push, "DEF", 0));
    try expectRecv(pull, "DEF");
}

test "inproc unbind keeps existing connections" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const pull = zmq_socket(ctx, c.ZMQ_PULL).?;
    const push = zmq_socket(ctx, c.ZMQ_PUSH).?;
    const other = zmq_socket(ctx, c.ZMQ_PULL).?;
    defer _ = zmq_close(pull);
    defer _ = zmq_close(push);
    defer _ = zmq_close(other);

    try std.testing.expectEqual(0, zmq_bind(pull, "inproc://unbind"));
    try std.testing.expectEqual(0, zmq_connect(push, "inproc://unbind"));

    // Only the bound socket can unbind, and only once.
    try expectErrno(c.ENOENT, zmq_unbind(other, "inproc://unbind"));
    try std.testing.expectEqual(0, zmq_unbind(pull, "inproc://unbind"));
    try expectErrno(c.ENOENT, zmq_unbind(pull, "inproc://unbind"));

    try std.testing.expectEqual(3, sendStr(push, "ABC", 0));
    try expectRecv(pull, "ABC");

    // The address is free again.
    try std.testing.expectEqual(0, zmq_bind(other, "inproc://unbind"));
}

test "unbind and disconnect argument errors" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const s = zmq_socket(ctx, c.ZMQ_PAIR).?;
    defer _ = zmq_close(s);

    try expectErrno(c.ENOTSOCK, zmq_unbind(null, "inproc://x"));
    try expectErrno(c.EINVAL, zmq_unbind(s, null));
    try expectErrno(c.EINVAL, zmq_disconnect(s, "no-scheme"));
    try expectErrno(c.ENOENT, zmq_disconnect(s, "inproc://never-connected"));
}

test "push and pull are one-way" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const push = zmq_socket(ctx, c.ZMQ_PUSH).?;
    const pull = zmq_socket(ctx, c.ZMQ_PULL).?;
    defer _ = zmq_close(push);
    defer _ = zmq_close(pull);

    var buf: [8]u8 = undefined;
    try expectErrno(c.ENOTSUP, zmq_recv(push, &buf, buf.len, c.ZMQ_DONTWAIT));
    try expectErrno(c.ENOTSUP, sendStr(pull, "x", c.ZMQ_DONTWAIT));
}

test "ctx thread options" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);

    try expectErrno(c.EINVAL, zmq_ctx_set(ctx, c.ZMQ_THREAD_SCHED_POLICY, -1));
    try std.testing.expectEqual(0, zmq_ctx_set(ctx, c.ZMQ_THREAD_SCHED_POLICY, 1));
    try std.testing.expectEqual(1, zmq_ctx_get(ctx, c.ZMQ_THREAD_SCHED_POLICY));

    // CPUs can only be removed if they were added.
    try expectErrno(c.EINVAL, zmq_ctx_set(ctx, c.ZMQ_THREAD_AFFINITY_CPU_REMOVE, 3));
    try std.testing.expectEqual(0, zmq_ctx_set(ctx, c.ZMQ_THREAD_AFFINITY_CPU_ADD, 3));
    try std.testing.expectEqual(0, zmq_ctx_set(ctx, c.ZMQ_THREAD_AFFINITY_CPU_REMOVE, 3));

    try std.testing.expectEqual(0, zmq_ctx_set(ctx, c.ZMQ_THREAD_NAME_PREFIX, 42));
    try std.testing.expectEqual(42, zmq_ctx_get(ctx, c.ZMQ_THREAD_NAME_PREFIX));

    const prefix = "app";
    try std.testing.expectEqual(0, zmq_ctx_set_ext(ctx, c.ZMQ_THREAD_NAME_PREFIX, prefix, prefix.len));
    var buf: [16]u8 = @splat(0);
    var len: usize = buf.len;
    try std.testing.expectEqual(0, zmq_ctx_get_ext(ctx, c.ZMQ_THREAD_NAME_PREFIX, &buf, &len));
    try std.testing.expectEqualStrings(prefix, std.mem.sliceTo(&buf, 0));
    try expectErrno(c.EINVAL, zmq_ctx_set_ext(ctx, c.ZMQ_THREAD_NAME_PREFIX, "01234567890123456", 17));

    // Threads start with the options applied.
    const s = zmq_socket(ctx, c.ZMQ_PAIR).?;
    try std.testing.expectEqual(0, zmq_close(s));
}

test "monitor reports MONITOR_STOPPED (v1 and v2)" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const s = zmq_socket(ctx, c.ZMQ_DEALER).?;
    defer _ = zmq_close(s);

    // v1: [u16 event | u32 value], then the endpoint (empty here).
    try std.testing.expectEqual(0, zmq_socket_monitor(s, "inproc://monitor-v1", c.ZMQ_EVENT_ALL));
    const m1 = zmq_socket(ctx, c.ZMQ_PAIR).?;
    defer _ = zmq_close(m1);
    try std.testing.expectEqual(0, zmq_connect(m1, "inproc://monitor-v1"));
    try std.testing.expectEqual(0, zmq_socket_monitor(s, null, 0));
    var buf: [64]u8 = undefined;
    try std.testing.expectEqual(6, zmq_recv(m1, &buf, buf.len, 0));
    try std.testing.expectEqual(@as(u16, c.ZMQ_EVENT_MONITOR_STOPPED), std.mem.readInt(u16, buf[0..2], .native));
    try std.testing.expectEqual(0, zmq_recv(m1, &buf, buf.len, 0));

    // v2: event, value count, values, local and remote endpoints.
    try std.testing.expectEqual(0, zmq_socket_monitor_versioned(s, "inproc://monitor-v2", c.ZMQ_EVENT_MONITOR_STOPPED, 2, c.ZMQ_PUSH));
    const m2 = zmq_socket(ctx, c.ZMQ_PULL).?;
    defer _ = zmq_close(m2);
    try std.testing.expectEqual(0, zmq_connect(m2, "inproc://monitor-v2"));
    try std.testing.expectEqual(0, zmq_socket_monitor(s, null, 0));
    var event: u64 = 0;
    try std.testing.expectEqual(8, zmq_recv(m2, &event, 8, 0));
    try std.testing.expectEqual(@as(u64, c.ZMQ_EVENT_MONITOR_STOPPED), event);
    var count: u64 = 0;
    try std.testing.expectEqual(8, zmq_recv(m2, &count, 8, 0));
    try std.testing.expectEqual(@as(u64, 1), count);
    try std.testing.expectEqual(8, zmq_recv(m2, &buf, buf.len, 0));
    try std.testing.expectEqual(0, zmq_recv(m2, &buf, buf.len, 0));
    try std.testing.expectEqual(0, zmq_recv(m2, &buf, buf.len, 0));
    var more: c_int = 1;
    var more_len: usize = @sizeOf(c_int);
    try std.testing.expectEqual(0, zmq_getsockopt(m2, c.ZMQ_RCVMORE, &more, &more_len));
    try std.testing.expectEqual(0, more);
}

test "monitor argument errors" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const s = zmq_socket(ctx, c.ZMQ_DEALER).?;
    defer _ = zmq_close(s);

    try expectErrno(c.ENOTSOCK, zmq_socket_monitor(null, "inproc://m", 0));
    try expectErrno(c.EPROTONOSUPPORT, zmq_socket_monitor(s, "tcp://127.0.0.1:5555", 0));
    try expectErrno(c.EINVAL, zmq_socket_monitor(s, "no-scheme", 0));
    // v1 events are 16 bits wide; the monitor socket must be one-way.
    try expectErrno(c.EINVAL, zmq_socket_monitor_versioned(s, "inproc://m", 1 << 16, 1, c.ZMQ_PAIR));
    try expectErrno(c.EINVAL, zmq_socket_monitor_versioned(s, "inproc://m", 0, 2, c.ZMQ_DEALER));
    // Stopping when nothing is monitored is fine; no monitor socket is left behind.
    try std.testing.expectEqual(0, zmq_socket_monitor(s, null, 0));
}

test "a monitored socket closes and terminates without a reader" {
    const ctx = zmq_ctx_new().?;
    const s = zmq_socket(ctx, c.ZMQ_PAIR).?;
    try std.testing.expectEqual(0, zmq_socket_monitor(s, "inproc://unread", c.ZMQ_EVENT_ALL));
    try std.testing.expectEqual(0, zmq_close(s));
    try std.testing.expectEqual(0, zmq_ctx_term(ctx));
}

const ProxyArgs = struct { front: ?*anyopaque, back: ?*anyopaque, capture: ?*anyopaque, control: ?*anyopaque, rc: c_int = -2 };

fn runProxy(arg: ?*anyopaque) callconv(.c) void {
    const a: *ProxyArgs = @ptrCast(@alignCast(arg.?));
    a.rc = zmq_proxy_steerable(a.front, a.back, a.capture, a.control);
}

test "steerable proxy forwards, captures, reports statistics and terminates" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);

    const front = zmq_socket(ctx, c.ZMQ_PULL).?;
    const back = zmq_socket(ctx, c.ZMQ_PUSH).?;
    const capture = zmq_socket(ctx, c.ZMQ_PUSH).?;
    const control = zmq_socket(ctx, c.ZMQ_PAIR).?;
    try std.testing.expectEqual(0, zmq_bind(front, "inproc://proxy-front"));
    try std.testing.expectEqual(0, zmq_bind(back, "inproc://proxy-back"));
    try std.testing.expectEqual(0, zmq_bind(capture, "inproc://proxy-capture"));
    try std.testing.expectEqual(0, zmq_bind(control, "inproc://proxy-control"));

    const client = zmq_socket(ctx, c.ZMQ_PUSH).?;
    const worker = zmq_socket(ctx, c.ZMQ_PULL).?;
    const tap = zmq_socket(ctx, c.ZMQ_PULL).?;
    const steer = zmq_socket(ctx, c.ZMQ_PAIR).?;
    try std.testing.expectEqual(0, zmq_connect(client, "inproc://proxy-front"));
    try std.testing.expectEqual(0, zmq_connect(worker, "inproc://proxy-back"));
    try std.testing.expectEqual(0, zmq_connect(tap, "inproc://proxy-capture"));
    try std.testing.expectEqual(0, zmq_connect(steer, "inproc://proxy-control"));

    var args: ProxyArgs = .{ .front = front, .back = back, .capture = capture, .control = control };
    const thread = zmq_threadstart(runProxy, &args).?;

    try std.testing.expectEqual(5, sendStr(client, "hello", c.ZMQ_SNDMORE));
    try std.testing.expectEqual(1, sendStr(client, "!", 0));
    try expectRecv(worker, "hello");
    try expectRecv(worker, "!");
    try expectRecv(tap, "hello");
    try expectRecv(tap, "!");

    try std.testing.expectEqual(10, sendStr(steer, "STATISTICS", 0));
    var stats: [8]u64 = undefined;
    for (&stats) |*v| try std.testing.expectEqual(8, zmq_recv(steer, v, 8, 0));
    // frontend recv (msgs, bytes), frontend send, backend recv, backend send.
    try std.testing.expectEqual([8]u64{ 2, 6, 0, 0, 0, 0, 2, 6 }, stats);

    try std.testing.expectEqual(9, sendStr(steer, "TERMINATE", 0));
    zmq_threadclose(thread);
    try std.testing.expectEqual(0, args.rc);

    for ([_]?*anyopaque{ front, back, capture, control, client, worker, tap, steer }) |s| _ = zmq_close(s);
}

test "proxy argument errors" {
    try expectErrno(c.EFAULT, zmq_proxy(null, null, null));
    var not_a_socket: [@sizeOf(zmq.SocketBase)]u8 align(@alignOf(zmq.SocketBase)) = @splat(0);
    try expectErrno(c.ENOTSOCK, zmq_proxy(&not_a_socket, &not_a_socket, null));
}

fn lastEndpoint(s: ?*anyopaque, buf: []u8) ![:0]const u8 {
    var len: usize = buf.len;
    try std.testing.expectEqual(0, zmq_getsockopt(s, c.ZMQ_LAST_ENDPOINT, buf.ptr, &len));
    return buf[0 .. len - 1 :0];
}

test "tcp: bind to a wildcard port, connect, round trip both ways, unbind" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const rep = zmq_socket(ctx, c.ZMQ_REP).?;
    const req = zmq_socket(ctx, c.ZMQ_REQ).?;
    defer _ = zmq_close(req);
    defer _ = zmq_close(rep);
    const linger: c_int = 0;
    _ = zmq_setsockopt(req, c.ZMQ_LINGER, &linger, @sizeOf(c_int));
    _ = zmq_setsockopt(rep, c.ZMQ_LINGER, &linger, @sizeOf(c_int));

    try std.testing.expectEqual(0, zmq_bind(rep, "tcp://127.0.0.1:*"));
    var buf: [256]u8 = undefined;
    const endpoint = try lastEndpoint(rep, &buf);
    try std.testing.expect(std.mem.startsWith(u8, endpoint, "tcp://127.0.0.1:"));
    try std.testing.expect(!std.mem.endsWith(u8, endpoint, ":0"));

    try std.testing.expectEqual(0, zmq_connect(req, endpoint.ptr));
    for (0..3) |_| {
        try std.testing.expectEqual(5, sendStr(req, "hello", 0));
        try expectRecv(rep, "hello");
        try std.testing.expectEqual(5, sendStr(rep, "world", 0));
        try expectRecv(req, "world");
    }

    try std.testing.expectEqual(0, zmq_unbind(rep, endpoint.ptr));
    try expectErrno(c.ENOENT, zmq_unbind(rep, endpoint.ptr));
    try std.testing.expectEqual(0, zmq_disconnect(req, endpoint.ptr));
}

test "tcp: invalid connect addresses" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const s = zmq_socket(ctx, c.ZMQ_DEALER).?;
    defer _ = zmq_close(s);
    try expectErrno(c.EINVAL, zmq_connect(s, "tcp://localhost:*"));
    try expectErrno(c.EINVAL, zmq_connect(s, "tcp://localhost"));
    try expectErrno(c.EPROTONOSUPPORT, zmq_connect(s, "foo://localhost:5555"));
}

test "ipc: multipart messages survive the trip" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const push = zmq_socket(ctx, c.ZMQ_PUSH).?;
    const pull = zmq_socket(ctx, c.ZMQ_PULL).?;
    defer _ = zmq_close(push);
    defer _ = zmq_close(pull);

    try std.testing.expectEqual(0, zmq_bind(pull, "ipc://*"));
    var buf: [256]u8 = undefined;
    const endpoint = try lastEndpoint(pull, &buf);
    try std.testing.expect(std.mem.startsWith(u8, endpoint, "ipc://"));
    try std.testing.expectEqual(0, zmq_connect(push, endpoint.ptr));

    // Larger than the 8 KiB batch buffers, to exercise zero-copy paths.
    const big = try std.testing.allocator.alloc(u8, 100_000);
    defer std.testing.allocator.free(big);
    for (big, 0..) |*b, i| b.* = @truncate(i);
    try std.testing.expectEqual(1, sendStr(push, "a", c.ZMQ_SNDMORE));
    try std.testing.expectEqual(@as(c_int, @intCast(big.len)), zmq_send(push, big.ptr, big.len, 0));

    try expectRecv(pull, "a");
    var more: c_int = 0;
    var more_len: usize = @sizeOf(c_int);
    _ = zmq_getsockopt(pull, c.ZMQ_RCVMORE, &more, &more_len);
    try std.testing.expectEqual(1, more);
    const got = try std.testing.allocator.alloc(u8, big.len);
    defer std.testing.allocator.free(got);
    try std.testing.expectEqual(@as(c_int, @intCast(big.len)), zmq_recv(pull, got.ptr, got.len, 0));
    try std.testing.expectEqualSlices(u8, big, got);
}

test "stream: raw bytes with connect/disconnect notifications" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const server = zmq_socket(ctx, c.ZMQ_STREAM).?;
    const client = zmq_socket(ctx, c.ZMQ_STREAM).?;
    defer _ = zmq_close(server);
    try std.testing.expectEqual(0, zmq_bind(server, "tcp://127.0.0.1:*"));
    var buf: [256]u8 = undefined;
    const endpoint = try lastEndpoint(server, &buf);
    try std.testing.expectEqual(0, zmq_connect(client, endpoint.ptr));

    // The client learns its peer's id from the connect notification.
    var id: [256]u8 = undefined;
    const id_len = zmq_recv(client, &id, id.len, 0);
    try std.testing.expect(id_len > 0);
    try expectRecv(client, "");
    try std.testing.expectEqual(id_len, zmq_send(client, &id, @intCast(id_len), c.ZMQ_SNDMORE));
    try std.testing.expectEqual(3, sendStr(client, "raw", 0));

    // Server: connect notification, then the bytes, from the same peer.
    var sid: [256]u8 = undefined;
    const sid_len = zmq_recv(server, &sid, sid.len, 0);
    try std.testing.expect(sid_len > 0);
    try expectRecv(server, "");
    var sid2: [256]u8 = undefined;
    try std.testing.expectEqual(sid_len, zmq_recv(server, &sid2, sid2.len, 0));
    try std.testing.expectEqualSlices(u8, sid[0..@intCast(sid_len)], sid2[0..@intCast(sid_len)]);
    try expectRecv(server, "raw");

    // Closing the client: the server gets an empty message.
    _ = zmq_close(client);
    try std.testing.expect(zmq_recv(server, &sid2, sid2.len, 0) > 0);
    try expectRecv(server, "");
}

fn recvFrame(s: ?*anyopaque, buf: []u8) ![]u8 {
    const n = zmq_recv(s, buf.ptr, buf.len, 0);
    try std.testing.expect(n >= 0);
    return buf[0..@min(@as(usize, @intCast(n)), buf.len)];
}

/// Reads ZMQ_STREAM frames until a connection with a routing id other than
/// `old` opens; returns its routing id.
fn awaitStreamConnection(stream: ?*anyopaque, old: []const u8, id_buf: []u8) ![]u8 {
    while (true) {
        const id = try recvFrame(stream, id_buf);
        var data_buf: [256]u8 = undefined;
        const data = try recvFrame(stream, &data_buf);
        if (data.len == 0 and !std.mem.eql(u8, id, old)) return id;
    }
}

/// Sends a raw ZMTP 3.0 PLAIN greeting and HELLO on a ZMQ_STREAM connection.
fn sendPlainHello(stream: ?*anyopaque, id: []const u8) !void {
    const greeting = "\xff" ++ @as([8]u8, @splat(0)) ++ "\x7f\x03\x00" ++ "PLAIN" ++ @as([15 + 32]u8, @splat(0));
    const hello = "\x05HELLO\x05admin\x06secret";
    const bytes = greeting ++ [_]u8{ 0x04, hello.len } ++ hello;
    try std.testing.expectEqual(@as(c_int, @intCast(id.len)), zmq_send(stream, id.ptr, id.len, c.ZMQ_SNDMORE));
    try std.testing.expectEqual(@as(c_int, bytes.len), zmq_send(stream, bytes, bytes.len, 0));
}

/// Reads a ZAP request on a ROUTER handler; returns the handler-side
/// routing id of the requesting connection.
fn recvZapRequest(handler: ?*anyopaque, id_buf: []u8) ![]u8 {
    const id = try recvFrame(handler, id_buf);
    var more: c_int = 1;
    while (more != 0) {
        var buf: [256]u8 = undefined;
        _ = try recvFrame(handler, &buf);
        var size: usize = @sizeOf(c_int);
        try std.testing.expectEqual(0, zmq_getsockopt(handler, c.ZMQ_RCVMORE, &more, &size));
    }
    return id;
}

fn sendZapReply(handler: ?*anyopaque, id: []const u8, status: []const u8) !void {
    try std.testing.expectEqual(@as(c_int, @intCast(id.len)), zmq_send(handler, id.ptr, id.len, c.ZMQ_SNDMORE));
    // Delimiter, version, request id, status code and text, user id, metadata.
    const frames = [_][]const u8{ "", "1.0", "1", status, "", "", "" };
    for (frames, 0..) |frame, i|
        try std.testing.expect(zmq_send(handler, frame.ptr, frame.len, if (i + 1 < frames.len) c.ZMQ_SNDMORE else 0) >= 0);
}

test "a ZAP reply for a dropped connection does not reach the reconnection" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const handler = zmq_socket(ctx, c.ZMQ_ROUTER).?;
    const peer = zmq_socket(ctx, c.ZMQ_STREAM).?;
    const server = zmq_socket(ctx, c.ZMQ_DEALER).?;
    defer for ([_]?*anyopaque{ server, peer, handler }) |s| {
        _ = zmq_close(s);
    };
    const zero: c_int = 0;
    const one: c_int = 1;
    const timeout: c_int = 5000;
    for ([_]?*anyopaque{ server, peer, handler }) |s| {
        _ = zmq_setsockopt(s, c.ZMQ_LINGER, &zero, @sizeOf(c_int));
        _ = zmq_setsockopt(s, c.ZMQ_RCVTIMEO, &timeout, @sizeOf(c_int));
    }
    try std.testing.expectEqual(0, zmq_bind(handler, "inproc://zeromq.zap.01"));
    try std.testing.expectEqual(0, zmq_bind(peer, "tcp://127.0.0.1:*"));
    var ep_buf: [256]u8 = undefined;
    const endpoint = try lastEndpoint(peer, &ep_buf);

    // The PLAIN server is the connecting side, so it reconnects.
    try std.testing.expectEqual(0, zmq_setsockopt(server, c.ZMQ_PLAIN_SERVER, &one, @sizeOf(c_int)));
    try std.testing.expectEqual(0, zmq_connect(server, endpoint.ptr));

    var id1_buf: [256]u8 = undefined;
    const id1 = try awaitStreamConnection(peer, "", &id1_buf);
    try sendPlainHello(peer, id1);
    var zap1_buf: [256]u8 = undefined;
    const zap1 = try recvZapRequest(handler, &zap1_buf);

    // Drop the connection while its ZAP request is pending, and wait for the
    // reconnection; its greeting is held back, so it has no mechanism yet.
    try std.testing.expectEqual(@as(c_int, @intCast(id1.len)), zmq_send(peer, id1.ptr, id1.len, c.ZMQ_SNDMORE));
    try std.testing.expectEqual(0, zmq_send(peer, "", 0, 0));
    var id2_buf: [256]u8 = undefined;
    const id2 = try awaitStreamConnection(peer, id1, &id2_buf);

    // The stale approval must go nowhere, and the new handshake must make
    // its own request: denying that one yields ERROR, not READY.
    try sendZapReply(handler, zap1, "200");
    settle();
    try sendPlainHello(peer, id2);
    var zap2_buf: [256]u8 = undefined;
    const zap2 = try recvZapRequest(handler, &zap2_buf);
    try std.testing.expect(!std.mem.eql(u8, zap1, zap2));
    try sendZapReply(handler, zap2, "400");

    // The server's greeting, then a command frame.
    var reply: [512]u8 = undefined;
    var got: usize = 0;
    const err_cmd = "^RROR\x03400"; // libzmq's spelling (see plain_mechanism.zig)
    while (got < 64 + 2 + err_cmd.len) {
        var id_buf: [256]u8 = undefined;
        try std.testing.expectEqualStrings(id2, try recvFrame(peer, &id_buf));
        got += (try recvFrame(peer, reply[got..])).len;
    }
    try std.testing.expectEqualStrings(err_cmd, reply[66..][0..err_cmd.len]);
}

test "thread-safe sockets: one thread blocks in recv while another sends" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const server = zmq_socket(ctx, c.ZMQ_SERVER).?;
    const client = zmq_socket(ctx, c.ZMQ_CLIENT).?;
    defer for ([_]?*anyopaque{ client, server }) |s| {
        _ = zmq_close(s);
    };
    var flag: c_int = 0;
    var size: usize = @sizeOf(c_int);
    try std.testing.expectEqual(0, zmq_getsockopt(client, c.ZMQ_THREAD_SAFE, &flag, &size));
    try std.testing.expectEqual(1, flag);
    var fd: c.zmq_fd_t = 0;
    size = @sizeOf(c.zmq_fd_t);
    try expectErrno(c.EINVAL, zmq_getsockopt(client, c.ZMQ_FD, &fd, &size));
    try expectErrno(c.EINVAL, sendStr(client, "part", c.ZMQ_SNDMORE));

    try std.testing.expectEqual(0, zmq_bind(server, "inproc://thread-safe"));
    try std.testing.expectEqual(0, zmq_connect(client, "inproc://thread-safe"));

    // The receiver blocks on the client while this thread keeps using it.
    const Receiver = struct {
        fn run(arg: ?*anyopaque) callconv(.c) void {
            const s = arg.?;
            for (0..100) |_| {
                var buf: [16]u8 = undefined;
                if (zmq_recv(s, &buf, buf.len, 0) != 5) @panic("recv");
            }
        }
    };
    const thread = zmq_threadstart(Receiver.run, client).?;
    for (0..100) |_| {
        try std.testing.expectEqual(4, sendStr(client, "ping", 0));
        var msg: Msg = undefined;
        try std.testing.expectEqual(0, zmq_msg_init(&msg));
        try std.testing.expectEqual(4, zmq_msg_recv(&msg, server, 0));
        const id = zmq_msg_routing_id(&msg);
        try std.testing.expect(id != 0);
        try std.testing.expectEqual(0, zmq_msg_close(&msg));
        try std.testing.expectEqual(0, zmq_msg_init_size(&msg, 5));
        @memcpy(@as([*]u8, @ptrCast(zmq_msg_data(&msg)))[0..5], "reply");
        try std.testing.expectEqual(0, zmq_msg_set_routing_id(&msg, id));
        try std.testing.expectEqual(5, zmq_msg_send(&msg, server, 0));
    }
    zmq_threadclose(thread);

    // A reply to an unknown peer.
    var msg: Msg = undefined;
    try std.testing.expectEqual(0, zmq_msg_init_size(&msg, 1));
    try std.testing.expectEqual(0, zmq_msg_set_routing_id(&msg, 0xdead));
    try expectErrno(c.EHOSTUNREACH, zmq_msg_send(&msg, server, 0));
    try std.testing.expectEqual(0, zmq_msg_close(&msg));
}

test "radio/dish: a long group fanned out to several dishes is freed once" {
    // Report leaked messages and groups.
    const prev = zmq.msg.allocator;
    zmq.msg.allocator = std.testing.allocator;
    defer zmq.msg.allocator = prev;
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const radio = zmq_socket(ctx, c.ZMQ_RADIO).?;
    const dishes = [_]?*anyopaque{ zmq_socket(ctx, c.ZMQ_DISH).?, zmq_socket(ctx, c.ZMQ_DISH).?, zmq_socket(ctx, c.ZMQ_DISH).? };
    defer {
        for (dishes) |d| _ = zmq_close(d);
        _ = zmq_close(radio);
    }
    // Longer than the 14 bytes kept inside a message.
    const group = "a-group-name-longer-than-14";
    try std.testing.expectEqual(0, zmq_bind(radio, "inproc://radio-dish"));
    try std.testing.expectEqual(0, zmq_bind(radio, "tcp://127.0.0.1:*"));
    var endpoint: [64]u8 = undefined;
    var size: usize = endpoint.len;
    try std.testing.expectEqual(0, zmq_getsockopt(radio, c.ZMQ_LAST_ENDPOINT, &endpoint, &size));
    for (dishes, 0..) |d, i| {
        try std.testing.expectEqual(0, zmq_join(d, group));
        try std.testing.expectEqual(0, zmq_join(d, "other"));
        // Two dishes over inproc, one over TCP (radio and dish sessions).
        const rc = if (i < 2) zmq_connect(d, "inproc://radio-dish") else zmq_connect(d, @ptrCast(&endpoint));
        try std.testing.expectEqual(0, rc);
    }
    try expectErrno(c.EINVAL, zmq_join(dishes[0], group));
    try expectErrno(c.ENOTSUP, zmq_join(radio, group));

    // Joins reach the radio asynchronously: send until all dishes got one.
    var got: [dishes.len]bool = @splat(false);
    var rounds: usize = 0;
    while (std.mem.indexOfScalar(bool, &got, false) != null) : (rounds += 1) {
        try std.testing.expect(rounds < 500);
        // A small (by-value) and a large (shared payload) body.
        for ([_]usize{ 5, 200 }) |len| {
            var msg: Msg = undefined;
            try std.testing.expectEqual(0, zmq_msg_init_size(&msg, len));
            @memset(@as([*]u8, @ptrCast(zmq_msg_data(&msg)))[0..len], 'x');
            try std.testing.expectEqual(0, zmq_msg_set_group(&msg, group));
            try std.testing.expectEqual(@as(c_int, @intCast(len)), zmq_msg_send(&msg, radio, 0));
        }
        _ = usleep(2 * std.time.us_per_ms);
        for (dishes, &got) |d, *g| {
            while (true) {
                var msg: Msg = undefined;
                _ = zmq_msg_init(&msg);
                defer _ = zmq_msg_close(&msg);
                if (zmq_msg_recv(&msg, d, c.ZMQ_DONTWAIT) < 0) break;
                try std.testing.expectEqualStrings(group, std.mem.span(zmq_msg_group(&msg)));
                g.* = true;
            }
        }
    }
    try std.testing.expectEqual(0, zmq_leave(dishes[0], group));
    try expectErrno(c.EINVAL, zmq_leave(dishes[0], group));
}

/// A self-signed P-256 certificate for "zeromq.org", valid until 2126, and
/// its key (generated with openssl for this test).
const test_wss_cert =
    \\-----BEGIN CERTIFICATE-----
    \\MIIBdzCCAR2gAwIBAgIUR8I+OS3+C1SyMgQE91CNvlzKsR8wCgYIKoZIzj0EAwIw
    \\FTETMBEGA1UEAwwKemVyb21xLm9yZzAgFw0yNjEyMTIyMTE0NTlaGA8yMTI2MTEx
    \\ODIxMTQ1OVowFTETMBEGA1UEAwwKemVyb21xLm9yZzBZMBMGByqGSM49AgEGCCqG
    \\SM49AwEHA0IABOG2QLS/HJ08YzPFhpDKkshRYf/eMqhGmFlycB4/LkFgPMi6rkMG
    \\4h7XrEsjPp1K935X4VBlTJmKeKZEDkdubtajSTBHMB0GA1UdDgQWBBSFvO2c2SNo
    \\EoOrt1VRrytqJdtFfzAPBgNVHRMBAf8EBTADAQH/MBUGA1UdEQQOMAyCCnplcm9t
    \\cS5vcmcwCgYIKoZIzj0EAwIDSAAwRQIhAKp7PXhFy5vWOt6Rwx17RPGocKPdOchQ
    \\R4JzTqrAK0uhAiB8dBYboCsF8iCqKZk1j7Sj02kkYKU/Wc+LtWjfY6fwSA==
    \\-----END CERTIFICATE-----
;
const test_wss_key =
    \\-----BEGIN PRIVATE KEY-----
    \\MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgv0ntIYUXtlN816Mx
    \\H+JVabSemMCJ3Y3s+7/Vf4/oQfKhRANCAAThtkC0vxydPGMzxYaQypLIUWH/3jKo
    \\RphZcnAePy5BYDzIuq5DBuIe16xLIz6dSvd+V+FQZUyZinimRA5Hbm7W
    \\-----END PRIVATE KEY-----
;

test "wss: certificates and hostnames are checked" {
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const server = zmq_socket(ctx, c.ZMQ_PULL).?;
    defer _ = zmq_close(server);

    if (zmq_has("WSS") == 0) {
        try expectErrno(c.EPROTONOSUPPORT, zmq_bind(server, "wss://127.0.0.1:*"));
        return;
    }
    // A server needs a certificate and key.
    try expectErrno(c.EINVAL, zmq_bind(server, "wss://127.0.0.1:*"));
    try std.testing.expectEqual(0, zmq_setsockopt(server, c.ZMQ_WSS_CERT_PEM, test_wss_cert, test_wss_cert.len));
    try expectErrno(c.EINVAL, zmq_bind(server, "wss://127.0.0.1:*"));
    try std.testing.expectEqual(0, zmq_setsockopt(server, c.ZMQ_WSS_KEY_PEM, test_wss_key, test_wss_key.len));
    try std.testing.expectEqual(0, zmq_bind(server, "wss://127.0.0.1:*/path"));
    var endpoint: [64]u8 = undefined;
    var size: usize = endpoint.len;
    try std.testing.expectEqual(0, zmq_getsockopt(server, c.ZMQ_LAST_ENDPOINT, &endpoint, &size));
    try std.testing.expect(std.mem.startsWith(u8, &endpoint, "wss://127.0.0.1:"));
    var timeout: c_int = 300;
    try std.testing.expectEqual(0, zmq_setsockopt(server, c.ZMQ_RCVTIMEO, &timeout, @sizeOf(c_int)));

    const Case = struct { trust: bool, hostname: ?[]const u8, ok: bool };
    for ([_]Case{
        .{ .trust = true, .hostname = "zeromq.org", .ok = true },
        // Nobody vouches for the certificate.
        .{ .trust = false, .hostname = "zeromq.org", .ok = false },
        // The certificate is for another name.
        .{ .trust = true, .hostname = "example.org", .ok = false },
        // No hostname: the name isn't checked (as in libzmq).
        .{ .trust = true, .hostname = null, .ok = true },
    }) |case| {
        const client = zmq_socket(ctx, c.ZMQ_PUSH).?;
        defer _ = zmq_close(client);
        var zero: c_int = 0;
        try std.testing.expectEqual(0, zmq_setsockopt(client, c.ZMQ_LINGER, &zero, @sizeOf(c_int)));
        if (case.trust) try std.testing.expectEqual(0, zmq_setsockopt(client, c.ZMQ_WSS_TRUST_PEM, test_wss_cert, test_wss_cert.len));
        if (case.hostname) |h| try std.testing.expectEqual(0, zmq_setsockopt(client, c.ZMQ_WSS_HOSTNAME, h.ptr, h.len));
        try std.testing.expectEqual(0, zmq_connect(client, @ptrCast(&endpoint)));
        try std.testing.expectEqual(5, sendStr(client, "hello", 0));
        var buf: [16]u8 = undefined;
        const n = zmq_recv(server, &buf, buf.len, 0);
        if (case.ok) {
            try std.testing.expectEqual(5, n);
            try std.testing.expectEqualStrings("hello", buf[0..5]);
        } else {
            try expectErrno(c.EAGAIN, n);
        }
        try std.testing.expectEqual(0, zmq_disconnect(client, @ptrCast(&endpoint)));
    }
}

test "the first int behind a socket handle is not a file descriptor" {
    // czmq's zsock_resolve reads it as one and treats the pointer as an fd
    // if getsockopt() works or says ENOTSOCK (as for stdin's 0).
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const s = zmq_socket(ctx, c.ZMQ_PAIR).?;
    defer _ = zmq_close(s);
    const first: *const c_int = @ptrCast(@alignCast(s));
    var sock_type: c_int = 0;
    var len: std.c.socklen_t = @sizeOf(c_int);
    try std.testing.expectEqual(@as(c_int, -1), std.c.getsockopt(first.*, std.posix.SOL.SOCKET, std.posix.SO.TYPE, @ptrCast(&sock_type), &len));
    try std.testing.expectEqual(@as(c_int, @backingInt(std.posix.E.BADF)), err.errno());
}

test "ws: bare ZWS2.0 peers get pongs and close echoes" {
    // What browsers speak (they can't offer "ZWS2.0/NULL": subprotocols are
    // HTTP tokens). A ZMQ_STREAM socket plays the browser over raw TCP.
    const ctx = zmq_ctx_new().?;
    defer _ = zmq_ctx_term(ctx);
    const server = zmq_socket(ctx, c.ZMQ_PUB).?;
    defer _ = zmq_close(server);
    const browser = zmq_socket(ctx, c.ZMQ_STREAM).?;
    defer _ = zmq_close(browser);
    var timeout: c_int = 2000;
    try std.testing.expectEqual(0, zmq_setsockopt(browser, c.ZMQ_RCVTIMEO, &timeout, @sizeOf(c_int)));

    try std.testing.expectEqual(0, zmq_bind(server, "ws://127.0.0.1:*"));
    var endpoint: [64]u8 = undefined;
    var size: usize = endpoint.len;
    try std.testing.expectEqual(0, zmq_getsockopt(server, c.ZMQ_LAST_ENDPOINT, &endpoint, &size));
    // ws://127.0.0.1:port/ -> tcp://127.0.0.1:port
    const ws_ep = std.mem.sliceTo(&endpoint, 0);
    var tcp_buf: [64]u8 = undefined;
    const tcp_ep = try std.fmt.bufPrintSentinel(&tcp_buf, "tcp://{s}", .{ws_ep["ws://".len .. ws_ep.len - 1]}, 0);
    try std.testing.expectEqual(0, zmq_connect(browser, tcp_ep.ptr));

    var id_buf: [256]u8 = undefined;
    const id = try awaitStreamConnection(browser, "", &id_buf);
    const Wire = struct {
        fn send(s: ?*anyopaque, peer: []const u8, bytes: []const u8) !void {
            try std.testing.expectEqual(@as(c_int, @intCast(peer.len)), zmq_send(s, peer.ptr, peer.len, c.ZMQ_SNDMORE));
            try std.testing.expectEqual(@as(c_int, @intCast(bytes.len)), zmq_send(s, bytes.ptr, bytes.len, 0));
        }
        /// Reads until `want` has arrived; empty: until the peer closes.
        fn expect(s: ?*anyopaque, want: []const u8) !void {
            var got: [1024]u8 = undefined;
            var n: usize = 0;
            while (true) {
                var peer: [256]u8 = undefined;
                _ = try recvFrame(s, &peer);
                const data = try recvFrame(s, got[n..]);
                if (data.len == 0) return std.testing.expectEqual(@as(usize, 0), want.len);
                n += data.len;
                if (want.len > 0 and std.mem.endsWith(u8, got[0..n], want)) return;
            }
        }
    };
    try Wire.send(browser, id, "GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: ZWS2.0\r\n" ++
        "Sec-WebSocket-Version: 13\r\n\r\n");
    // The 101 response, then the server's (empty) routing id.
    try Wire.expect(browser, "Sec-WebSocket-Protocol: ZWS2.0\r\n\r\n\x82\x01\x00");
    // Masked frames with a zero key: our routing id, a ping, a close.
    try Wire.send(browser, id, "\x82\x81\x00\x00\x00\x00\x00");
    try Wire.send(browser, id, "\x89\x80\x00\x00\x00\x00");
    try Wire.expect(browser, "\x8a\x00");
    try Wire.send(browser, id, "\x88\x82\x00\x00\x00\x00\x03\xe8");
    try Wire.expect(browser, "\x88\x02\x03\xe8");
    // Then the server closes the connection.
    try Wire.expect(browser, "");
}
