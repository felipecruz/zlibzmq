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

/// Placeholder for functions not implemented yet.
fn notImplemented(comptime T: type) T {
    return fail(T, error.NotSup);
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
    const socket: *zmq.SocketBase = @ptrCast(@alignCast(p orelse return null));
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
    return context.createSocket(socket_type) catch |e| fail(?*anyopaque, e);
}
pub fn zmq_close(s: ?*anyopaque) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    socket.close();
    return 0;
}
pub fn zmq_setsockopt(s: ?*anyopaque, option: c_int, optval: ?*const anyopaque, optvallen: usize) callconv(.c) c_int {
    const socket = asSocket(s) orelse return fail(c_int, error.NotSock);
    const bytes: []const u8 = if (optval) |p| @as([*]const u8, @ptrCast(p))[0..optvallen] else &.{};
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
    _ = .{ s, addr, events };
    return notImplemented(c_int);
}
pub fn zmq_socket_monitor_versioned(s: ?*anyopaque, addr: [*c]const u8, events: u64, event_version: c_int, socket_type: c_int) callconv(.c) c_int {
    _ = .{ s, addr, events, event_version, socket_type };
    return notImplemented(c_int);
}
pub fn zmq_socket_monitor_pipes_stats(s: ?*anyopaque) callconv(.c) c_int {
    _ = s;
    return notImplemented(c_int);
}
pub fn zmq_socket_get_peer_state(s: ?*anyopaque, routing_id: ?*const anyopaque, routing_id_size: usize) callconv(.c) c_int {
    _ = .{ s, routing_id, routing_id_size };
    return notImplemented(c_int);
}
pub fn zmq_join(s: ?*anyopaque, group: [*c]const u8) callconv(.c) c_int {
    _ = .{ s, group };
    return notImplemented(c_int);
}
pub fn zmq_leave(s: ?*anyopaque, group: [*c]const u8) callconv(.c) c_int {
    _ = .{ s, group };
    return notImplemented(c_int);
}
pub fn zmq_connect_peer(s: ?*anyopaque, addr: [*c]const u8) callconv(.c) u32 {
    _ = .{ s, addr };
    return notImplemented(u32);
}
pub fn zmq_disconnect_peer(s: ?*anyopaque, routing_id: u32) callconv(.c) c_int {
    _ = .{ s, routing_id };
    return notImplemented(c_int);
}

// ---------------------------------------------------------------------------
// Polling, proxy

pub fn zmq_poll(items: [*c]c.zmq_pollitem_t, nitems: c_int, timeout: c_long) callconv(.c) c_int {
    _ = .{ items, nitems, timeout };
    return notImplemented(c_int);
}
pub fn zmq_ppoll(items: [*c]c.zmq_pollitem_t, nitems: c_int, timeout: c_long, sigmask: [*c]const c.sigset_t) callconv(.c) c_int {
    _ = .{ items, nitems, timeout, sigmask };
    return notImplemented(c_int);
}
pub fn zmq_proxy(frontend: ?*anyopaque, backend: ?*anyopaque, capture: ?*anyopaque) callconv(.c) c_int {
    _ = .{ frontend, backend, capture };
    return notImplemented(c_int);
}
pub fn zmq_proxy_steerable(frontend: ?*anyopaque, backend: ?*anyopaque, capture: ?*anyopaque, control: ?*anyopaque) callconv(.c) c_int {
    _ = .{ frontend, backend, capture, control };
    return notImplemented(c_int);
}
pub fn zmq_device(device_type: c_int, frontend: ?*anyopaque, backend: ?*anyopaque) callconv(.c) c_int {
    _ = device_type;
    return zmq_proxy(frontend, backend, null);
}

pub fn zmq_poller_new() callconv(.c) ?*anyopaque {
    return notImplemented(?*anyopaque);
}
pub fn zmq_poller_destroy(poller_p: [*c]?*anyopaque) callconv(.c) c_int {
    _ = poller_p;
    return notImplemented(c_int);
}
pub fn zmq_poller_size(poller: ?*anyopaque) callconv(.c) c_int {
    _ = poller;
    return notImplemented(c_int);
}
pub fn zmq_poller_add(poller: ?*anyopaque, s: ?*anyopaque, user_data: ?*anyopaque, events: c_short) callconv(.c) c_int {
    _ = .{ poller, s, user_data, events };
    return notImplemented(c_int);
}
pub fn zmq_poller_modify(poller: ?*anyopaque, s: ?*anyopaque, events: c_short) callconv(.c) c_int {
    _ = .{ poller, s, events };
    return notImplemented(c_int);
}
pub fn zmq_poller_remove(poller: ?*anyopaque, s: ?*anyopaque) callconv(.c) c_int {
    _ = .{ poller, s };
    return notImplemented(c_int);
}
pub fn zmq_poller_wait(poller: ?*anyopaque, event: [*c]c.zmq_poller_event_t, timeout: c_long) callconv(.c) c_int {
    _ = .{ poller, event, timeout };
    return notImplemented(c_int);
}
pub fn zmq_poller_wait_all(poller: ?*anyopaque, events: [*c]c.zmq_poller_event_t, n_events: c_int, timeout: c_long) callconv(.c) c_int {
    _ = .{ poller, events, n_events, timeout };
    return notImplemented(c_int);
}
pub fn zmq_poller_fd(poller: ?*anyopaque, fd: [*c]c.zmq_fd_t) callconv(.c) c_int {
    _ = .{ poller, fd };
    return notImplemented(c_int);
}
pub fn zmq_poller_add_fd(poller: ?*anyopaque, fd: c.zmq_fd_t, user_data: ?*anyopaque, events: c_short) callconv(.c) c_int {
    _ = .{ poller, fd, user_data, events };
    return notImplemented(c_int);
}
pub fn zmq_poller_modify_fd(poller: ?*anyopaque, fd: c.zmq_fd_t, events: c_short) callconv(.c) c_int {
    _ = .{ poller, fd, events };
    return notImplemented(c_int);
}
pub fn zmq_poller_remove_fd(poller: ?*anyopaque, fd: c.zmq_fd_t) callconv(.c) c_int {
    _ = .{ poller, fd };
    return notImplemented(c_int);
}

// ---------------------------------------------------------------------------
// Timers

pub fn zmq_timers_new() callconv(.c) ?*anyopaque {
    return notImplemented(?*anyopaque);
}
pub fn zmq_timers_destroy(timers_p: [*c]?*anyopaque) callconv(.c) c_int {
    _ = timers_p;
    return notImplemented(c_int);
}
pub fn zmq_timers_add(timers: ?*anyopaque, interval: usize, handler: ?*const c.zmq_timer_fn, arg: ?*anyopaque) callconv(.c) c_int {
    _ = .{ timers, interval, handler, arg };
    return notImplemented(c_int);
}
pub fn zmq_timers_cancel(timers: ?*anyopaque, timer_id: c_int) callconv(.c) c_int {
    _ = .{ timers, timer_id };
    return notImplemented(c_int);
}
pub fn zmq_timers_set_interval(timers: ?*anyopaque, timer_id: c_int, interval: usize) callconv(.c) c_int {
    _ = .{ timers, timer_id, interval };
    return notImplemented(c_int);
}
pub fn zmq_timers_reset(timers: ?*anyopaque, timer_id: c_int) callconv(.c) c_int {
    _ = .{ timers, timer_id };
    return notImplemented(c_int);
}
pub fn zmq_timers_timeout(timers: ?*anyopaque) callconv(.c) c_long {
    _ = timers;
    return notImplemented(c_long);
}
pub fn zmq_timers_execute(timers: ?*anyopaque) callconv(.c) c_int {
    _ = timers;
    return notImplemented(c_int);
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

pub fn zmq_curve_keypair(public_key: [*c]u8, secret_key: [*c]u8) callconv(.c) c_int {
    _ = .{ public_key, secret_key };
    return notImplemented(c_int);
}
pub fn zmq_curve_public(public_key: [*c]u8, secret_key: [*c]const u8) callconv(.c) c_int {
    _ = .{ public_key, secret_key };
    return notImplemented(c_int);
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
