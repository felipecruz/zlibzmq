// SPDX-License-Identifier: MPL-2.0
//! One outgoing TCP or IPC connection attempt (libzmq's
//! stream_connecter_base_t with tcp_connecter_t / ipc_connecter_t). A child
//! of its session: on success it hands an engine to the session and
//! terminates; on failure it retries after ZMQ_RECONNECT_IVL (with jitter,
//! or exponential backoff up to ZMQ_RECONNECT_IVL_MAX).
//! Diagrams: src/io/README.md.

const std = @import("std");
const c = @import("zmq_h");
const sys = @import("sys");
const err = @import("../core/err.zig");
const fd_ = @import("../os/fd.zig");
const random = @import("../core/random.zig");
const Object = @import("../actor/object.zig").Object;
const Own = @import("../actor/own.zig").Own;
const Command = @import("../actor/command.zig").Command;
const IoThread = @import("../actor/io_thread.zig").IoThread;
const Poller = @import("../poll/poller.zig");
const Options = @import("../sock/options.zig").Options;
const SocketBase = @import("../sock/socket_base.zig").SocketBase;
const net = @import("../net/net.zig");
const Address = @import("../net/address.zig").Address;
const EndpointPair = @import("endpoint.zig").EndpointPair;
const Session = @import("session.zig").Session;
const StreamEngine = @import("stream_engine.zig").StreamEngine;

const Fd = fd_.Fd;

const reconnect_timer_id = 1;
const connect_timer_id = 2;

pub const Connecter = struct {
    own: Own,
    io_thread: *IoThread,
    session: *Session,
    socket: *SocketBase,
    /// Owned by the session.
    addr: *Address,
    /// "tcp://host:port" as given by the user (owned).
    endpoint: []u8,
    s: Fd = fd_.retired,
    handle: ?Poller.Handle = null,
    /// Wait a reconnect interval before the first attempt (reconnects).
    delayed_start: bool,
    reconnect_timer_started: bool = false,
    connect_timer_started: bool = false,
    /// Current backoff interval; -1 before the first retry.
    current_reconnect_ivl: i32 = -1,

    pub fn fromObject(o: *Object) *Connecter {
        return fromOwn(@fieldParentPtr("object", o));
    }

    pub fn fromOwn(o: *Own) *Connecter {
        return @fieldParentPtr("own", o);
    }

    fn allocator(self: *const Connecter) std.mem.Allocator {
        return self.own.object.ctx.allocator;
    }

    fn options(self: *Connecter) *Options {
        return &self.own.options;
    }

    fn poller(self: *Connecter) *Poller {
        return &self.io_thread.poller;
    }

    pub fn create(io_thread: *IoThread, session: *Session, opts: Options, addr: *Address, delayed_start: bool) error{NoMem}!*Connecter {
        const ctx = io_thread.object.ctx;
        const self = ctx.allocator.create(Connecter) catch return error.NoMem;
        errdefer ctx.allocator.destroy(self);
        self.* = .{
            .own = .{ .object = .{ .ctx = ctx, .tid = io_thread.object.tid, .kind = .connecter }, .options = opts },
            .io_thread = io_thread,
            .session = session,
            .socket = session.getSocket(),
            .addr = addr,
            .endpoint = try addr.toString(ctx.allocator),
            .delayed_start = delayed_start,
        };
        self.own.options.linger.store(opts.linger.load(.acquire), .release);
        return self;
    }

    pub fn destroy(self: *Connecter) void {
        std.debug.assert(!self.reconnect_timer_started and !self.connect_timer_started);
        std.debug.assert(self.handle == null and self.s == fd_.retired);
        const a = self.allocator();
        a.free(self.endpoint);
        self.own.deinit();
        a.destroy(self);
    }

    fn pair(self: *Connecter) EndpointPair {
        return EndpointPair.unconnectedConnect(self.endpoint);
    }

    // --- commands -------------------------------------------------------------

    pub fn processCommand(self: *Connecter, cmd: Command) void {
        switch (cmd.args) {
            .plug => {
                if (self.delayed_start) self.addReconnectTimer() else self.startConnecting();
                self.own.processSeqnum();
            },
            .own => |child| {
                self.own.processOwn(child);
                self.own.processSeqnum();
            },
            .term_req => |child| self.own.processTermReq(child),
            .term => |linger| self.processTerm(linger),
            .term_ack => self.own.processTermAck(),
            else => unreachable,
        }
    }

    pub fn processTerm(self: *Connecter, linger: i32) void {
        if (self.connect_timer_started) {
            self.poller().cancelTimer(self.sink(), connect_timer_id);
            self.connect_timer_started = false;
        }
        if (self.reconnect_timer_started) {
            self.poller().cancelTimer(self.sink(), reconnect_timer_id);
            self.reconnect_timer_started = false;
        }
        if (self.handle != null) self.rmHandle();
        if (self.s != fd_.retired) self.close();
        self.own.processTerm(linger);
    }

    // --- connecting -------------------------------------------------------------

    fn startConnecting(self: *Connecter) void {
        if (self.open()) |_| {
            // Connected synchronously (e.g. IPC, or loopback).
            self.handle = self.poller().addFd(self.s, self.sink()) catch @panic("out of memory");
            self.outEvent();
        } else |e| switch (e) {
            error.InProgress => {
                self.handle = self.poller().addFd(self.s, self.sink()) catch @panic("out of memory");
                self.poller().setPollout(self.handle.?);
                self.socket.eventValue(c.ZMQ_EVENT_CONNECT_DELAYED, self.pair(), @intCast(err.toErrno(e)));
                if (self.addr.protocol == .tcp) self.addConnectTimer();
            },
            else => {
                if (self.s != fd_.retired) self.close();
                // IPC: after zmq_disconnect, a refused connect is final.
                if (self.addr.protocol == .ipc and e == error.ConnRefused and
                    self.options().reconnect_stop & c.ZMQ_RECONNECT_STOP_AFTER_DISCONNECT != 0 and
                    self.socket.disconnected) return;
                self.addReconnectTimer();
            },
        }
    }

    /// Starts a non-blocking connect; error.InProgress if it is pending.
    fn open(self: *Connecter) err.Error!void {
        std.debug.assert(self.s == fd_.retired);
        switch (self.addr.protocol) {
            .tcp => {
                // Resolve on every attempt, so DNS changes are picked up.
                var addr: net.TcpAddress = .init();
                self.s = try net.tcp.tcpOpenSocket(self.addr.address, net.socketParams(self.options()), false, true, &addr);
                try fd_.setNonBlocking(self.s);
                if (addr.hasSrcAddr()) {
                    try net.setReuseAddr(self.s);
                    try net.ip.bind(self.s, addr.srcAddr(), addr.srcAddrlen());
                }
                return connectErr(net.ip.connect(self.s, addr.addr(), addr.addrlen()));
            },
            .ipc => {
                var addr: net.IpcAddress = .init();
                try addr.resolve(self.addr.address);
                self.s = try net.ip.openSocket(sys.AF_UNIX, sys.SOCK_STREAM, 0);
                try fd_.setNonBlocking(self.s);
                return connectErr(net.ip.connect(self.s, addr.addr(), addr.addrlen()));
            },
        }
    }

    /// An interrupted connect continues in the background.
    fn connectErr(result: err.Error!void) err.Error!void {
        result catch |e| return if (e == error.Intr) error.InProgress else e;
    }

    /// The connect finished (successfully or not).
    fn outEvent(self: *Connecter) void {
        if (self.connect_timer_started) {
            self.poller().cancelTimer(self.sink(), connect_timer_id);
            self.connect_timer_started = false;
        }
        self.rmHandle();
        const fd = self.connect() catch |e| {
            if (self.addr.protocol == .tcp and e == error.ConnRefused and
                self.options().reconnect_stop & c.ZMQ_RECONNECT_STOP_CONN_REFUSED != 0)
            {
                self.own.object.sendConnFailed(&self.session.own);
                self.close();
                self.own.terminate();
                return;
            }
            self.close();
            self.addReconnectTimer();
            return;
        };
        if (self.addr.protocol == .tcp) {
            self.tuneSocket(fd) catch {
                // Put the fd back so close() reports it.
                self.s = fd;
                self.close();
                self.addReconnectTimer();
                return;
            };
        }
        self.createEngine(fd);
    }

    /// Takes the connected fd, or returns the connect error.
    fn connect(self: *Connecter) err.Error!Fd {
        var e: c_int = 0;
        var len: sys.socklen_t = @sizeOf(c_int);
        if (sys.getsockopt(self.s, sys.SOL_SOCKET, sys.SO_ERROR, &e, &len) == -1) e = err.errno();
        if (e != 0) return err.fromErrno(e);
        const fd = self.s;
        self.s = fd_.retired;
        return fd;
    }

    fn tuneSocket(self: *Connecter, fd: Fd) err.Error!void {
        const o = self.options();
        try net.tcp.tuneTcpSocket(fd);
        try net.tcp.tuneTcpKeepalives(fd, o.tcp_keepalive, o.tcp_keepalive_cnt, o.tcp_keepalive_idle, o.tcp_keepalive_intvl);
        try net.tcp.tuneTcpMaxrt(fd, o.tcp_maxrt);
    }

    fn createEngine(self: *Connecter, fd: Fd) void {
        const a = self.allocator();
        const local = net.socketName(a, if (self.addr.protocol == .tcp) .tcp else .ipc, fd, .local) catch @panic("out of memory");
        const remote = a.dupe(u8, self.endpoint) catch @panic("out of memory");
        const engine = StreamEngine.create(a, fd, &self.own.options, .{ .local = local, .remote = remote, .kind = .connect }) catch @panic("out of memory");
        const ep = engine.endpoint;
        self.own.object.sendAttach(self.session, engine, true);
        // Our job is done.
        self.own.terminate();
        self.socket.eventValue(c.ZMQ_EVENT_CONNECTED, ep, @intCast(fd));
    }

    fn rmHandle(self: *Connecter) void {
        self.poller().rmFd(self.handle.?);
        self.handle = null;
    }

    fn close(self: *Connecter) void {
        if (self.s == fd_.retired) return;
        const fd = self.s;
        fd_.close(fd);
        self.s = fd_.retired;
        self.socket.eventValue(c.ZMQ_EVENT_CLOSED, self.pair(), @intCast(fd));
    }

    // --- timers ---------------------------------------------------------------

    fn addConnectTimer(self: *Connecter) void {
        const t = self.options().connect_timeout;
        if (t <= 0) return;
        self.poller().addTimer(@intCast(t), self.sink(), connect_timer_id) catch @panic("out of memory");
        self.connect_timer_started = true;
    }

    fn addReconnectTimer(self: *Connecter) void {
        if (self.options().reconnect_ivl <= 0) return;
        const interval = self.newReconnectIvl();
        self.poller().addTimer(@intCast(interval), self.sink(), reconnect_timer_id) catch @panic("out of memory");
        self.socket.eventValue(c.ZMQ_EVENT_CONNECT_RETRIED, self.pair(), @intCast(interval));
        self.reconnect_timer_started = true;
    }

    /// Exponential backoff when ZMQ_RECONNECT_IVL_MAX is set, otherwise
    /// the base interval plus random jitter (avoids reconnect storms).
    fn newReconnectIvl(self: *Connecter) i32 {
        const o = self.options();
        const max = std.math.maxInt(i32);
        if (o.reconnect_ivl_max > 0) {
            const candidate: i32 = if (self.current_reconnect_ivl == -1)
                o.reconnect_ivl
            else if (self.current_reconnect_ivl > max / 2)
                max
            else
                self.current_reconnect_ivl * 2;
            self.current_reconnect_ivl = @min(candidate, o.reconnect_ivl_max);
            return self.current_reconnect_ivl;
        }
        if (self.current_reconnect_ivl == -1) self.current_reconnect_ivl = o.reconnect_ivl;
        const jitter: i32 = @intCast(random.int(u32) % @as(u32, @intCast(o.reconnect_ivl)));
        return if (self.current_reconnect_ivl < max - jitter) self.current_reconnect_ivl + jitter else max;
    }

    fn sink(self: *Connecter) Poller.Sink {
        return .{ .ptr = self, .vtable = &sink_vtable };
    }

    const sink_vtable: Poller.Sink.VTable = .{ .inEvent = inEventThunk, .outEvent = outEventThunk, .timerEvent = timerEvent };

    fn inEventThunk(ptr: *anyopaque) void {
        // Connect errors may be reported as readable/hangup.
        outEventThunk(ptr);
    }

    fn outEventThunk(ptr: *anyopaque) void {
        const self: *Connecter = @ptrCast(@alignCast(ptr));
        self.outEvent();
    }

    fn timerEvent(ptr: *anyopaque, id: i32) void {
        const self: *Connecter = @ptrCast(@alignCast(ptr));
        switch (id) {
            connect_timer_id => {
                self.connect_timer_started = false;
                self.rmHandle();
                self.close();
                self.addReconnectTimer();
            },
            reconnect_timer_id => {
                self.reconnect_timer_started = false;
                self.startConnecting();
            },
            else => unreachable,
        }
    }
};
