// SPDX-License-Identifier: MPL-2.0
//! One outgoing TCP or IPC connection attempt (libzmq's
//! stream_connecter_base_t with tcp_connecter_t / ipc_connecter_t). A child
//! of its session: on success it hands an engine to the session and
//! terminates; on failure it retries after ZMQ_RECONNECT_IVL (with jitter,
//! or exponential backoff up to ZMQ_RECONNECT_IVL_MAX).
//!
//! With ZMQ_SOCKS_PROXY, a TCP connecter connects to the proxy instead and
//! asks it for the target with SOCKS5 (RFC 1928, with RFC 1929
//! username/password auth when ZMQ_SOCKS_USERNAME is set) before handing
//! the connection to an engine (libzmq's socks_connecter_t).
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
const ws_address = @import("../net/ws_address.zig");
const vsock_address = @import("../net/vsock_address.zig");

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
    /// SOCKS5 handshake in progress on `s` (null: none, or not yet
    /// connected to the proxy).
    socks_step: ?SocksStep = null,
    /// Bytes to send, or received so far, in the current step.
    socks_buf: [520]u8 = undefined,
    socks_len: usize = 0,
    socks_pos: usize = 0,

    const SocksStep = enum {
        send_greeting,
        recv_choice,
        send_auth,
        recv_auth_response,
        send_request,
        recv_response,
    };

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
                if (self.isTcp()) self.addConnectTimer();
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
                const target = if (self.usesSocks()) self.options().socksProxy() else self.addr.address;
                self.s = try net.tcp.tcpOpenSocket(target, net.socketParams(self.options()), false, true, &addr);
                try fd_.setNonBlocking(self.s);
                if (addr.hasSrcAddr()) {
                    try net.setReuseAddr(self.s);
                    try net.ip.bind(self.s, addr.srcAddr(), addr.srcAddrlen());
                }
                return connectErr(net.ip.connect(self.s, addr.addr(), addr.addrlen()));
            },
            .udp => unreachable, // the session starts UDP engines itself
            .vsock => if (vsock_address.supported) {
                var va: vsock_address.VsockAddress = .{};
                try va.resolve(self.addr.address);
                self.s = try net.ip.openSocket(sys.AF_VSOCK, sys.SOCK_STREAM, 0);
                try fd_.setNonBlocking(self.s);
                const sa = va.sockaddr();
                return connectErr(net.ip.connect(self.s, @ptrCast(&sa), @sizeOf(@TypeOf(sa))));
            } else return error.ProtoNoSupport,
            .ws, .wss => {
                const uri = ws_address.parse(self.addr.address) orelse return error.Inval;
                var addr: net.TcpAddress = .init();
                self.s = try net.tcp.tcpOpenSocket(uri.host_port, net.socketParams(self.options()), false, true, &addr);
                try fd_.setNonBlocking(self.s);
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
        if (self.isTcp()) {
            self.tuneSocket(fd) catch {
                // Put the fd back so close() reports it.
                self.s = fd;
                self.close();
                self.addReconnectTimer();
                return;
            };
            if (self.usesSocks()) return self.startSocks(fd);
        }
        self.createEngine(fd);
    }

    // --- SOCKS5 ---------------------------------------------------------------

    fn usesSocks(self: *Connecter) bool {
        return self.addr.protocol == .tcp and self.options().socks_proxy_size > 0;
    }

    /// Connected to the proxy: greet it, offering one auth method.
    fn startSocks(self: *Connecter, fd: Fd) void {
        self.s = fd;
        self.handle = self.poller().addFd(fd, self.sink()) catch @panic("out of memory");
        const method: u8 = if (self.options().socks_username_size > 0) socks_basic_auth else socks_no_auth;
        self.socksSend(.send_greeting, &.{ 0x05, 1, method });
    }

    const socks_no_auth = 0x00;
    const socks_basic_auth = 0x02;

    fn socksSend(self: *Connecter, step: SocksStep, bytes: []const u8) void {
        @memcpy(self.socks_buf[0..bytes.len], bytes);
        self.socks_len = bytes.len;
        self.socks_pos = 0;
        self.socks_step = step;
        self.poller().resetPollin(self.handle.?);
        self.poller().setPollout(self.handle.?);
    }

    fn socksRecv(self: *Connecter, step: SocksStep) void {
        self.socks_pos = 0;
        self.socks_step = step;
        self.poller().resetPollout(self.handle.?);
        self.poller().setPollin(self.handle.?);
    }

    fn socksEvent(self: *Connecter) void {
        self.socksStep() catch self.socksFail();
    }

    /// The proxy refused or broke the handshake: retry later.
    fn socksFail(self: *Connecter) void {
        self.rmHandle();
        self.close();
        self.socks_step = null;
        self.addReconnectTimer();
    }

    fn socksStep(self: *Connecter) error{Socks}!void {
        const step = self.socks_step.?;
        switch (step) {
            .send_greeting, .send_auth, .send_request => {
                const n = net.tcp.tcpWrite(self.s, self.socks_buf[self.socks_pos..self.socks_len]) catch |e| {
                    if (e == error.Again) return;
                    return error.Socks;
                };
                if (n == 0) return error.Socks;
                self.socks_pos += n;
                if (self.socks_pos < self.socks_len) return;
                self.socksRecv(switch (step) {
                    .send_greeting => .recv_choice,
                    .send_auth => .recv_auth_response,
                    else => .recv_response,
                });
            },
            .recv_choice, .recv_auth_response, .recv_response => {
                const want = socksReplyLen(step, self.socks_buf[0..self.socks_pos]);
                const n = net.tcp.tcpRead(self.s, self.socks_buf[self.socks_pos..want]) catch |e| {
                    if (e == error.Again) return;
                    return error.Socks;
                };
                // The proxy closed the connection.
                if (n == 0) return error.Socks;
                self.socks_pos += n;
                const reply = self.socks_buf[0..self.socks_pos];
                try checkSocksReply(step, reply);
                if (self.socks_pos < socksReplyLen(step, reply)) return;
                switch (step) {
                    .recv_choice => if (reply[1] == socks_basic_auth) self.sendSocksAuth() else self.sendSocksRequest(),
                    .recv_auth_response => self.sendSocksRequest(),
                    else => {
                        // The proxy is connected to the target: ours now.
                        self.rmHandle();
                        const fd = self.s;
                        self.s = fd_.retired;
                        self.socks_step = null;
                        self.createEngine(fd);
                    },
                }
            },
        }
    }

    /// Bytes of the reply to read in total, as far as `got` tells.
    fn socksReplyLen(step: SocksStep, got: []const u8) usize {
        if (step != .recv_response) return 2;
        // VER REP RSV ATYP, then the bound address and port.
        if (got.len < 5) return 5;
        return switch (got[3]) {
            0x01 => 4 + 4 + 2,
            0x03 => 4 + 1 + @as(usize, got[4]) + 2,
            else => 4 + 16 + 2,
        };
    }

    /// Rejects a malformed reply or a failure code (libzmq's decoders and
    /// process_server_response).
    fn checkSocksReply(step: SocksStep, reply: []const u8) error{Socks}!void {
        switch (step) {
            .recv_choice => {
                if (reply[0] != 0x05) return error.Socks;
                if (reply.len == 2 and reply[1] != socks_no_auth and reply[1] != socks_basic_auth) return error.Socks;
            },
            .recv_auth_response => {
                if (reply[0] != 0x01) return error.Socks;
                if (reply.len == 2 and reply[1] != 0) return error.Socks;
            },
            else => {
                if (reply[0] != 0x05) return error.Socks;
                if (reply.len >= 2 and reply[1] != 0) return error.Socks;
                if (reply.len >= 3 and reply[2] != 0) return error.Socks;
                if (reply.len >= 4 and reply[3] != 0x01 and reply[3] != 0x03 and reply[3] != 0x04) return error.Socks;
            },
        }
    }

    /// RFC 1929: VER=1, ULEN, UNAME, PLEN, PASSWD.
    fn sendSocksAuth(self: *Connecter) void {
        const user = self.options().socksUsername();
        const pass = self.options().socksPassword();
        var buf: [3 + 255 + 255]u8 = undefined;
        buf[0] = 0x01;
        buf[1] = @intCast(user.len);
        @memcpy(buf[2..][0..user.len], user);
        buf[2 + user.len] = @intCast(pass.len);
        @memcpy(buf[3 + user.len ..][0..pass.len], pass);
        self.socksSend(.send_auth, buf[0 .. 3 + user.len + pass.len]);
    }

    /// CONNECT to the target: an IPv4 or IPv6 literal, else a domain name
    /// for the proxy to resolve.
    fn sendSocksRequest(self: *Connecter) void {
        var buf: [4 + 1 + 255 + 2]u8 = undefined;
        const n = encodeSocksRequest(&buf, self.addr.address) orelse return self.socksFail();
        self.socksSend(.send_request, buf[0..n]);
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

    /// TCP underneath: tcp://, ws:// and wss://.
    fn isTcp(self: *const Connecter) bool {
        return switch (self.addr.protocol) {
            .tcp, .ws, .wss => true,
            else => false,
        };
    }

    fn tuneSocket(self: *Connecter, fd: Fd) err.Error!void {
        const o = self.options();
        try net.tcp.tuneTcpSocket(fd);
        try net.tcp.tuneTcpKeepalives(fd, o.tcp_keepalive, o.tcp_keepalive_cnt, o.tcp_keepalive_idle, o.tcp_keepalive_intvl);
        try net.tcp.tuneTcpMaxrt(fd, o.tcp_maxrt);
    }

    fn createEngine(self: *Connecter, fd: Fd) void {
        const a = self.allocator();
        const local = net.socketName(a, self.addr.protocol, fd, .local) catch @panic("out of memory");
        const remote = a.dupe(u8, self.endpoint) catch @panic("out of memory");
        const endpoint_pair: EndpointPair = .{ .local = local, .remote = remote, .kind = .connect };
        const engine = if (self.addr.protocol == .ws or self.addr.protocol == .wss) blk: {
            const uri = ws_address.parse(self.addr.address).?;
            // wss:// without ZMQ_WSS_* options: no trust anchors, so the
            // TLS handshake fails, as in libzmq.
            const WssConfig = @import("../sock/options.zig").WssConfig;
            const tls: ?*const WssConfig = if (self.addr.protocol == .wss) self.options().wss orelse &WssConfig.none else null;
            break :blk StreamEngine.createWs(a, fd, &self.own.options, endpoint_pair, .{ .client = true, .host = uri.host, .path = uri.path, .tls = tls }) catch @panic("out of memory");
        } else StreamEngine.create(a, fd, &self.own.options, endpoint_pair) catch @panic("out of memory");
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
        if (self.socks_step != null) return self.socksEvent();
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

/// Encodes a SOCKS5 CONNECT for "host:port" ("[v6]:port" too) into `buf`;
/// null if the address is invalid (libzmq's parse_address and
/// socks_request_encoder_t).
fn encodeSocksRequest(buf: *[4 + 1 + 255 + 2]u8, address: []const u8) ?usize {
    const colon = std.mem.lastIndexOfScalar(u8, address, ':') orelse return null;
    var host = address[0..colon];
    if (host.len >= 2 and host[0] == '[' and host[host.len - 1] == ']') host = host[1 .. host.len - 1];
    const port: u16 = @truncate(@as(c_uint, @bitCast(@import("../net/ip_resolver.zig").atoi(address[colon + 1 ..]))));
    if (port == 0 or host.len > 255) return null;

    buf[0..3].* = .{ 0x05, 0x01, 0x00 };
    var n: usize = 3;
    var name: [256]u8 = undefined;
    @memcpy(name[0..host.len], host);
    name[host.len] = 0;
    var in4: sys.struct_in_addr = undefined;
    var in6: sys.struct_in6_addr = undefined;
    if (sys.inet_pton(sys.AF_INET, @ptrCast(&name), &in4) == 1) {
        buf[n] = 0x01;
        @memcpy(buf[n + 1 ..][0..4], std.mem.asBytes(&in4));
        n += 5;
    } else if (sys.inet_pton(sys.AF_INET6, @ptrCast(&name), &in6) == 1) {
        buf[n] = 0x04;
        @memcpy(buf[n + 1 ..][0..16], std.mem.asBytes(&in6));
        n += 17;
    } else {
        buf[n] = 0x03;
        buf[n + 1] = @intCast(host.len);
        @memcpy(buf[n + 2 ..][0..host.len], host);
        n += 2 + host.len;
    }
    std.mem.writeInt(u16, buf[n..][0..2], port, .big);
    return n + 2;
}

test "socks requests" {
    var buf: [4 + 1 + 255 + 2]u8 = undefined;
    var n = encodeSocksRequest(&buf, "127.0.0.1:5555").?;
    try std.testing.expectEqualSlices(u8, &.{ 5, 1, 0, 1, 127, 0, 0, 1, 0x15, 0xb3 }, buf[0..n]);
    n = encodeSocksRequest(&buf, "[::1]:80").?;
    try std.testing.expectEqual(@as(usize, 4 + 16 + 2), n);
    try std.testing.expectEqual(@as(u8, 4), buf[3]);
    n = encodeSocksRequest(&buf, "localhost:80").?;
    try std.testing.expectEqualSlices(u8, "\x05\x01\x00\x03\x09localhost\x00\x50", buf[0..n]);
    try std.testing.expect(encodeSocksRequest(&buf, "localhost") == null);
    try std.testing.expect(encodeSocksRequest(&buf, "localhost:0") == null);
}
