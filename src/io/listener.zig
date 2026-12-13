// SPDX-License-Identifier: MPL-2.0
//! A bound TCP, IPC or WebSocket endpoint (libzmq's stream_listener_base_t
//! with tcp_listener_t / ipc_listener_t / ws_listener_t). Lives in an io thread; each accepted
//! connection gets an engine and a new session, owned by this listener's
//! socket.
//! Diagrams: src/io/README.md.

const std = @import("std");
const c = @import("zmq_h");
const sys = @import("sys");
const err = @import("../core/err.zig");
const fd_ = @import("../os/fd.zig");
const Object = @import("../actor/object.zig").Object;
const Own = @import("../actor/own.zig").Own;
const Command = @import("../actor/command.zig").Command;
const IoThread = @import("../actor/io_thread.zig").IoThread;
const Poller = @import("../poll/poller.zig");
const Options = @import("../sock/options.zig").Options;
const SocketBase = @import("../sock/socket_base.zig").SocketBase;
const net = @import("../net/net.zig");
const EndpointPair = @import("endpoint.zig").EndpointPair;
const Session = @import("session.zig").Session;
const StreamEngine = @import("stream_engine.zig").StreamEngine;
const ws_address = @import("../net/ws_address.zig");
const vsock_address = @import("../net/vsock_address.zig");

const Fd = fd_.Fd;

pub const Transport = enum { tcp, ipc, ws, wss, vsock };

pub const Listener = struct {
    own: Own,
    io_thread: *IoThread,
    socket: *SocketBase,
    transport: Transport,
    s: Fd = fd_.retired,
    handle: ?Poller.Handle = null,
    /// The bound address, resolved: "tcp://127.0.0.1:5555" (owned).
    endpoint: []u8 = &.{},
    /// IPC: the socket file to unlink on close (owned).
    filename: []u8 = &.{},
    /// IPC wildcard bind: the temporary directory holding the file (owned).
    tmp_dirname: []u8 = &.{},
    /// WebSocket: the bound path, "/" by default (owned).
    ws_path: []u8 = &.{},

    pub fn fromObject(o: *Object) *Listener {
        return fromOwn(@fieldParentPtr("object", o));
    }

    pub fn fromOwn(o: *Own) *Listener {
        return @fieldParentPtr("own", o);
    }

    fn allocator(self: *const Listener) std.mem.Allocator {
        return self.own.object.ctx.allocator;
    }

    fn options(self: *Listener) *Options {
        return &self.own.options;
    }

    pub fn create(io_thread: *IoThread, socket: *SocketBase, opts: Options, transport: Transport) error{NoMem}!*Listener {
        const ctx = io_thread.object.ctx;
        const self = ctx.allocator.create(Listener) catch return error.NoMem;
        self.* = .{
            .own = .{ .object = .{ .ctx = ctx, .tid = io_thread.object.tid, .kind = .listener }, .options = opts },
            .io_thread = io_thread,
            .socket = socket,
            .transport = transport,
        };
        self.own.options.linger.store(opts.linger.load(.acquire), .release);
        return self;
    }

    pub fn destroy(self: *Listener) void {
        std.debug.assert(self.handle == null);
        if (self.s != fd_.retired) self.close();
        const a = self.allocator();
        a.free(self.endpoint);
        a.free(self.filename);
        a.free(self.tmp_dirname);
        a.free(self.ws_path);
        self.own.deinit();
        a.destroy(self);
    }

    /// Creates, binds and starts listening on the socket (called in the
    /// application thread, before the listener is launched).
    pub fn setLocalAddress(self: *Listener, address: []const u8) err.Error!void {
        switch (self.transport) {
            .tcp => try self.setLocalTcpAddress(address),
            .ipc => try self.setLocalIpcAddress(address),
            .vsock => try self.setLocalVsockAddress(address),
            .ws, .wss => {
                const uri = ws_address.parse(address) orelse return error.Inval;
                self.ws_path = self.allocator().dupe(u8, uri.path) catch return error.NoMem;
                try self.setLocalTcpAddress(uri.host_port);
                // "ws://host:port" + path, like libzmq's ws_listener_t.
                const tcp_name = self.endpoint;
                defer self.allocator().free(tcp_name);
                self.endpoint = try self.wsName(self.s, .local);
            },
        }
        self.socket.eventValue(c.ZMQ_EVENT_LISTENING, EndpointPair.unconnectedBind(self.endpoint), @intCast(self.s));
    }

    fn setLocalTcpAddress(self: *Listener, address: []const u8) err.Error!void {
        const o = self.options();
        if (o.use_fd != -1) {
            self.s = o.use_fd;
        } else {
            var addr: net.TcpAddress = .init();
            self.s = try net.tcp.tcpOpenSocket(address, net.socketParams(o), true, true, &addr);
            errdefer self.closeFd();
            try net.setReuseAddr(self.s);
            try net.ip.bind(self.s, addr.addr(), addr.addrlen());
            if (sys.listen(self.s, o.backlog) != 0) return err.lastError();
        }
        self.endpoint = try net.socketName(self.allocator(), .tcp, self.s, .local);
    }

    fn setLocalVsockAddress(self: *Listener, address: []const u8) err.Error!void {
        if (!vsock_address.supported) return error.ProtoNoSupport else {
            const o = self.options();
            if (o.use_fd != -1) {
                self.s = o.use_fd;
            } else {
                var va: vsock_address.VsockAddress = .{};
                try va.resolve(address);
                self.s = try net.ip.openSocket(sys.AF_VSOCK, sys.SOCK_STREAM, 0);
                errdefer self.closeFd();
                const sa = va.sockaddr();
                try net.ip.bind(self.s, @ptrCast(&sa), @sizeOf(@TypeOf(sa)));
                if (sys.listen(self.s, o.backlog) != 0) return err.lastError();
            }
            self.endpoint = try net.socketName(self.allocator(), .vsock, self.s, .local);
        }
    }

    fn setLocalIpcAddress(self: *Listener, address: []const u8) err.Error!void {
        const a = self.allocator();
        const o = self.options();
        var wild: ?net.ip.IpcWildcard = null;
        defer if (wild) |w| w.deinit(a);
        var path: []const u8 = address;
        if (o.use_fd == -1 and address.len > 0 and address[0] == '*') {
            wild = try net.ip.createIpcWildcardAddress(a);
            self.tmp_dirname = a.dupe(u8, wild.?.dir) catch return error.NoMem;
            path = wild.?.file;
        }
        errdefer if (self.tmp_dirname.len > 0) self.removeTmpDir();
        if (o.use_fd == -1) net.unlinkPath(path);

        var addr: net.IpcAddress = .init();
        try addr.resolve(path);
        var buf: [net.IpcAddress.max_string_len]u8 = undefined;
        self.endpoint = a.dupe(u8, try addr.toString(&buf)) catch return error.NoMem;

        if (o.use_fd != -1) {
            self.s = o.use_fd;
        } else {
            self.s = try net.ip.openSocket(sys.AF_UNIX, sys.SOCK_STREAM, 0);
            errdefer self.closeFd();
            try net.ip.bind(self.s, addr.addr(), addr.addrlen());
            if (sys.listen(self.s, o.backlog) != 0) return err.lastError();
        }
        self.filename = a.dupe(u8, path) catch return error.NoMem;
    }

    fn removeTmpDir(self: *Listener) void {
        var buf: [std.fs.max_path_bytes:0]u8 = undefined;
        if (self.tmp_dirname.len < buf.len) {
            @memcpy(buf[0..self.tmp_dirname.len], self.tmp_dirname);
            buf[self.tmp_dirname.len] = 0;
            _ = sys.rmdir(&buf);
        }
        self.allocator().free(self.tmp_dirname);
        self.tmp_dirname = &.{};
    }

    fn closeFd(self: *Listener) void {
        fd_.close(self.s);
        self.s = fd_.retired;
    }

    /// Closes the listening socket (and removes an IPC wildcard file).
    fn close(self: *Listener) void {
        std.debug.assert(self.s != fd_.retired);
        const fd = self.s;
        self.closeFd();
        if (self.transport == .ipc and self.filename.len > 0 and self.options().use_fd == -1 and self.tmp_dirname.len > 0) {
            net.unlinkPath(self.filename);
            self.removeTmpDir();
        }
        self.socket.eventValue(c.ZMQ_EVENT_CLOSED, EndpointPair.unconnectedBind(self.endpoint), @intCast(fd));
    }

    // --- io thread ------------------------------------------------------------

    pub fn processCommand(self: *Listener, cmd: Command) void {
        switch (cmd.args) {
            .plug => {
                self.handle = self.io_thread.poller.addFd(self.s, .{ .ptr = self, .vtable = &sink_vtable }) catch @panic("out of memory");
                self.io_thread.poller.setPollin(self.handle.?);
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

    pub fn processTerm(self: *Listener, linger: i32) void {
        self.io_thread.poller.rmFd(self.handle.?);
        self.handle = null;
        self.close();
        self.own.processTerm(linger);
    }

    const sink_vtable: Poller.Sink.VTable = .{ .inEvent = inEvent };

    fn inEvent(ptr: *anyopaque) void {
        const self: *Listener = @ptrCast(@alignCast(ptr));
        const fd = self.accept() catch |e| {
            self.socket.eventValue(c.ZMQ_EVENT_ACCEPT_FAILED, EndpointPair.unconnectedBind(self.endpoint), @intCast(err.toErrno(e)));
            return;
        };
        self.createEngine(fd);
    }

    fn accept(self: *Listener) err.Error!Fd {
        var ss: sys.struct_sockaddr_storage = std.mem.zeroes(sys.struct_sockaddr_storage);
        var ss_len: sys.socklen_t = @sizeOf(sys.struct_sockaddr_storage);
        const fd = sys.accept(self.s, net.ip.sockaddrArg(@ptrCast(&ss)), &ss_len);
        if (fd == -1) return err.lastError();
        errdefer fd_.close(fd);
        fd_.setCloseOnExec(fd) catch {};
        net.ip.setNosigpipe(fd) catch |e| return if (e == error.Inval) error.ConnReset else e;
        if (self.transport == .tcp or self.transport == .ws or self.transport == .wss) {
            const o = self.options();
            if (!net.acceptFilterMatches(o, @ptrCast(&ss), ss_len)) return error.ConnAborted;
            if (o.tos != 0) net.ip.setIpTypeOfService(fd, o.tos);
            if (o.priority != 0) net.ip.setSocketPriority(fd, o.priority);
            try net.tcp.tuneTcpSocket(fd);
            try net.tcp.tuneTcpKeepalives(fd, o.tcp_keepalive, o.tcp_keepalive_cnt, o.tcp_keepalive_idle, o.tcp_keepalive_intvl);
            try net.tcp.tuneTcpMaxrt(fd, o.tcp_maxrt);
        }
        return fd;
    }

    /// "ws://host:port" + the bound path, for one end of `fd` (caller frees).
    fn wsName(self: *Listener, fd: Fd, end: net.ip.SocketEnd) error{NoMem}![]u8 {
        const a = self.allocator();
        const name = try net.socketName(a, if (self.transport == .wss) .wss else .ws, fd, end);
        defer a.free(name);
        return std.mem.concat(a, u8, &.{ name, self.ws_path }) catch error.NoMem;
    }

    fn createEngine(self: *Listener, fd: Fd) void {
        const a = self.allocator();
        const engine = if (self.transport == .ws or self.transport == .wss) blk: {
            const local = self.wsName(fd, .local) catch @panic("out of memory");
            const remote = self.wsName(fd, .remote) catch @panic("out of memory");
            const tls = if (self.transport == .wss) self.options().wss.? else null;
            break :blk StreamEngine.createWs(a, fd, &self.own.options, .{ .local = local, .remote = remote, .kind = .bind }, .{ .client = false, .tls = tls }) catch @panic("out of memory");
        } else blk: {
            const proto: net.Protocol = switch (self.transport) {
                .tcp => .tcp,
                .ipc => .ipc,
                .vsock => .vsock,
                .ws, .wss => unreachable,
            };
            const local = net.socketName(a, proto, fd, .local) catch @panic("out of memory");
            const remote = net.socketName(a, proto, fd, .remote) catch @panic("out of memory");
            break :blk StreamEngine.create(a, fd, &self.own.options, .{ .local = local, .remote = remote, .kind = .bind }) catch @panic("out of memory");
        };
        const pair = engine.endpoint;

        // The session goes to the least loaded io thread, like a connect.
        const io_thread = self.own.object.ctx.chooseIoThread(self.options().affinity).?;
        const session = Session.create(io_thread, false, self.socket, self.own.options, null) catch @panic("out of memory");
        session.own.incSeqnum();
        // Owned by the socket's endpoint (this listener), terminated with it.
        self.own.launchChild(&session.own);
        self.own.object.sendAttach(session, engine, false);
        self.socket.eventValue(c.ZMQ_EVENT_ACCEPTED, pair, @intCast(fd));
    }
};
