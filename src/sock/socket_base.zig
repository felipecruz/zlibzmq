// SPDX-License-Identifier: MPL-2.0
//! Common socket machinery (libzmq's socket_base_t): option handling,
//! blocking send/recv with timeouts, command processing, pipe bookkeeping,
//! bind/connect, and termination (handed over to the reaper on close).
//!
//! Socket-type behaviour lives in `Variant`; each variant implements the
//! `x*` hooks (xattachPipe, xsend, xrecv, xhasIn, xhasOut, ...).
//! Diagrams: src/sock/README.md.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const clock = @import("../core/clock.zig");
const Msg = @import("../core/msg.zig").Msg;
const Flags = @import("../core/msg.zig").Flags;
const mailbox_ = @import("../core/mailbox.zig");
const Mailbox = mailbox_.Mailbox;
const SafeMailbox = mailbox_.SafeMailbox;
const Signaler = @import("../core/signaler.zig");
const Object = @import("../actor/object.zig").Object;
const Own = @import("../actor/own.zig").Own;
const Command = @import("../actor/command.zig").Command;
const Ctx = @import("../actor/ctx.zig").Ctx;
const sync = @import("../os/sync.zig");
const Poller = @import("../poll/poller.zig");
const pipe_ = @import("../pipe/pipe.zig");
const Pipe = pipe_.Pipe;
const options_ = @import("options.zig");
const build_options = @import("build_options");
const Options = options_.Options;
const EndpointPair = @import("../io/endpoint.zig").EndpointPair;
const ws_address = @import("../net/ws_address.zig");
const vsock_address = @import("../net/vsock_address.zig");
const Session = @import("../io/session.zig").Session;
const Listener = @import("../io/listener.zig").Listener;
const Address = @import("../net/address.zig").Address;
const TcpAddress = @import("../net/tcp_address.zig").TcpAddress;

const Pair = @import("pair.zig").Pair;
const Dealer = @import("dealer.zig").Dealer;
const Req = @import("req.zig").Req;
const Router = @import("router.zig").Router;
const Rep = @import("rep.zig").Rep;
const Push = @import("push.zig").Push;
const Pull = @import("pull.zig").Pull;
const Pub = @import("pub.zig").Pub;
const Sub = @import("sub.zig").Sub;
const XPub = @import("xpub.zig").XPub;
const XSub = @import("xsub.zig").XSub;
const Stream = @import("stream.zig").Stream;
const Client = @import("client.zig").Client;
const Server = @import("server.zig").Server;
const Gather = @import("gather.zig").Gather;
const Scatter = @import("scatter.zig").Scatter;
const Channel = @import("channel.zig").Channel;
const Peer = @import("peer.zig").Peer;
const Radio = @import("radio.zig").Radio;
const Dish = @import("dish.zig").Dish;
const Dgram = @import("dgram.zig").Dgram;

/// Process commands at most once per this many recv calls on the fast path.
const inbound_poll_rate = 100;
/// Max clock.ticks() between command checks on the send fast path: libzmq's
/// max_command_delay, ~1 ms at 3 GHz with rdtsc, 3 ms with nanoseconds.
const max_command_delay = 3_000_000;

/// Process-wide socket id counter.
var max_socket_id: std.atomic.Value(i32) = .init(0);

pub const Variant = union(enum) {
    pair: Pair,
    dealer: Dealer,
    req: Req,
    router: Router,
    rep: Rep,
    push: Push,
    pull: Pull,
    @"pub": Pub,
    sub: Sub,
    xpub: XPub,
    xsub: XSub,
    stream: Stream,
    client: Client,
    server: Server,
    gather: Gather,
    scatter: Scatter,
    channel: Channel,
    peer: Peer,
    radio: Radio,
    dish: Dish,
    dgram: Dgram,
};

/// An outbound inproc connection, kept so zmq_disconnect can find its pipe.
const Inproc = struct {
    /// Owned copy of the endpoint address.
    uri: []u8,
    pipe: *Pipe,
};

/// A bound listener or connecting session, kept for zmq_unbind /
/// zmq_disconnect (libzmq's _endpoints multimap).
const EndpointEntry = struct {
    /// Owned; the resolved endpoint (what ZMQ_LAST_ENDPOINT reports).
    uri: []u8,
    own: *Own,
    /// Socket end of the session's pipe, if it exists.
    pipe: ?*Pipe,
};

const tag_good: u32 = 0xbaddecaf;
const tag_bad: u32 = 0xdeadbeef;

pub const SocketBase = struct {
    own: Own,
    /// Checked by the C API to catch invalid or closed socket pointers.
    tag: u32 = tag_good,
    /// CLIENT, SERVER, ...: every API call holds `sync`, which the safe
    /// mailbox releases while waiting (libzmq's _thread_safe/_sync). It is
    /// recursive: an API call may send a command to the socket itself.
    thread_safe: bool,
    sync: sync.Mutex = .{},
    /// Command mailbox: `mailbox` (fd-backed) for ordinary sockets,
    /// `safe_mailbox` (sharing `sync`, waiting on a condition variable) for
    /// thread-safe ones; the other one is unused. Not a union: other threads
    /// write the mailbox while its owner reads it, and a union field access
    /// copies the whole union in safe builds.
    mailbox: Mailbox(Command) = undefined,
    safe_mailbox: SafeMailbox(Command) = undefined,
    /// Thread-safe sockets have no mailbox fd; the reaper polls this instead.
    reaper_signaler: ?Signaler = null,
    pipes: std.ArrayList(*Pipe) = .empty,
    inprocs: std.ArrayList(Inproc) = .empty,
    endpoints: std.ArrayList(EndpointEntry) = .empty,
    /// zmq_disconnect with ZMQ_RECONNECT_STOP_AFTER_DISCONNECT.
    disconnected: bool = false,
    /// zmq_ctx_term / zmq_ctx_shutdown was called.
    ctx_terminated: bool = false,
    /// Termination finished; the reaper may free the socket.
    destroyed: bool = false,
    /// Set while the reaper owns the socket.
    poller: ?*Poller = null,
    handle: ?Poller.Handle = null,
    last_command_ticks: u64 = 0,
    ticks: u32 = 0,
    /// The last message received had the MORE flag.
    rcvmore: bool = false,
    last_endpoint: std.ArrayList(u8) = .empty,
    /// zmq_socket_monitor state. Events can be raised from other threads
    /// (the reaper, and io threads from phase 4 on), hence the lock.
    monitor_sync: sync.Mutex = .{},
    monitor_socket: ?*SocketBase = null,
    monitor_events: u64 = 0,
    monitor_event_version: c_int = 1,
    /// Every ZMQ_WSS_* configuration set on the socket (see WssConfig).
    wss_configs: std.ArrayList(*options_.WssConfig) = .empty,
    variant: Variant,

    pub fn fromObject(o: *Object) *SocketBase {
        return fromOwn(@fieldParentPtr("object", o));
    }

    pub fn fromOwn(o: *Own) *SocketBase {
        return @fieldParentPtr("own", o);
    }

    fn allocator(self: *const SocketBase) std.mem.Allocator {
        return self.own.object.ctx.allocator;
    }

    pub fn options(self: *SocketBase) *Options {
        return &self.own.options;
    }

    pub fn create(ctx: *Ctx, socket_type: c_int, tid: u32) err.Error!*SocketBase {
        const variant: Variant = switch (socket_type) {
            c.ZMQ_PAIR => .{ .pair = .{} },
            c.ZMQ_DEALER => .{ .dealer = .{} },
            c.ZMQ_REQ => .{ .req = .{} },
            c.ZMQ_ROUTER => .{ .router = Router.init() },
            c.ZMQ_REP => .{ .rep = .{ .router = Router.init() } },
            c.ZMQ_PUSH => .{ .push = .{} },
            c.ZMQ_PULL => .{ .pull = .{} },
            c.ZMQ_PUB => .{ .@"pub" = .{ .xpub = .init(ctx.allocator) } },
            c.ZMQ_SUB => .{ .sub = .{ .xsub = .init(ctx.allocator) } },
            c.ZMQ_XPUB => .{ .xpub = .init(ctx.allocator) },
            c.ZMQ_XSUB => .{ .xsub = .init(ctx.allocator) },
            c.ZMQ_STREAM => .{ .stream = .init() },
            c.ZMQ_CLIENT => .{ .client = .{} },
            c.ZMQ_SERVER => .{ .server = .init() },
            c.ZMQ_GATHER => .{ .gather = .{} },
            c.ZMQ_SCATTER => .{ .scatter = .{} },
            c.ZMQ_CHANNEL => .{ .channel = .{} },
            c.ZMQ_PEER => .{ .peer = .init() },
            c.ZMQ_RADIO => .{ .radio = .{} },
            c.ZMQ_DISH => .{ .dish = .{} },
            c.ZMQ_DGRAM => .{ .dgram = .{} },
            else => return error.Inval,
        };
        const self = ctx.allocator.create(SocketBase) catch return error.NoMem;
        errdefer ctx.allocator.destroy(self);

        var opts: Options = .{};
        opts.type = socket_type;
        opts.socket_id = max_socket_id.fetchAdd(1, .monotonic) + 1;
        opts.ipv6 = ctx.ipv6;
        opts.linger.store(if (ctx.blocky) -1 else 0, .monotonic);
        opts.zero_copy = ctx.zero_copy;

        const thread_safe = switch (variant) {
            inline else => |v| @hasDecl(@TypeOf(v), "thread_safe") and @TypeOf(v).thread_safe,
        };
        self.* = .{
            .own = .{ .object = .{ .ctx = ctx, .tid = tid, .kind = .socket }, .options = opts },
            .thread_safe = thread_safe,
            .variant = variant,
        };
        if (thread_safe) {
            self.sync.initRecursive();
            try self.safe_mailbox.init(ctx.allocator, &self.sync);
        } else {
            try self.mailbox.init(ctx.allocator);
        }
        switch (self.variant) {
            inline else => |*v| if (@hasDecl(@TypeOf(v.*), "initOptions")) v.initOptions(&self.own.options),
        }
        return self;
    }

    fn destroy(self: *SocketBase) void {
        const a = self.allocator();
        self.monitor_sync.lock();
        self.stopMonitor(true);
        self.monitor_sync.unlock();
        switch (self.variant) {
            inline else => |*v| if (@hasDecl(@TypeOf(v.*), "deinit")) v.deinit(a),
        }
        if (self.thread_safe) self.safe_mailbox.deinit() else self.mailbox.deinit();
        if (self.reaper_signaler) |*rs| rs.deinit();
        self.sync.deinit();
        for (self.wss_configs.items) |cfg| cfg.destroy(a);
        self.wss_configs.deinit(a);
        self.pipes.deinit(a);
        for (self.inprocs.items) |i| a.free(i.uri);
        self.inprocs.deinit(a);
        for (self.endpoints.items) |e| a.free(e.uri);
        self.endpoints.deinit(a);
        self.last_endpoint.deinit(a);
        self.own.deinit();
        a.destroy(self);
    }

    /// Queues `cmd` for this socket; called from any thread.
    pub fn sendCommand(self: *SocketBase, cmd: Command) err.Error!void {
        return if (self.thread_safe) self.safe_mailbox.send(cmd) else self.mailbox.send(cmd);
    }

    /// The pointer handed to C (zmq_socket): the tag's address. czmq's
    /// zsock_resolve reads the first int behind a socket pointer as a file
    /// descriptor and takes the pointer for an fd if getsockopt() works or
    /// says ENOTSOCK; libzmq has a vtable pointer there. Pointing at the
    /// tag (0xbaddecaf, a negative fd: EBADF) keeps that true whatever
    /// layout Zig picks for this struct.
    pub fn cHandle(self: *SocketBase) *anyopaque {
        return &self.tag;
    }

    /// The socket behind a `cHandle()`; check `checkTag` before using it.
    pub fn fromCHandle(h: *anyopaque) *SocketBase {
        const tag: *u32 = @ptrCast(@alignCast(h));
        return @alignCast(@fieldParentPtr("tag", tag));
    }

    pub fn checkTag(self: *const SocketBase) bool {
        // Atomic: the bind side of a pending inproc connection checks
        // whether the connecting socket was closed in the meantime.
        return @atomicLoad(u32, &self.tag, .acquire) == tag_good;
    }

    // --- public API ---------------------------------------------------------
    // Each entry point holds `sync` for thread-safe sockets.

    fn lock(self: *SocketBase) void {
        if (self.thread_safe) self.sync.lock();
    }

    fn unlock(self: *SocketBase) void {
        if (self.thread_safe) self.sync.unlock();
    }

    pub fn setsockopt(self: *SocketBase, option: c_int, optval: []const u8) err.Error!void {
        self.lock();
        defer self.unlock();
        if (self.ctx_terminated) return error.Term;
        if (build_options.wss and isWssOption(option)) return self.setWssOption(option, optval);
        // Socket-type specific options first.
        const handled = switch (self.variant) {
            inline else => |*v| if (@hasDecl(@TypeOf(v.*), "xsetsockopt")) try v.xsetsockopt(self, option, optval) else false,
        };
        if (handled) return;
        try self.own.options.setsockopt(option, optval);
        if (option == c.ZMQ_SNDHWM or option == c.ZMQ_RCVHWM) {
            const o = &self.own.options;
            for (self.pipes.items) |p| {
                p.setHwms(o.rcvhwm, o.sndhwm);
                p.sendHwmsToPeer(o.sndhwm, o.rcvhwm);
            }
        }
    }

    fn isWssOption(option: c_int) bool {
        return switch (option) {
            c.ZMQ_WSS_KEY_PEM, c.ZMQ_WSS_CERT_PEM, c.ZMQ_WSS_TRUST_PEM, c.ZMQ_WSS_HOSTNAME, c.ZMQ_WSS_TRUST_SYSTEM => true,
            else => false,
        };
    }

    /// ZMQ_WSS_*: a new version of the socket's WssConfig; earlier ones stay
    /// alive for the endpoints that use them, until the socket goes.
    fn setWssOption(self: *SocketBase, option: c_int, optval: []const u8) err.Error!void {
        const a = self.allocator();
        const base = self.own.options.wss;
        const cfg = switch (option) {
            c.ZMQ_WSS_TRUST_SYSTEM => blk: {
                // libzmq: an int that must be 0 or 1.
                if (optval.len != @sizeOf(c_int)) return error.Inval;
                const v = std.mem.bytesToValue(c_int, optval[0..@sizeOf(c_int)]);
                if (v != 0 and v != 1) return error.Inval;
                const on = v == 1;
                const copy = try options_.WssConfig.clone(a, base);
                copy.trust_system = on;
                break :blk copy;
            },
            c.ZMQ_WSS_KEY_PEM => try options_.WssConfig.withString(a, base, .key_pem, optval),
            c.ZMQ_WSS_CERT_PEM => try options_.WssConfig.withString(a, base, .cert_pem, optval),
            c.ZMQ_WSS_TRUST_PEM => try options_.WssConfig.withString(a, base, .trust_pem, optval),
            c.ZMQ_WSS_HOSTNAME => try options_.WssConfig.withString(a, base, .hostname, optval),
            else => unreachable,
        };
        self.wss_configs.append(a, cfg) catch {
            cfg.destroy(a);
            return error.NoMem;
        };
        self.own.options.wss = cfg;
    }

    pub fn getsockopt(self: *SocketBase, option: c_int, optval: []u8, optvallen: *usize) err.Error!void {
        self.lock();
        defer self.unlock();
        if (self.ctx_terminated) return error.Term;
        // Socket-type specific options first.
        const handled = switch (self.variant) {
            inline else => |*v| if (@hasDecl(@TypeOf(v.*), "xgetsockopt")) try v.xgetsockopt(self, option, optval, optvallen) else false,
        };
        if (handled) return;
        switch (option) {
            c.ZMQ_RCVMORE => return options_.putValue(c_int, optval, optvallen, @intFromBool(self.rcvmore)),
            c.ZMQ_FD => {
                // Thread-safe sockets are polled with zmq_poller instead.
                if (self.thread_safe) return error.Inval;
                return options_.putValue(c_int, optval, optvallen, self.mailbox.getFd());
            },
            c.ZMQ_EVENTS => {
                try self.processCommands(0, false);
                var events: i32 = 0;
                if (self.hasOut()) events |= c.ZMQ_POLLOUT;
                if (self.hasIn()) events |= c.ZMQ_POLLIN;
                return options_.putValue(c_int, optval, optvallen, events);
            },
            c.ZMQ_LAST_ENDPOINT => return options_.putString(optval, optvallen, self.last_endpoint.items),
            c.ZMQ_THREAD_SAFE => return options_.putValue(c_int, optval, optvallen, @intFromBool(self.thread_safe)),
            else => return self.own.options.getsockopt(option, optval, optvallen),
        }
    }

    const Protocol = enum { inproc, tcp, ipc, udp, ws, wss, vsock };

    fn parseUri(uri: []const u8) err.Error!struct { protocol: Protocol, address: []const u8 } {
        const sep = std.mem.indexOf(u8, uri, "://") orelse return error.Inval;
        const protocol = uri[0..sep];
        const address = uri[sep + 3 ..];
        if (protocol.len == 0 or address.len == 0) return error.Inval;
        const p = std.meta.stringToEnum(Protocol, protocol) orelse return error.ProtoNoSupport;
        return .{ .protocol = p, .address = address };
    }

    /// Only RADIO, DISH and DGRAM speak UDP (libzmq's check_protocol).
    fn checkProtocol(self: *const SocketBase, protocol: Protocol) err.Error!void {
        // vsock is Linux only (libzmq: ZMQ_HAVE_VSOCK).
        if (protocol == .vsock and !vsock_address.supported) return error.ProtoNoSupport;
        // wss:// needs a -Dwss=true build (libzmq: ZMQ_HAVE_WSS).
        if (protocol == .wss and !build_options.wss) return error.ProtoNoSupport;
        if (protocol != .udp) return;
        switch (self.own.options.type) {
            c.ZMQ_RADIO, c.ZMQ_DISH, c.ZMQ_DGRAM => {},
            else => return error.NoCompatProto,
        }
    }

    pub fn bind(self: *SocketBase, uri: []const u8) err.Error!void {
        self.lock();
        defer self.unlock();
        if (self.ctx_terminated) return error.Term;
        try self.processCommands(0, false);
        const parsed = try parseUri(uri);
        try self.checkProtocol(parsed.protocol);
        const ctx = self.own.object.ctx;

        if (parsed.protocol == .udp) {
            // Binding a UDP endpoint is receiving on it.
            const t = self.own.options.type;
            if (t != c.ZMQ_DGRAM and t != c.ZMQ_DISH) return error.NoCompatProto;
            return self.connectUdp(uri, parsed.address, true);
        }

        if (parsed.protocol == .inproc) {
            try ctx.registerEndpoint(uri, .{ .socket = self, .options = self.own.options });
            ctx.connectPending(uri, self);
            try self.setLastEndpoint(uri);
            self.own.options.connected = true;
            return;
        }

        const io_thread = ctx.chooseIoThread(self.own.options.affinity) orelse return error.MThread;
        const transport: @import("../io/listener.zig").Transport = switch (parsed.protocol) {
            .tcp => .tcp,
            .ipc => .ipc,
            .ws => .ws,
            .wss => .wss,
            .vsock => .vsock,
            .inproc, .udp => unreachable,
        };
        // A wss:// server needs a certificate and key Mbed TLS can load.
        if (build_options.wss and transport == .wss) {
            const cfg = self.own.options.wss orelse return error.Inval;
            try @import("../io/tls.zig").checkServerConfig(cfg);
        }
        const listener = try Listener.create(io_thread, self, self.own.options, transport);
        listener.setLocalAddress(parsed.address) catch |e| {
            listener.destroy();
            self.eventValue(c.ZMQ_EVENT_BIND_FAILED, EndpointPair.unconnectedBind(parsed.address), @intCast(err.toErrno(e)));
            return e;
        };
        try self.setLastEndpoint(listener.endpoint);
        try self.addEndpoint(listener.endpoint, &listener.own, null);
        self.own.options.connected = true;
    }

    pub fn connect(self: *SocketBase, uri: []const u8) err.Error!void {
        self.lock();
        defer self.unlock();
        if (self.ctx_terminated) return error.Term;
        try self.processCommands(0, false);
        const parsed = try parseUri(uri);
        try self.checkProtocol(parsed.protocol);
        if (parsed.protocol == .inproc) return self.connectInproc(uri);
        if (parsed.protocol == .udp) {
            if (self.own.options.type != c.ZMQ_RADIO) return error.NoCompatProto;
            return self.connectUdp(uri, parsed.address, false);
        }

        // Several connects to one endpoint make no sense for these types.
        const single_connect = switch (self.own.options.type) {
            c.ZMQ_DEALER, c.ZMQ_SUB, c.ZMQ_PUB, c.ZMQ_REQ => true,
            else => false,
        };
        if (single_connect and self.findEndpointEntry(uri) != null) return;

        const ctx = self.own.object.ctx;
        const io_thread = ctx.chooseIoThread(self.own.options.affinity) orelse return error.MThread;
        if (parsed.protocol == .tcp and !validTcpConnectAddress(parsed.address)) return error.Inval;
        if ((parsed.protocol == .ws or parsed.protocol == .wss) and ws_address.parse(parsed.address) == null) return error.Inval;
        if (parsed.protocol == .vsock) {
            var va: vsock_address.VsockAddress = .{};
            try va.resolve(parsed.address);
        }
        const protocol: @import("../net/address.zig").Protocol = switch (parsed.protocol) {
            .tcp => .tcp,
            .ipc => .ipc,
            .ws => .ws,
            .wss => .wss,
            .vsock => .vsock,
            .inproc, .udp => unreachable,
        };
        const addr = try Address.create(self.allocator(), protocol, parsed.address);
        const session = Session.create(io_thread, true, self, self.own.options, addr) catch |e| {
            addr.destroy();
            return e;
        };

        // With ZMQ_IMMEDIATE the pipe is only created once connected.
        var pipe: ?*Pipe = null;
        if (self.own.options.immediate != 1) {
            const o = &self.own.options;
            const conflate = o.effectiveConflate();
            const pipes = Pipe.createPair(
                .{ &self.own.object, &session.own.object },
                .{ if (conflate) -1 else o.sndhwm, if (conflate) -1 else o.rcvhwm },
                .{ conflate, conflate },
            ) catch |e| {
                session.destroy();
                return e;
            };
            try self.attachPipe(pipes[0], false, true);
            session.attachPipe(pipes[1]);
            pipe = pipes[0];
        }

        try self.setLastEndpoint(uri);
        try self.addEndpoint(uri, &session.own, pipe);
    }

    /// A udp:// endpoint: a session whose engine sends to (RADIO) or
    /// receives on (DISH, DGRAM: `receive`) the address. The pipe exists from
    /// the start, even with ZMQ_IMMEDIATE, and takes every message: UDP
    /// doesn't carry joins.
    fn connectUdp(self: *SocketBase, uri: []const u8, address: []const u8, receive: bool) err.Error!void {
        const ctx = self.own.object.ctx;
        const io_thread = ctx.chooseIoThread(self.own.options.affinity) orelse return error.MThread;
        const addr = try Address.create(self.allocator(), .udp, address);
        addr.udp.resolve(address, receive, self.own.options.ipv6) catch |e| {
            addr.destroy();
            return e;
        };
        const session = Session.create(io_thread, true, self, self.own.options, addr) catch |e| {
            addr.destroy();
            return e;
        };

        const o = &self.own.options;
        const pipes = Pipe.createPair(
            .{ &self.own.object, &session.own.object },
            .{ o.sndhwm, o.rcvhwm },
            .{ false, false },
        ) catch |e| {
            session.destroy();
            return e;
        };
        try self.attachPipe(pipes[0], true, true);
        session.attachPipe(pipes[1]);

        try self.setLastEndpoint(uri);
        try self.addEndpoint(uri, &session.own, pipes[0]);
        if (receive) self.own.options.connected = true;
    }

    /// libzmq's quick sanity check of "host:port" before deferring the
    /// real resolution to the connecter: no '*' port on connect.
    fn validTcpConnectAddress(address: []const u8) bool {
        var i: usize = 0;
        if (address.len > 0 and (std.ascii.isAlphanumeric(address[0]) or address[0] == '[' or address[0] == ':')) {
            i = 1;
            while (i < address.len) : (i += 1) {
                const ch = address[i];
                if (!(std.ascii.isAlphanumeric(ch) or std.mem.indexOfScalar(u8, ".-:%;[]_*", ch) != null)) break;
            }
        }
        if (i != address.len) return false;
        const colon = std.mem.lastIndexOfScalar(u8, address, ':') orelse return false;
        return colon + 1 < address.len and std.ascii.isDigit(address[colon + 1]);
    }

    /// Launches a listener or session as our child and remembers it under
    /// `uri` for zmq_unbind / zmq_disconnect.
    fn addEndpoint(self: *SocketBase, uri: []const u8, child: *Own, pipe: ?*Pipe) error{NoMem}!void {
        const a = self.allocator();
        const owned = a.dupe(u8, uri) catch return error.NoMem;
        self.endpoints.append(a, .{ .uri = owned, .own = child, .pipe = pipe }) catch {
            a.free(owned);
            return error.NoMem;
        };
        if (pipe) |p| p.setEndpointPair(EndpointPair.unconnectedConnect(uri));
        self.own.launchChild(child);
    }

    /// zmq_socket_monitor_pipes_stats: each pipe's peer end reports its
    /// queue size; the results arrive as ZMQ_EVENT_PIPES_STATS events.
    pub fn queryPipesStats(self: *SocketBase) err.Error!void {
        self.lock();
        defer self.unlock();
        {
            self.monitor_sync.lock();
            defer self.monitor_sync.unlock();
            if (self.monitor_events & c.ZMQ_EVENT_PIPES_STATS == 0) return error.Inval;
        }
        if (self.pipes.items.len == 0) return error.Again;
        for (self.pipes.items) |p| p.sendStatsToPeer(self);
    }

    fn findEndpointEntry(self: *SocketBase, uri: []const u8) ?usize {
        for (self.endpoints.items, 0..) |e, i| {
            if (std.mem.eql(u8, e.uri, uri)) return i;
        }
        return null;
    }

    fn connectInproc(self: *SocketBase, uri: []const u8) err.Error!void {
        const ctx = self.own.object.ctx;
        const opts = &self.own.options;
        const peer = ctx.findEndpoint(uri);

        // The total HWM of an inproc connection is the sum of both sides'.
        var sndhwm = opts.sndhwm;
        var rcvhwm = opts.rcvhwm;
        if (peer) |p| {
            sndhwm = if (opts.sndhwm != 0 and p.options.rcvhwm != 0) opts.sndhwm + p.options.rcvhwm else 0;
            rcvhwm = if (opts.rcvhwm != 0 and p.options.sndhwm != 0) opts.rcvhwm + p.options.sndhwm else 0;
        }

        const conflate = opts.effectiveConflate();
        const peer_object: *Object = if (peer) |p| &p.socket.own.object else &self.own.object;
        const pipes = try Pipe.createPair(
            .{ &self.own.object, peer_object },
            .{ if (conflate) -1 else sndhwm, if (conflate) -1 else rcvhwm },
            .{ conflate, conflate },
        );

        if (peer) |p| {
            if (!conflate) {
                pipes[0].setHwmsBoost(p.options.sndhwm, p.options.rcvhwm);
                pipes[1].setHwmsBoost(opts.sndhwm, opts.rcvhwm);
            }
            if (p.options.recv_routing_id) pipe_.sendRoutingId(pipes[0], opts);
            if (opts.recv_routing_id) pipe_.sendRoutingId(pipes[1], &p.options);
            // Each side's hello message goes to the other.
            if (opts.can_send_hello_msg and opts.hello_msg_size > 0) pipe_.sendHelloMsg(pipes[0], opts);
            if (p.options.can_send_hello_msg and p.options.hello_msg_size > 0) pipe_.sendHelloMsg(pipes[1], &p.options);
            // The peer gets its disconnect message when we go away.
            if (p.options.can_recv_disconnect_msg and p.options.disconnect_msg_size > 0) pipes[0].setDisconnectMsg(p.options.disconnectMsg());
            // findEndpoint already incremented the peer's seqnum.
            self.own.object.sendBind(&p.socket.own, pipes[1], false);
        } else {
            if (!conflate) {
                // Provisional; the bind side resets these when it connects.
                const defaults: Options = .{};
                pipes[0].setHwmsBoost(defaults.sndhwm, defaults.rcvhwm);
                pipes[1].setHwmsBoost(opts.sndhwm, opts.rcvhwm);
            }
            // The bind side decides later whether it wants the routing id.
            pipe_.sendRoutingId(pipes[0], opts);
            if (opts.can_send_hello_msg and opts.hello_msg_size > 0) pipe_.sendHelloMsg(pipes[0], opts);
            try ctx.pendConnection(uri, .{ .socket = self, .options = self.own.options }, pipes);
        }

        try self.attachPipe(pipes[0], false, true);
        try self.rememberInproc(uri, pipes[0]);
        try self.setLastEndpoint(uri);
        self.own.options.connected = true;
    }

    fn rememberInproc(self: *SocketBase, uri: []const u8, pipe: *Pipe) error{NoMem}!void {
        const a = self.allocator();
        const owned = a.dupe(u8, uri) catch return error.NoMem;
        self.inprocs.append(a, .{ .uri = owned, .pipe = pipe }) catch {
            a.free(owned);
            return error.NoMem;
        };
    }

    /// zmq_unbind / zmq_disconnect. For inproc, unbinding only stops new
    /// connections; disconnecting terminates the pipes of our connects to
    /// `uri`, after the peer has read what is already queued.
    pub fn termEndpoint(self: *SocketBase, uri: []const u8) err.Error!void {
        self.lock();
        defer self.unlock();
        return self.termEndpointLocked(uri);
    }

    fn termEndpointLocked(self: *SocketBase, uri: []const u8) err.Error!void {
        if (self.ctx_terminated) return error.Term;
        // Commands may still hold pipes we're about to terminate.
        try self.processCommands(0, false);
        const parsed = try parseUri(uri);
        if (parsed.protocol != .inproc) return self.termNetworkEndpoint(uri, parsed.address, parsed.protocol == .tcp);

        if (self.own.object.ctx.unregisterEndpoint(uri, self)) |_| return else |_| {}

        var found = false;
        var i: usize = 0;
        while (i < self.inprocs.items.len) {
            const entry = self.inprocs.items[i];
            if (!std.mem.eql(u8, entry.uri, uri)) {
                i += 1;
                continue;
            }
            found = true;
            _ = self.inprocs.orderedRemove(i);
            self.allocator().free(entry.uri);
            entry.pipe.sendDisconnectMsg();
            entry.pipe.terminate(true);
        }
        if (!found) return error.NoEnt;
    }

    fn termNetworkEndpoint(self: *SocketBase, uri: []const u8, address: []const u8, tcp: bool) err.Error!void {
        // Endpoints are keyed by their resolved form; the user may pass an
        // equivalent spelling (e.g. tcp://localhost:5555, or an IPv4-mapped
        // IPv6 address), so try resolving it as connect and as bind.
        var buf: [TcpAddress.max_string_len]u8 = undefined;
        var key: []const u8 = uri;
        if (tcp and self.findEndpointEntry(uri) == null) {
            for ([_]bool{ false, true }) |local| {
                var ta: TcpAddress = .{};
                ta.resolve(address, local, self.own.options.ipv6) catch continue;
                key = ta.toString(&buf) catch continue;
                if (self.findEndpointEntry(key) != null) break;
            }
        }

        var found = false;
        var i: usize = 0;
        while (i < self.endpoints.items.len) {
            const e = self.endpoints.items[i];
            if (!std.mem.eql(u8, e.uri, key)) {
                i += 1;
                continue;
            }
            found = true;
            if (e.pipe) |p| p.terminate(false);
            self.own.termChild(e.own);
            self.allocator().free(e.uri);
            _ = self.endpoints.orderedRemove(i);
        }
        if (!found) return error.NoEnt;
        if (self.own.options.reconnect_stop & c.ZMQ_RECONNECT_STOP_AFTER_DISCONNECT != 0) self.disconnected = true;
    }

    fn forgetInproc(self: *SocketBase, pipe: *Pipe) void {
        for (self.inprocs.items, 0..) |entry, i| {
            if (entry.pipe != pipe) continue;
            self.allocator().free(entry.uri);
            _ = self.inprocs.orderedRemove(i);
            return;
        }
    }

    fn setLastEndpoint(self: *SocketBase, uri: []const u8) error{NoMem}!void {
        self.last_endpoint.clearRetainingCapacity();
        self.last_endpoint.appendSlice(self.allocator(), uri) catch return error.NoMem;
    }

    /// Sends `msg`. On success the message is reset to empty.
    pub fn send(self: *SocketBase, msg: *Msg, flags: c_int) err.Error!void {
        self.lock();
        defer self.unlock();
        if (self.ctx_terminated) return error.Term;
        if (!msg.check()) return error.Fault;

        try self.processCommands(0, true);

        msg.resetFlags(Flags.more);
        if (flags & c.ZMQ_SNDMORE != 0) msg.setFlags(Flags.more);
        msg.resetMetadata();

        const nonblocking = flags & c.ZMQ_DONTWAIT != 0 or self.own.options.sndtimeo == 0;
        if (self.xsend(msg)) |_| {
            return;
        } else |e| switch (e) {
            // An interrupted multipart message is silently dropped
            // when blocking (libzmq's -2 convention).
            error.Dropped => {
                if (!nonblocking) {
                    msg.close() catch unreachable;
                    msg.init();
                    return;
                }
                return error.Again;
            },
            error.Again => if (nonblocking) return error.Again,
            else => |other| return other,
        }

        // Block until the message is sent or the timeout expires.
        var timeout = self.own.options.sndtimeo;
        const end = if (timeout < 0) 0 else clock.nowMs() + @as(u64, @intCast(timeout));
        while (true) {
            try self.processCommands(timeout, false);
            if (self.xsend(msg)) |_| return else |e| switch (e) {
                error.Again, error.Dropped => {},
                else => |other| return other,
            }
            if (timeout > 0) {
                const now = clock.nowMs();
                if (now >= end) return error.Again;
                timeout = @intCast(end - now);
            }
        }
    }

    /// Receives into `msg` (an initialised message, whose content is released).
    pub fn recv(self: *SocketBase, msg: *Msg, flags: c_int) err.Error!void {
        self.lock();
        defer self.unlock();
        if (self.ctx_terminated) return error.Term;
        if (!msg.check()) return error.Fault;

        // Process commands now and then even when messages keep coming,
        // so that e.g. pipe termination is not starved.
        self.ticks += 1;
        if (self.ticks == inbound_poll_rate) {
            try self.processCommands(0, false);
            self.ticks = 0;
        }

        if (self.xrecv(msg)) |_| {
            self.extractFlags(msg);
            return;
        } else |e| if (e != error.Again) return e;

        if (flags & c.ZMQ_DONTWAIT != 0 or self.own.options.rcvtimeo == 0) {
            try self.processCommands(0, false);
            self.ticks = 0;
            try self.xrecv(msg);
            self.extractFlags(msg);
            return;
        }

        var timeout = self.own.options.rcvtimeo;
        const end = if (timeout < 0) 0 else clock.nowMs() + @as(u64, @intCast(timeout));
        // Don't block on the first pass if we haven't checked commands lately.
        var block = self.ticks != 0;
        while (true) {
            try self.processCommands(if (block) timeout else 0, false);
            if (self.xrecv(msg)) |_| {
                self.ticks = 0;
                break;
            } else |e| if (e != error.Again) return e;
            block = true;
            if (timeout > 0) {
                const now = clock.nowMs();
                if (now >= end) return error.Again;
                timeout = @intCast(end - now);
            }
        }
        self.extractFlags(msg);
    }

    fn extractFlags(self: *SocketBase, msg: *const Msg) void {
        std.debug.assert(!msg.isRoutingId() or self.own.options.recv_routing_id);
        self.rcvmore = msg.hasMore();
    }

    // --- monitor --------------------------------------------------------------

    /// zmq_socket_monitor[_versioned]: publish `events` on a new socket of
    /// `socket_type` bound to the inproc `endpoint`; a null endpoint stops
    /// monitoring.
    pub fn monitor(self: *SocketBase, endpoint: ?[]const u8, events: u64, event_version: c_int, socket_type: c_int) err.Error!void {
        self.monitor_sync.lock();
        defer self.monitor_sync.unlock();
        if (self.ctx_terminated) return error.Term;
        // Version 1 events are 16 bits wide.
        if (event_version == 1 and events >> 16 != 0) return error.Inval;

        const uri = endpoint orelse {
            self.stopMonitor(true);
            return;
        };
        const parsed = try parseUri(uri);
        if (parsed.protocol != .inproc) return error.ProtoNoSupport;

        if (self.monitor_socket != null) self.stopMonitor(true);
        // One-way socket types that support SNDMORE.
        switch (socket_type) {
            c.ZMQ_PAIR, c.ZMQ_PUB, c.ZMQ_PUSH => {},
            else => return error.Inval,
        }

        self.monitor_events = events;
        self.monitor_event_version = event_version;
        const s = try self.own.object.ctx.createSocket(socket_type);
        self.monitor_socket = s;
        // Never hold up context termination on pending events.
        const linger: c_int = 0;
        s.setsockopt(c.ZMQ_LINGER, std.mem.asBytes(&linger)) catch unreachable;
        s.bind(uri) catch |e| {
            self.stopMonitor(false);
            return e;
        };
    }

    /// Raises `event` if it is monitored. The endpoints are the local and
    /// remote addresses of the connection, if any.
    pub fn event(self: *SocketBase, event_type: u64, values: []const u64, pair: EndpointPair) void {
        self.monitor_sync.lock();
        defer self.monitor_sync.unlock();
        if (self.monitor_events & event_type != 0) self.monitorEvent(event_type, values, pair);
    }

    /// Raises an event with one value (an fd, errno, interval, ...).
    /// Called from io threads too.
    pub fn eventValue(self: *SocketBase, event_type: u64, pair: EndpointPair, value: u64) void {
        self.event(event_type, &.{value}, pair);
    }

    /// Sends one event, in the monitor's format version. Caller holds
    /// `monitor_sync`. Sends block, as libzmq's: an event raised before the
    /// reader has connected to the monitor endpoint waits for it (tests
    /// connect the reader after the monitored socket has started its
    /// handshake). Context termination interrupts a blocked send.
    fn monitorEvent(self: *SocketBase, event_type: u64, values: []const u64, pair: EndpointPair) void {
        const s = self.monitor_socket orelse return;
        switch (self.monitor_event_version) {
            1 => {
                // [u16 event, u32 value] then the endpoint.
                std.debug.assert(event_type <= std.math.maxInt(u16) and values.len == 1);
                var head: [6]u8 = undefined;
                std.mem.writeInt(u16, head[0..2], @intCast(event_type), .native);
                std.mem.writeInt(u32, head[2..6], @truncate(values[0]), .native);
                if (!sendFrame(s, &head, true)) return;
                _ = sendFrame(s, pair.identifier(), false);
            },
            2 => {
                // event, value count, values..., local endpoint, remote endpoint.
                if (!sendFrame(s, std.mem.asBytes(&event_type), true)) return;
                const count: u64 = values.len;
                if (!sendFrame(s, std.mem.asBytes(&count), true)) return;
                for (values) |v| if (!sendFrame(s, std.mem.asBytes(&v), true)) return;
                if (!sendFrame(s, pair.local, true)) return;
                _ = sendFrame(s, pair.remote, false);
            },
            else => {},
        }
    }

    fn sendFrame(s: *SocketBase, bytes: []const u8, more: bool) bool {
        var m: Msg = undefined;
        m.initBuffer(bytes) catch return false;
        const flags: c_int = if (more) c.ZMQ_SNDMORE else 0;
        s.send(&m, flags) catch {
            m.close() catch {};
            return false;
        };
        return true;
    }

    /// Caller holds `monitor_sync`.
    fn stopMonitor(self: *SocketBase, send_stopped_event: bool) void {
        const s = self.monitor_socket orelse return;
        if (send_stopped_event and self.monitor_events & c.ZMQ_EVENT_MONITOR_STOPPED != 0)
            self.monitorEvent(c.ZMQ_EVENT_MONITOR_STOPPED, &.{0}, .{});
        s.close();
        self.monitor_socket = null;
        self.monitor_events = 0;
    }

    /// zmq_socket_get_peer_state (ROUTER only): ZMQ_POLLOUT if a message
    /// to `routing_id` can be sent without blocking.
    pub fn getPeerState(self: *SocketBase, routing_id: []const u8) err.Error!c_int {
        self.lock();
        defer self.unlock();
        const router: *Router = switch (self.variant) {
            .router => |*r| r,
            else => return error.NotSup,
        };
        const op = router.out_pipes.get(routing_id) orelse return error.HostUnreach;
        return if (op.pipe.checkHwm()) c.ZMQ_POLLOUT else 0;
    }

    /// zmq_close: hand the socket to the reaper, which finishes termination
    /// asynchronously.
    pub fn close(self: *SocketBase) void {
        // Read before handing the socket over: from then on the reaper may
        // free an ordinary socket. A thread-safe one waits for our unlock
        // (startReaping takes the lock).
        const thread_safe = self.thread_safe;
        if (thread_safe) {
            self.sync.lock();
            // Pollers must not be woken for a socket that is going away.
            self.safe_mailbox.clearSignalers();
        }
        @atomicStore(u32, &self.tag, tag_bad, .release);
        self.own.object.sendReap(self);
        if (thread_safe) self.sync.unlock();
    }

    /// zmq_disconnect_peer (SERVER and PEER).
    /// zmq_join / zmq_leave (DISH only).
    pub fn join(self: *SocketBase, group: []const u8) err.Error!void {
        self.lock();
        defer self.unlock();
        return switch (self.variant) {
            .dish => |*d| d.xjoin(self, group),
            else => error.NotSup,
        };
    }

    pub fn leave(self: *SocketBase, group: []const u8) err.Error!void {
        self.lock();
        defer self.unlock();
        return switch (self.variant) {
            .dish => |*d| d.xleave(self, group),
            else => error.NotSup,
        };
    }

    pub fn disconnectPeer(self: *SocketBase, routing_id: u32) err.Error!void {
        self.lock();
        defer self.unlock();
        return switch (self.variant) {
            .server => |*sv| sv.disconnectPeer(routing_id),
            .peer => |*p| p.server.disconnectPeer(routing_id),
            else => error.NotSup,
        };
    }

    /// zmq_connect_peer (PEER only): connects and returns the routing id of
    /// the new connection.
    pub fn connectPeer(self: *SocketBase, uri: []const u8) err.Error!u32 {
        self.lock();
        defer self.unlock();
        const peer = switch (self.variant) {
            .peer => |*p| p,
            else => return error.NotSup,
        };
        // The routing id comes from the pipe, which IMMEDIATE defers.
        if (self.own.options.immediate == 1) return error.Fault;
        try self.connect(uri);
        return peer.last_routing_id;
    }

    /// zmq_poller: wake `signaler` whenever a command arrives.
    pub fn addSignaler(self: *SocketBase, signaler: *Signaler) error{NoMem}!void {
        try self.safe_mailbox.addSignaler(signaler);
    }

    pub fn removeSignaler(self: *SocketBase, signaler: *Signaler) void {
        self.safe_mailbox.removeSignaler(signaler);
    }

    pub fn hasIn(self: *SocketBase) bool {
        return switch (self.variant) {
            inline else => |*v| v.xhasIn(self),
        };
    }

    pub fn hasOut(self: *SocketBase) bool {
        return switch (self.variant) {
            inline else => |*v| v.xhasOut(self),
        };
    }

    fn xsend(self: *SocketBase, msg: *Msg) XError!void {
        return switch (self.variant) {
            inline else => |*v| v.xsend(self, msg),
        };
    }

    fn xrecv(self: *SocketBase, msg: *Msg) err.Error!void {
        const result = switch (self.variant) {
            inline else => |*v| v.xrecv(self, msg),
        };
        result catch |e| return switch (e) {
            error.Dropped => unreachable, // only produced on send
            else => |other| other,
        };
    }

    /// Errors returned by socket-type send/recv hooks.
    pub const XError = err.Error || error{Dropped};

    // --- pipes --------------------------------------------------------------

    pub fn attachPipe(self: *SocketBase, pipe: *Pipe, subscribe_to_all: bool, locally_initiated: bool) error{NoMem}!void {
        pipe.setEventSink(.{ .socket = self });
        self.pipes.append(self.allocator(), pipe) catch return error.NoMem;
        switch (self.variant) {
            inline else => |*v| try v.xattachPipe(self, pipe, subscribe_to_all, locally_initiated),
        }
        // A pipe attached during termination is terminated right away.
        if (self.own.isTerminating()) {
            self.own.registerTermAcks(1);
            pipe.terminate(false);
        }
    }

    pub fn readActivated(self: *SocketBase, pipe: *Pipe) void {
        switch (self.variant) {
            inline else => |*v| v.xreadActivated(self, pipe),
        }
    }

    pub fn writeActivated(self: *SocketBase, pipe: *Pipe) void {
        switch (self.variant) {
            inline else => |*v| v.xwriteActivated(self, pipe),
        }
    }

    /// The session reconnected and replaced the pipe's queue.
    pub fn hiccuped(self: *SocketBase, pipe: *Pipe) void {
        if (self.own.options.immediate == 1) {
            pipe.terminate(false);
            return;
        }
        switch (self.variant) {
            inline else => |*v| if (@hasDecl(@TypeOf(v.*), "xhiccuped")) v.xhiccuped(self, pipe),
        }
    }

    pub fn pipeTerminated(self: *SocketBase, pipe: *Pipe) void {
        switch (self.variant) {
            inline else => |*v| v.xpipeTerminated(self, pipe),
        }
        self.forgetInproc(pipe);
        for (self.endpoints.items) |*e| {
            if (e.pipe == pipe) e.pipe = null;
        }
        if (std.mem.indexOfScalar(*Pipe, self.pipes.items, pipe)) |i| _ = self.pipes.swapRemove(i);
        if (self.own.isTerminating()) self.own.unregisterTermAck();
    }

    // --- commands -----------------------------------------------------------

    pub fn processCommands(self: *SocketBase, timeout: i32, throttle: bool) err.Error!void {
        if (timeout == 0 and throttle) {
            // Checking the mailbox costs a syscall when it is idle; on the
            // send fast path do it at most once per max_command_delay.
            const now = clock.ticks();
            if (now >= self.last_command_ticks and now - self.last_command_ticks <= max_command_delay) return;
            self.last_command_ticks = now;
        }

        // Wait (up to `timeout`) for the first command, then drain the rest.
        var first = true;
        while (true) : (first = false) {
            const wait = if (first) timeout else 0;
            const received = if (self.thread_safe) self.safe_mailbox.recv(wait) else self.mailbox.recv(wait);
            if (received) |cmd| {
                cmd.destination.processCommand(cmd);
            } else |e| switch (e) {
                error.Intr => if (first) return error.Intr,
                error.Again => break,
                else => unreachable,
            }
        }
        if (self.ctx_terminated) return error.Term;
    }

    pub fn processCommand(self: *SocketBase, cmd: Command) void {
        switch (cmd.args) {
            .stop => {
                // zmq_ctx_term: the monitor socket is ours, close it so it
                // doesn't hold up termination.
                self.monitor_sync.lock();
                self.stopMonitor(true);
                self.monitor_sync.unlock();
                self.ctx_terminated = true;
            },
            .bind => |pipe| {
                self.attachPipe(pipe, false, false) catch @panic("out of memory");
                self.own.processSeqnum();
            },
            .pipe_stats_publish => |ps| {
                self.event(c.ZMQ_EVENT_PIPES_STATS, &.{ ps.outbound, ps.inbound }, ps.endpoint.*);
                ps.endpoint.destroy(self.allocator());
            },
            .inproc_connected => |ic| {
                if (ic.disconnect_msg.size() > 0) {
                    ic.pipe.disconnect_msg.close() catch unreachable;
                    ic.pipe.disconnect_msg = ic.disconnect_msg;
                }
                ic.pipe.peerConnected(ic.hwms);
                self.own.processSeqnum();
            },
            .own => |child| {
                self.own.processOwn(child);
                self.own.processSeqnum();
            },
            .term_req => |child| self.own.processTermReq(child),
            .term => |linger| self.processTerm(linger),
            .term_ack => self.own.processTermAck(),
            .term_endpoint => |ep| {
                // A session gave up on its endpoint.
                self.termEndpointLocked(ep) catch {};
                self.allocator().free(ep);
            },
            else => unreachable,
        }
    }

    pub fn processTerm(self: *SocketBase, linger: i32) void {
        // Nobody can connect to us any more.
        self.own.object.ctx.unregisterEndpoints(self);
        // Ask all pipes to terminate and wait for their acks.
        for (self.pipes.items) |p| {
            // Only inproc pipes may carry a disconnect message.
            p.sendDisconnectMsg();
            p.terminate(false);
        }
        self.own.registerTermAcks(@intCast(self.pipes.items.len));
        self.own.processTerm(linger);
    }

    // --- reaper side --------------------------------------------------------

    const poll_sink_vtable: Poller.Sink.VTable = .{ .inEvent = inEventThunk };

    fn inEventThunk(ptr: *anyopaque) void {
        const self: *SocketBase = @ptrCast(@alignCast(ptr));
        self.inEvent();
    }

    /// Called in the reaper thread: watch our mailbox from there and start
    /// terminating.
    pub fn startReaping(self: *SocketBase, poller: *Poller) void {
        self.poller = poller;
        const fd = if (!self.thread_safe) self.mailbox.getFd() else fd: {
            self.sync.lock();
            defer self.sync.unlock();
            self.reaper_signaler = Signaler.init() catch @panic("out of file descriptors");
            const rs = &self.reaper_signaler.?;
            self.safe_mailbox.addSignaler(rs) catch @panic("out of memory");
            // Commands may already be queued.
            rs.send();
            break :fd rs.getFd();
        };
        self.handle = poller.addFd(fd, .{ .ptr = self, .vtable = &poll_sink_vtable }) catch @panic("out of memory");
        poller.setPollin(self.handle.?);
        self.own.terminate();
        self.checkDestroy();
    }

    fn inEvent(self: *SocketBase) void {
        {
            self.lock();
            defer self.unlock();
            if (self.reaper_signaler) |*rs| rs.recv();
            self.processCommands(0, false) catch {};
        }
        self.checkDestroy();
    }

    fn checkDestroy(self: *SocketBase) void {
        if (!self.destroyed) return;
        self.poller.?.rmFd(self.handle.?);
        const ctx = self.own.object.ctx;
        ctx.destroySocket(self);
        self.own.object.sendReaped();
        self.destroy();
    }
};
