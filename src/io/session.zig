// SPDX-License-Identifier: MPL-2.0
//! The io-thread side of one network connection (libzmq's session_base_t):
//! owns the pipe to the socket and the engine that speaks ZMTP on the wire,
//! and survives the engine across reconnects. Connecting sessions start a
//! connecter; accepted ones are created by a listener with their engine.
//!
//! Lifetime: a child of the socket in the ownership tree. Termination waits
//! for the pipe to drain (up to ZMQ_LINGER) before acking.
//! Diagrams: src/io/README.md.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const Flags = @import("../core/msg.zig").Flags;
const group_max_length = @import("../core/msg.zig").group_max_length;
const Object = @import("../actor/object.zig").Object;
const Own = @import("../actor/own.zig").Own;
const Command = @import("../actor/command.zig").Command;
const IoThread = @import("../actor/io_thread.zig").IoThread;
const Poller = @import("../poll/poller.zig");
const Pipe = @import("../pipe/pipe.zig").Pipe;
const Options = @import("../sock/options.zig").Options;
const SocketBase = @import("../sock/socket_base.zig").SocketBase;
const Address = @import("../net/address.zig").Address;
const StreamEngine = @import("stream_engine.zig").StreamEngine;
const UdpEngine = @import("udp_engine.zig").UdpEngine;
const EndpointPair = @import("endpoint.zig").EndpointPair;
const Connecter = @import("connecter.zig").Connecter;

const linger_timer_id = 0x20;

pub const Session = struct {
    own: Own,
    io_thread: *IoThread,
    /// Connecting side (reconnects); false for accepted connections.
    active: bool,
    socket: *SocketBase,
    /// Where to connect (owned); null for accepted connections.
    addr: ?*Address,
    pipe: ?*Pipe = null,
    /// Pipe to the ZAP handler (inproc://zeromq.zap.01), if authenticating.
    zap_pipe: ?*Pipe = null,
    /// Pipes detached on reconnect with ZMQ_IMMEDIATE, still terminating.
    terminating_pipes: std.ArrayList(*Pipe) = .empty,
    /// The last message pulled from the pipe had MORE set.
    incomplete_in: bool = false,
    /// Termination was requested but waits for the pipes.
    pending: bool = false,
    engine: ?Engine = null,
    has_linger_timer: bool = false,
    /// REQ sessions check that replies have the request envelope shape.
    req_state: ReqState = .bottom,
    /// RADIO and DISH sessions send each message as a group frame then a
    /// body frame.
    group_state: GroupState = .group,
    /// RADIO: the message whose group frame was sent, body still to go.
    pending_msg: Msg = .empty(),
    /// DISH: the group frame received, body still to come.
    group_msg: Msg = .empty(),
    /// ZMQ_HELLO_MSG goes out first on each new connection.
    hello_pending: bool = true,

    /// A TCP/IPC connection or a UDP endpoint.
    const Engine = union(enum) {
        stream: *StreamEngine,
        udp: *UdpEngine,

        fn terminate(self: Engine) void {
            switch (self) {
                inline else => |e| e.terminate(),
            }
        }

        fn restartInput(self: Engine) bool {
            return switch (self) {
                inline else => |e| e.restartInput(),
            };
        }

        fn restartOutput(self: Engine) void {
            switch (self) {
                inline else => |e| e.restartOutput(),
            }
        }

        fn zapMsgAvailable(self: Engine) void {
            // UDP has no security handshake.
            self.stream.zapMsgAvailable();
        }

        fn getEndpoint(self: Engine) EndpointPair {
            return switch (self) {
                .stream => |e| e.getEndpoint(),
                .udp => .{},
            };
        }

        fn hasHandshakeStage(self: Engine) bool {
            return switch (self) {
                .stream => |e| e.hasHandshakeStage(),
                .udp => false,
            };
        }

        fn plug(self: Engine, io_thread: *IoThread, session: *Session) void {
            switch (self) {
                inline else => |e| e.plug(io_thread, session),
            }
        }
    };

    const ReqState = enum { bottom, request_id, body };
    const GroupState = enum { group, body };

    pub fn fromObject(o: *Object) *Session {
        return fromOwn(@fieldParentPtr("object", o));
    }

    pub fn fromOwn(o: *Own) *Session {
        return @fieldParentPtr("own", o);
    }

    fn allocator(self: *const Session) std.mem.Allocator {
        return self.own.object.ctx.allocator;
    }

    fn options(self: *Session) *Options {
        return &self.own.options;
    }

    fn poller(self: *Session) *Poller {
        return &self.io_thread.poller;
    }

    /// Takes ownership of `addr`.
    pub fn create(io_thread: *IoThread, active: bool, socket: *SocketBase, opts: Options, addr: ?*Address) error{NoMem}!*Session {
        const ctx = io_thread.object.ctx;
        const self = ctx.allocator.create(Session) catch return error.NoMem;
        self.* = .{
            .own = .{ .object = .{ .ctx = ctx, .tid = io_thread.object.tid, .kind = .session }, .options = opts },
            .io_thread = io_thread,
            .active = active,
            .socket = socket,
            .addr = addr,
        };
        self.own.options.linger.store(opts.linger.load(.acquire), .release);
        return self;
    }

    pub fn destroy(self: *Session) void {
        std.debug.assert(self.pipe == null and self.zap_pipe == null);
        if (self.has_linger_timer) {
            self.poller().cancelTimer(self.sink(), linger_timer_id);
            self.has_linger_timer = false;
        }
        if (self.engine) |e| e.terminate();
        if (self.addr) |a| a.destroy();
        self.pending_msg.close() catch unreachable;
        self.group_msg.close() catch unreachable;
        self.terminating_pipes.deinit(self.allocator());
        self.own.deinit();
        self.allocator().destroy(self);
    }

    pub fn getSocket(self: *const Session) *SocketBase {
        return self.socket;
    }

    pub fn attachPipe(self: *Session, pipe: *Pipe) void {
        std.debug.assert(!self.own.isTerminating() and self.pipe == null);
        self.pipe = pipe;
        pipe.setEventSink(.{ .session = self });
    }

    /// Next message for the engine to send; error.Again if none.
    pub fn pullMsg(self: *Session, msg: *Msg) err.Error!void {
        return switch (self.options().type) {
            c.ZMQ_RADIO => self.radioPullMsg(msg),
            c.ZMQ_DISH => self.dishPullMsg(msg),
            // libzmq's hello_msg_session_t serves the other types.
            c.ZMQ_REQ => self.basePullMsg(msg),
            else => self.helloPullMsg(msg),
        };
    }

    fn helloPullMsg(self: *Session, msg: *Msg) err.Error!void {
        const o = self.options();
        if (self.hello_pending and o.can_send_hello_msg and o.hello_msg_size > 0) {
            self.hello_pending = false;
            try msg.initBuffer(o.helloMsg());
            return;
        }
        return self.basePullMsg(msg);
    }

    fn basePullMsg(self: *Session, msg: *Msg) err.Error!void {
        const p = self.pipe orelse return error.Again;
        if (!p.read(msg)) return error.Again;
        self.incomplete_in = msg.hasMore();
    }

    /// Hands a received message to the socket. On success `msg` is reset.
    pub fn pushMsg(self: *Session, msg: *Msg) err.Error!void {
        return switch (self.options().type) {
            c.ZMQ_REQ => self.reqPushMsg(msg),
            c.ZMQ_RADIO => self.radioPushMsg(msg),
            c.ZMQ_DISH => self.dishPushMsg(msg),
            else => self.basePushMsg(msg),
        };
    }

    fn basePushMsg(self: *Session, msg: *Msg) err.Error!void {
        // Commands other than subscribe/cancel stay in the engine.
        if (msg.flags & Flags.command != 0 and !msg.isSubscribe() and !msg.isCancel()) return;
        if (self.pipe) |p| {
            if (p.write(msg)) {
                msg.init();
                return;
            }
        }
        return error.Again;
    }

    /// Port of req_session_t::push_msg: a reply must be an (optional
    /// request id,) empty delimiter, body parts sequence.
    fn reqPushMsg(self: *Session, msg: *Msg) err.Error!void {
        // Commands are for the engine; they don't affect the state machine.
        if (msg.flags & Flags.command != 0) return;
        const flags = msg.flags & ~Flags.shared;
        switch (self.req_state) {
            .bottom => if (flags == Flags.more) {
                // ZMQ_CORRELATE puts a 4-byte request id first.
                if (msg.size() == @sizeOf(u32)) {
                    self.req_state = .request_id;
                    return self.basePushMsg(msg);
                }
                if (msg.size() == 0) {
                    self.req_state = .body;
                    return self.basePushMsg(msg);
                }
            },
            .request_id => if (flags == Flags.more and msg.size() == 0) {
                self.req_state = .body;
                return self.basePushMsg(msg);
            },
            .body => {
                if (flags == Flags.more) return self.basePushMsg(msg);
                if (flags == 0) {
                    self.req_state = .bottom;
                    return self.basePushMsg(msg);
                }
            },
        }
        return error.Fault;
    }

    /// Port of radio_session_t::push_msg: JOIN and LEAVE commands from a
    /// DISH peer become join and leave messages for the socket.
    fn radioPushMsg(self: *Session, msg: *Msg) err.Error!void {
        if (msg.flags & Flags.command == 0) return self.basePushMsg(msg);
        const data = msg.slice();
        var join_leave: Msg = .empty();
        const group = if (std.mem.startsWith(u8, data, "\x04JOIN")) blk: {
            join_leave.initJoin();
            break :blk data[5..];
        } else if (std.mem.startsWith(u8, data, "\x05LEAVE")) blk: {
            join_leave.initLeave();
            break :blk data[6..];
        } else return self.basePushMsg(msg);
        join_leave.setGroup(group) catch |e| {
            join_leave.close() catch unreachable;
            // A group name too long for DISH to have sent is a protocol error.
            return if (e == error.Inval) error.Proto else e;
        };
        self.basePushMsg(&join_leave) catch |e| {
            join_leave.close() catch unreachable;
            return e;
        };
        msg.close() catch unreachable;
        msg.init();
    }

    /// Port of radio_session_t::pull_msg: each message goes out as a group
    /// frame (with MORE) followed by the body.
    fn radioPullMsg(self: *Session, msg: *Msg) err.Error!void {
        switch (self.group_state) {
            .group => {
                try self.basePullMsg(&self.pending_msg);
                const group = std.mem.span(self.pending_msg.groupName());
                try msg.initBuffer(group);
                msg.setFlags(Flags.more);
                self.group_state = .body;
            },
            .body => {
                msg.* = self.pending_msg;
                self.pending_msg.init();
                self.group_state = .group;
            },
        }
    }

    /// Port of dish_session_t::push_msg: a group frame (with MORE) then a
    /// single-part body, which gets the group.
    fn dishPushMsg(self: *Session, msg: *Msg) err.Error!void {
        // Heartbeats and other commands are not part of the sequence.
        if (msg.flags & Flags.command != 0) return self.basePushMsg(msg);
        if (self.group_state == .group) {
            if (!msg.hasMore() or msg.size() > group_max_length) return error.Fault;
            self.group_msg.move(msg) catch unreachable;
            self.group_state = .body;
            return;
        }
        // Thread-safe sockets don't take multipart messages.
        if (msg.hasMore()) return error.Fault;
        // A retry after error.Again already has its group.
        if (msg.groupName()[0] == 0) {
            try msg.setGroup(self.group_msg.slice());
            self.group_msg.close() catch unreachable;
            self.group_msg.init();
        }
        try self.basePushMsg(msg);
        self.group_state = .group;
    }

    /// Port of dish_session_t::pull_msg: join and leave messages from the
    /// socket go out as JOIN and LEAVE commands.
    fn dishPullMsg(self: *Session, msg: *Msg) err.Error!void {
        try self.basePullMsg(msg);
        if (!msg.isJoin() and !msg.isLeave()) return;
        const name: []const u8 = if (msg.isJoin()) "\x04JOIN" else "\x05LEAVE";
        const group = std.mem.span(msg.groupName());
        var command: Msg = .empty();
        try command.initSize(name.len + group.len);
        @memcpy(command.slice()[0..name.len], name);
        @memcpy(command.slice()[name.len..], group);
        command.setFlags(Flags.command);
        msg.close() catch unreachable;
        msg.* = command;
    }

    pub fn readZapMsg(self: *Session, msg: *Msg) err.Error!void {
        const p = self.zap_pipe orelse return error.NotConn;
        if (!p.read(msg)) return error.Again;
    }

    pub fn writeZapMsg(self: *Session, msg: *Msg) err.Error!void {
        const p = self.zap_pipe orelse return error.NotConn;
        if (!p.write(msg)) return error.NotConn;
        if (!msg.hasMore()) p.flush();
        msg.init();
    }

    /// Forget per-connection state before reconnecting.
    pub fn reset(self: *Session) void {
        self.req_state = .bottom;
        self.hello_pending = true;
        self.group_state = .group;
        self.pending_msg.close() catch unreachable;
        self.pending_msg.init();
        self.group_msg.close() catch unreachable;
        self.group_msg.init();
    }

    pub fn flush(self: *Session) void {
        if (self.pipe) |p| p.flush();
    }

    pub fn rollback(self: *Session) void {
        if (self.pipe) |p| p.rollback();
    }

    /// Drops half-written and half-read multipart messages after the
    /// engine died, so the next connection starts on a message boundary.
    fn cleanPipes(self: *Session) void {
        const p = self.pipe.?;
        p.rollback();
        p.flush();
        while (self.incomplete_in) {
            var msg: Msg = .empty();
            self.pullMsg(&msg) catch unreachable;
            msg.close() catch unreachable;
        }
    }

    // --- pipe events ----------------------------------------------------------

    pub fn pipeTerminated(self: *Session, pipe: *Pipe) void {
        if (self.pipe == pipe) {
            self.pipe = null;
            if (self.has_linger_timer) {
                self.poller().cancelTimer(self.sink(), linger_timer_id);
                self.has_linger_timer = false;
            }
        } else if (self.zap_pipe == pipe) {
            self.zap_pipe = null;
        } else {
            const i = std.mem.indexOfScalar(*Pipe, self.terminating_pipes.items, pipe).?;
            _ = self.terminating_pipes.swapRemove(i);
        }

        // ZMQ_STREAM: the socket closed this connection.
        if (!self.own.isTerminating() and self.options().raw_socket) {
            if (self.engine) |e| {
                e.terminate();
                self.engine = null;
            }
            self.own.terminate();
        }

        // Termination was waiting for the pipes to go away.
        if (self.pending and self.pipe == null and self.zap_pipe == null and self.terminating_pipes.items.len == 0) {
            self.pending = false;
            self.own.processTerm(0);
        }
    }

    pub fn readActivated(self: *Session, pipe: *Pipe) void {
        if (pipe != self.pipe and pipe != self.zap_pipe) return; // being detached
        const e = self.engine orelse {
            if (self.pipe) |p| _ = p.checkRead();
            return;
        };
        if (pipe == self.pipe) e.restartOutput() else e.zapMsgAvailable();
    }

    pub fn writeActivated(self: *Session, pipe: *Pipe) void {
        if (pipe != self.pipe) return; // being detached
        if (self.engine) |e| _ = e.restartInput();
    }

    pub fn hiccuped(_: *Session, _: *Pipe) void {
        // Hiccups only travel from session to socket.
        unreachable;
    }

    // --- engine ---------------------------------------------------------------

    /// Connects to the ZAP handler, if there is one.
    pub fn zapConnect(self: *Session) err.Error!void {
        if (self.zap_pipe != null) return;
        const ctx = self.own.object.ctx;
        const peer = ctx.findEndpoint("inproc://zeromq.zap.01") orelse return error.ConnRefused;
        std.debug.assert(peer.options.type == c.ZMQ_REP or peer.options.type == c.ZMQ_ROUTER or peer.options.type == c.ZMQ_SERVER);

        const pipes = Pipe.createPair(.{ &self.own.object, &peer.socket.own.object }, .{ 0, 0 }, .{ false, false }) catch @panic("out of memory");
        self.zap_pipe = pipes[0];
        pipes[0].setNoDelay();
        pipes[0].setEventSink(.{ .session = self });
        // findEndpoint already incremented the peer's seqnum.
        self.own.object.sendBind(&peer.socket.own, pipes[1], false);

        if (peer.options.recv_routing_id) {
            var id: Msg = .empty();
            id.setFlags(Flags.routing_id);
            std.debug.assert(pipes[0].write(&id));
            pipes[0].flush();
        }
    }

    pub fn zapEnabled(self: *Session) bool {
        return self.options().mechanism != c.ZMQ_NULL or self.options().zap_domain_size > 0;
    }

    fn processAttach(self: *Session, engine: Engine) void {
        std.debug.assert(self.engine == null);
        self.engine = engine;
        if (!engine.hasHandshakeStage()) self.engineReady();
        engine.plug(self.io_thread, self);
    }

    /// The handshake succeeded: connect the engine to the socket.
    pub fn engineReady(self: *Session) void {
        if (self.pipe != null or self.own.isTerminating()) return;
        const o = self.options();
        const conflate = o.effectiveConflate();
        const pipes = Pipe.createPair(
            .{ &self.own.object, &self.socket.own.object },
            .{ if (conflate) -1 else o.rcvhwm, if (conflate) -1 else o.sndhwm },
            .{ conflate, conflate },
        ) catch @panic("out of memory");
        pipes[0].setEventSink(.{ .session = self });
        const pair = self.engine.?.getEndpoint();
        pipes[0].setEndpointPair(pair);
        pipes[1].setEndpointPair(pair);
        self.pipe = pipes[0];
        self.own.object.sendBind(&self.socket.own, pipes[1], true);
    }

    pub const ErrorReason = enum { connection, timeout, protocol };

    /// The engine died (and freed itself).
    pub fn engineError(self: *Session, handshaked: bool, reason: ErrorReason) void {
        self.engine = null;
        if (self.pipe) |p| {
            self.cleanPipes();
            const o = self.options();
            // An accepted peer that went away: ZMQ_DISCONNECT_MSG.
            if (!self.active and handshaked and o.can_recv_disconnect_msg and o.disconnect_msg_size > 0) {
                p.setDisconnectMsg(o.disconnectMsg());
                p.sendDisconnectMsg();
            }
            // A connection we'll re-establish: ZMQ_HICCUP_MSG.
            if (self.active and handshaked and o.can_recv_hiccup_msg and o.hiccup_msg_size > 0) {
                p.sendHiccupMsg(o.hiccupMsg());
            }
        }

        switch (reason) {
            .connection, .timeout => if (self.active) {
                self.reconnect();
            } else {
                self.terminateOnError();
            },
            .protocol => self.terminateOnError(),
        }

        // There may be only a delimiter left in the pipes.
        if (self.pipe) |p| _ = p.checkRead();
        if (self.zap_pipe) |p| _ = p.checkRead();
    }

    fn terminateOnError(self: *Session) void {
        if (self.pending) {
            if (self.pipe) |p| p.terminate(false);
            if (self.zap_pipe) |p| p.terminate(false);
        } else {
            self.own.terminate();
        }
    }

    fn reconnect(self: *Session) void {
        // ZMQ_IMMEDIATE: messages wait in the socket, not in a pipe to a
        // peer that isn't there; drop the pipe and recreate it on connect.
        if (self.pipe != null and self.options().immediate == 1 and self.addr.?.protocol != .udp) {
            const p = self.pipe.?;
            p.hiccup();
            p.terminate(false);
            self.terminating_pipes.append(self.allocator(), p) catch @panic("out of memory");
            self.pipe = null;
            if (self.has_linger_timer) {
                self.poller().cancelTimer(self.sink(), linger_timer_id);
                self.has_linger_timer = false;
            }
        }

        // A ZAP reply to the dead connection's request must not reach the
        // next handshake: on a new engine with no mechanism yet it would
        // crash, and a later handshake would take it as its own reply (the
        // request id is always "1"). libzmq keeps the pipe; we let the next
        // handshake open a new one.
        if (self.zap_pipe) |p| {
            p.terminate(false);
            self.terminating_pipes.append(self.allocator(), p) catch @panic("out of memory");
            self.zap_pipe = null;
        }

        self.reset();

        if (self.options().reconnect_ivl > 0) {
            self.startConnecting(true);
        } else {
            self.sendTermEndpoint();
        }

        // Subscribers resend their subscriptions on the new connection.
        const t = self.options().type;
        if (self.pipe != null and (t == c.ZMQ_SUB or t == c.ZMQ_XSUB or t == c.ZMQ_DISH)) self.pipe.?.hiccup();
    }

    fn sendTermEndpoint(self: *Session) void {
        const ep = self.addr.?.toString(self.allocator()) catch @panic("out of memory");
        self.own.object.sendTermEndpoint(&self.socket.own, ep);
    }

    fn startConnecting(self: *Session, wait: bool) void {
        std.debug.assert(self.active);
        const addr = self.addr.?;
        if (addr.protocol == .udp) {
            // No connection to wait for: the engine starts right away.
            const t = self.options().type;
            const send = t == c.ZMQ_RADIO or t == c.ZMQ_DGRAM;
            const recv = t == c.ZMQ_DISH or t == c.ZMQ_DGRAM;
            const engine = UdpEngine.create(self.allocator(), self.options(), &addr.udp, send, recv) catch |e| switch (e) {
                error.NoMem => @panic("out of memory"),
                // Out of descriptors: like libzmq, give up on the endpoint.
                else => return self.terminateOnError(),
            };
            self.processAttach(.{ .udp = engine });
            return;
        }
        const io_thread = self.own.object.ctx.chooseIoThread(self.options().affinity).?;
        const connecter = Connecter.create(io_thread, self, self.own.options, self.addr.?, wait) catch @panic("out of memory");
        self.own.launchChild(&connecter.own);
    }

    // --- commands ---------------------------------------------------------------

    pub fn processCommand(self: *Session, cmd: Command) void {
        switch (cmd.args) {
            .plug => {
                if (self.active) self.startConnecting(false);
                self.own.processSeqnum();
            },
            .attach => |engine| {
                self.processAttach(.{ .stream = engine });
                self.own.processSeqnum();
            },
            .own => |child| {
                self.own.processOwn(child);
                self.own.processSeqnum();
            },
            .conn_failed => self.sendTermEndpoint(),
            .term_req => |child| self.own.processTermReq(child),
            .term => |linger| self.processTerm(linger),
            .term_ack => self.own.processTermAck(),
            else => unreachable,
        }
    }

    pub fn processTerm(self: *Session, linger: i32) void {
        std.debug.assert(!self.pending);
        // The pipes are already gone: terminate right away.
        if (self.pipe == null and self.zap_pipe == null and self.terminating_pipes.items.len == 0) {
            self.own.processTerm(0);
            return;
        }

        self.pending = true;
        if (self.pipe) |p| {
            // With a finite linger, stop waiting for the peer after it.
            if (linger > 0) {
                std.debug.assert(!self.has_linger_timer);
                self.poller().addTimer(@intCast(linger), self.sink(), linger_timer_id) catch @panic("out of memory");
                self.has_linger_timer = true;
            }
            // Let pending messages go out first unless linger is zero.
            p.terminate(linger != 0);
            // Without an engine nobody would read the delimiter.
            if (self.engine == null) _ = p.checkRead();
        }
        if (self.zap_pipe) |p| p.terminate(false);
    }

    // --- timers -----------------------------------------------------------------

    fn sink(self: *Session) Poller.Sink {
        return .{ .ptr = self, .vtable = &sink_vtable };
    }

    const sink_vtable: Poller.Sink.VTable = .{ .inEvent = unexpectedIn, .timerEvent = timerEvent };

    fn unexpectedIn(_: *anyopaque) void {
        unreachable;
    }

    fn timerEvent(ptr: *anyopaque, id: i32) void {
        const self: *Session = @ptrCast(@alignCast(ptr));
        std.debug.assert(id == linger_timer_id);
        // Linger expired: drop whatever is still queued.
        self.has_linger_timer = false;
        self.pipe.?.terminate(false);
    }
};
