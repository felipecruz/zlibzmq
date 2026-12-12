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
    engine: ?*StreamEngine = null,
    has_linger_timer: bool = false,
    /// REQ sessions check that replies have the request envelope shape.
    req_state: ReqState = .bottom,

    const ReqState = enum { bottom, request_id, body };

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
        const p = self.pipe orelse return error.Again;
        if (!p.read(msg)) return error.Again;
        self.incomplete_in = msg.hasMore();
    }

    /// Hands a received message to the socket. On success `msg` is reset.
    pub fn pushMsg(self: *Session, msg: *Msg) err.Error!void {
        if (self.options().type == c.ZMQ_REQ) return self.reqPushMsg(msg);
        return self.basePushMsg(msg);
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
    fn reset(self: *Session) void {
        self.req_state = .bottom;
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

    fn processAttach(self: *Session, engine: *StreamEngine) void {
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
        self.pipe = pipes[0];
        self.own.object.sendBind(&self.socket.own, pipes[1], true);
    }

    pub const ErrorReason = enum { connection, timeout, protocol };

    /// The engine died (and freed itself).
    pub fn engineError(self: *Session, handshaked: bool, reason: ErrorReason) void {
        _ = handshaked; // used by hello/disconnect/hiccup messages (draft)
        self.engine = null;
        if (self.pipe != null) self.cleanPipes();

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
        if (self.pipe != null and self.options().immediate == 1) {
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
        if (self.pipe != null and (t == c.ZMQ_SUB or t == c.ZMQ_XSUB)) self.pipe.?.hiccup();
    }

    fn sendTermEndpoint(self: *Session) void {
        const ep = self.addr.?.toString(self.allocator()) catch @panic("out of memory");
        self.own.object.sendTermEndpoint(&self.socket.own, ep);
    }

    fn startConnecting(self: *Session, wait: bool) void {
        std.debug.assert(self.active);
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
                self.processAttach(engine);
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
