// SPDX-License-Identifier: MPL-2.0
//! Bidirectional message pipe between two objects (socket <-> socket for
//! inproc, socket <-> session otherwise). A pipe pair shares two
//! unidirectional ypipes: one side's outbound ypipe is the other's inbound.
//!
//! Flow control: the writer counts messages written, the reader reports
//! messages read (`activate_write`) every `lwm` messages; the writer blocks
//! once `hwm` messages are in flight.
//!
//! Termination is a handshake (pipe_term / pipe_term_ack) that also drains
//! the pipe: a delimiter message is written so the reader can consume all
//! pending messages first (unless `delay` is false).
//! Diagrams: src/pipe/README.md.

const std = @import("std");
const Msg = @import("../core/msg.zig").Msg;
const YPipe = @import("../core/ypipe.zig").YPipe;
const YPipeConflate = @import("../core/ypipe_conflate.zig");
const Object = @import("../actor/object.zig").Object;
const Command = @import("../actor/command.zig").Command;
const SocketBase = @import("../sock/socket_base.zig").SocketBase;
const Session = @import("../io/session.zig").Session;
const Options = @import("../sock/options.zig").Options;
const EndpointPair = @import("../io/endpoint.zig").EndpointPair;

const message_pipe_granularity = 256;

/// One direction of a pipe pair: a normal or a conflating queue, whose writer
/// and reader run on different threads.
///
/// Deliberately not a union. Dispatching on a tagged union (`switch
/// (self.*)`) loads the whole value, and in safe builds so does checking an
/// untagged union's active field. Either way one thread copies the other
/// thread's half of the lock-free queue: a data race (TSan, Linux). The kind
/// is an immutable flag and the queue is used in place through a pointer.
pub const UPipe = struct {
    is_conflate: bool,
    storage: [storage_size]u8 align(storage_align),

    const Normal = YPipe(Msg, message_pipe_granularity);
    const storage_size = @max(@sizeOf(Normal), @sizeOf(YPipeConflate));
    const storage_align = @max(@alignOf(Normal), @alignOf(YPipeConflate));

    fn normal(self: *UPipe) *Normal {
        std.debug.assert(!self.is_conflate);
        return @ptrCast(&self.storage);
    }

    fn conflated(self: *UPipe) *YPipeConflate {
        std.debug.assert(self.is_conflate);
        return @ptrCast(&self.storage);
    }

    fn create(allocator: std.mem.Allocator, conflate: bool) error{NoMem}!*UPipe {
        const p = allocator.create(UPipe) catch return error.NoMem;
        errdefer allocator.destroy(p);
        p.is_conflate = conflate;
        if (conflate) p.conflated().init() else try p.normal().init(allocator);
        return p;
    }

    fn destroy(self: *UPipe, allocator: std.mem.Allocator) void {
        if (self.is_conflate) self.conflated().deinit() else self.normal().deinit();
        allocator.destroy(self);
    }

    fn write(self: *UPipe, m: Msg, incomplete: bool) void {
        if (self.is_conflate) {
            self.conflated().write(m, incomplete) catch unreachable;
        } else {
            self.normal().write(m, incomplete) catch @panic("out of memory");
        }
    }
    fn unwrite(self: *UPipe) ?Msg {
        return if (self.is_conflate) self.conflated().unwrite() else self.normal().unwrite();
    }
    fn flush(self: *UPipe) bool {
        return if (self.is_conflate) self.conflated().flush() else self.normal().flush();
    }
    fn checkRead(self: *UPipe) bool {
        return if (self.is_conflate) self.conflated().checkRead() else self.normal().checkRead();
    }
    fn read(self: *UPipe) ?Msg {
        return if (self.is_conflate) self.conflated().read() else self.normal().read();
    }
    fn probe(self: *UPipe, func: *const fn (*const Msg) bool) bool {
        return if (self.is_conflate) self.conflated().probe(func) else self.normal().probe(func);
    }
};

/// Receiver of a pipe's events: the socket, or for network connections
/// the session on the io-thread end (libzmq's i_pipe_events).
pub const Sink = union(enum) {
    socket: *SocketBase,
    session: *Session,

    fn readActivated(self: Sink, pipe: *Pipe) void {
        switch (self) {
            inline else => |s| s.readActivated(pipe),
        }
    }
    fn writeActivated(self: Sink, pipe: *Pipe) void {
        switch (self) {
            inline else => |s| s.writeActivated(pipe),
        }
    }
    fn hiccuped(self: Sink, pipe: *Pipe) void {
        switch (self) {
            inline else => |s| s.hiccuped(pipe),
        }
    }
    fn pipeTerminated(self: Sink, pipe: *Pipe) void {
        switch (self) {
            inline else => |s| s.pipeTerminated(pipe),
        }
    }
};

pub const Pipe = struct {
    object: Object,
    in_pipe: ?*UPipe,
    out_pipe: ?*UPipe,
    in_active: bool = true,
    out_active: bool = true,
    /// Max messages in flight towards the peer (0 = unlimited).
    hwm: i32,
    /// Report reads to the peer every `lwm` messages.
    lwm: i32,
    in_hwm_boost: i32 = -1,
    out_hwm_boost: i32 = -1,
    msgs_read: u64 = 0,
    msgs_written: u64 = 0,
    /// Last read count reported by the peer.
    peers_msgs_read: u64 = 0,
    peer: ?*Pipe = null,
    sink: ?Sink = null,
    state: State = .active,
    /// Drain pending inbound messages before acknowledging termination.
    delay: bool = true,
    /// Routing id assigned by a ROUTER socket (owned).
    routing_id: []u8 = &.{},
    /// Routing id assigned by a SERVER socket.
    server_routing_id: u32 = 0,
    conflate: bool,
    /// Inproc connect before bind: the peer end isn't attached to a socket
    /// yet and still carries our thread id, so no command may be sent to it.
    peer_pending: bool = false,
    /// terminate(delay) requested while `peer_pending`; runs on `peerConnected`.
    deferred_term: ?bool = null,
    /// ZMQ_DISCONNECT_MSG of the peer socket, written to it when this end
    /// goes away (inproc).
    disconnect_msg: Msg = .empty(),
    /// The connection's endpoints (owned), for ZMQ_EVENT_PIPES_STATS.
    endpoint_pair: ?*EndpointPair = null,

    /// HWM settings for one pipe end (see `applyHwms`).
    pub const Hwms = struct { in_boost: i32, out_boost: i32, inhwm: i32, outhwm: i32 };

    const State = enum {
        active,
        /// Delimiter read from the inbound pipe.
        delimiter_received,
        /// Peer asked to terminate; waiting for the delimiter.
        waiting_for_delimiter,
        /// term_ack sent; waiting for the peer's term_ack.
        term_ack_sent,
        /// term sent; waiting for the peer's term or term_ack.
        term_req_sent1,
        /// Both sides asked to terminate; waiting for term_ack.
        term_req_sent2,
    };

    pub fn fromObject(o: *Object) *Pipe {
        return @fieldParentPtr("object", o);
    }

    fn allocator(self: *const Pipe) std.mem.Allocator {
        return self.object.ctx.allocator;
    }

    /// Creates a connected pair. `parents[i]` determines the thread of
    /// `pipes[i]`; `hwms[i]` limits messages written by `pipes[i]`.
    pub fn createPair(parents: [2]*Object, hwms: [2]i32, conflates: [2]bool) error{NoMem}![2]*Pipe {
        const a = parents[0].ctx.allocator;
        const upipe1 = try UPipe.create(a, conflates[0]);
        errdefer upipe1.destroy(a);
        const upipe2 = try UPipe.create(a, conflates[1]);
        errdefer upipe2.destroy(a);

        const p0 = a.create(Pipe) catch return error.NoMem;
        errdefer a.destroy(p0);
        const p1 = a.create(Pipe) catch return error.NoMem;

        p0.* = .{
            .object = .{ .ctx = parents[0].ctx, .tid = parents[0].tid, .kind = .pipe },
            .in_pipe = upipe1,
            .out_pipe = upipe2,
            .hwm = hwms[0],
            .lwm = computeLwm(hwms[1]),
            .conflate = conflates[0],
        };
        p1.* = .{
            .object = .{ .ctx = parents[1].ctx, .tid = parents[1].tid, .kind = .pipe },
            .in_pipe = upipe2,
            .out_pipe = upipe1,
            .hwm = hwms[1],
            .lwm = computeLwm(hwms[0]),
            .conflate = conflates[1],
        };
        p0.peer = p1;
        p1.peer = p0;
        return .{ p0, p1 };
    }

    fn computeLwm(hwm: i32) i32 {
        return @divTrunc(hwm + 1, 2);
    }

    pub fn setEventSink(self: *Pipe, sink: Sink) void {
        std.debug.assert(self.sink == null);
        self.sink = sink;
    }

    pub fn setTid(self: *Pipe, tid: u32) void {
        self.object.tid = tid;
    }

    pub fn setNoDelay(self: *Pipe) void {
        self.delay = false;
    }

    pub fn setRoutingId(self: *Pipe, id: []const u8) error{NoMem}!void {
        const copy = self.allocator().dupe(u8, id) catch return error.NoMem;
        self.allocator().free(self.routing_id);
        self.routing_id = copy;
    }

    fn isDelimiter(m: *const Msg) bool {
        return m.isDelimiter();
    }

    /// True if a message can be read.
    pub fn checkRead(self: *Pipe) bool {
        if (!self.in_active) return false;
        if (self.state != .active and self.state != .waiting_for_delimiter) return false;

        const in = self.in_pipe.?;
        if (!in.checkRead()) {
            self.in_active = false;
            return false;
        }
        // A delimiter is never handed to the caller.
        if (in.probe(isDelimiter)) {
            var m = in.read().?;
            m.close() catch unreachable;
            self.processDelimiter();
            return false;
        }
        return true;
    }

    /// Reads a message into `msg` (which must be closed or empty).
    pub fn read(self: *Pipe, msg: *Msg) bool {
        if (!self.in_active) return false;
        if (self.state != .active and self.state != .waiting_for_delimiter) return false;

        while (true) {
            msg.* = self.in_pipe.?.read() orelse {
                self.in_active = false;
                return false;
            };
            // Credentials are only used by sessions.
            if (!msg.isCredential()) break;
            msg.close() catch unreachable;
        }

        if (msg.isDelimiter()) {
            msg.close() catch unreachable;
            msg.init();
            self.processDelimiter();
            return false;
        }

        if (!msg.hasMore() and !msg.isRoutingId()) self.msgs_read += 1;
        if (self.lwm > 0 and self.msgs_read % @as(u64, @intCast(self.lwm)) == 0)
            self.object.sendActivateWrite(self.peer.?, self.msgs_read);
        return true;
    }

    /// True if a message can be written without exceeding the HWM.
    pub fn checkWrite(self: *Pipe) bool {
        if (!self.out_active or self.state != .active) return false;
        if (!self.checkHwm()) {
            self.out_active = false;
            return false;
        }
        return true;
    }

    /// Writes `msg`, taking ownership of its content on success.
    pub fn write(self: *Pipe, msg: *const Msg) bool {
        if (!self.checkWrite()) return false;
        const more = msg.hasMore();
        self.out_pipe.?.write(msg.*, more);
        if (!more and !msg.isRoutingId()) self.msgs_written += 1;
        return true;
    }

    /// Removes unfinished parts of the outbound message.
    pub fn rollback(self: *Pipe) void {
        const out = self.out_pipe orelse return;
        while (out.unwrite()) |m| {
            var msg = m;
            std.debug.assert(msg.hasMore());
            msg.close() catch unreachable;
        }
    }

    /// Makes written messages visible to the reader, waking it if needed.
    pub fn flush(self: *Pipe) void {
        // The peer may already be gone.
        if (self.state == .term_ack_sent) return;
        if (self.out_pipe) |out| {
            if (!out.flush()) self.object.sendActivateRead(self.peer.?);
        }
    }

    pub fn checkHwm(self: *const Pipe) bool {
        const full = self.hwm > 0 and self.msgs_written - self.peers_msgs_read >= @as(u64, @intCast(self.hwm));
        return !full;
    }

    pub fn setHwms(self: *Pipe, inhwm: i32, outhwm: i32) void {
        var in = inhwm + @max(self.in_hwm_boost, 0);
        var out = outhwm + @max(self.out_hwm_boost, 0);
        // A zero (unlimited) value on either side means unlimited.
        if (inhwm <= 0 or self.in_hwm_boost == 0) in = 0;
        if (outhwm <= 0 or self.out_hwm_boost == 0) out = 0;
        self.lwm = computeLwm(in);
        self.hwm = out;
    }

    pub fn setHwmsBoost(self: *Pipe, inhwm_boost: i32, outhwm_boost: i32) void {
        self.in_hwm_boost = inhwm_boost;
        self.out_hwm_boost = outhwm_boost;
    }

    pub fn sendHwmsToPeer(self: *Pipe, inhwm: i32, outhwm: i32) void {
        // A pending peer gets its HWMs when the bind side attaches it.
        if (self.state == .active and !self.peer_pending) self.object.sendPipeHwm(self.peer.?, inhwm, outhwm);
    }

    pub fn applyHwms(self: *Pipe, h: Hwms) void {
        self.setHwmsBoost(h.in_boost, h.out_boost);
        self.setHwms(h.inhwm, h.outhwm);
    }

    /// The bind side attached our peer (inproc connect before bind).
    pub fn peerConnected(self: *Pipe, hwms: Hwms) void {
        std.debug.assert(self.peer_pending);
        self.applyHwms(hwms);
        self.peer_pending = false;
        if (self.deferred_term) |delay| {
            self.deferred_term = null;
            self.terminate(delay);
        }
    }

    /// The session lost its connection: give the peer a fresh queue for
    /// our inbound direction, dropping messages not yet sent on the wire.
    /// The old queue is freed by the peer, which owns its write end.
    pub fn hiccup(self: *Pipe) void {
        if (self.state != .active) return;
        const in = UPipe.create(self.allocator(), self.conflate) catch @panic("out of memory");
        self.in_pipe = in;
        self.in_active = true;
        self.object.sendHiccup(self.peer.?, in);
    }

    fn processHiccup(self: *Pipe, new_out: *UPipe) void {
        // The read end of the old queue moved to this thread with the
        // command: drain and free it.
        const out = self.out_pipe.?;
        _ = out.flush();
        while (out.read()) |m| {
            var msg = m;
            if (!msg.hasMore()) self.msgs_written -%= 1;
            msg.close() catch unreachable;
        }
        out.destroy(self.allocator());

        self.out_pipe = new_out;
        self.out_active = true;
        if (self.state == .active) self.sink.?.hiccuped(self);
    }

    /// Starts termination. With `delay`, pending inbound messages may still
    /// be read before the pipe goes away.
    pub fn terminate(self: *Pipe, delay: bool) void {
        if (self.peer_pending) {
            // Stop writing now; the handshake starts once the peer is attached.
            self.out_active = false;
            self.deferred_term = delay;
            return;
        }
        self.delay = delay;

        switch (self.state) {
            // Termination already in progress.
            .term_req_sent1, .term_req_sent2, .term_ack_sent => return,
            .active => {
                self.object.sendPipeTerm(self.peer.?);
                self.state = .term_req_sent1;
            },
            .waiting_for_delimiter => if (!self.delay) {
                // Drop pending messages and ack right away.
                self.rollback();
                self.out_pipe = null;
                self.object.sendPipeTermAck(self.peer.?);
                self.state = .term_ack_sent;
            },
            .delimiter_received => {
                self.object.sendPipeTerm(self.peer.?);
                self.state = .term_req_sent1;
            },
        }

        // Stop outbound traffic and tell the peer no more messages follow.
        self.out_active = false;
        if (self.out_pipe) |out| {
            self.rollback();
            var delimiter: Msg = undefined;
            delimiter.initDelimiter();
            out.write(delimiter, false);
            self.flush();
        }
    }

    fn processDelimiter(self: *Pipe) void {
        std.debug.assert(self.state == .active or self.state == .waiting_for_delimiter);
        if (self.state == .active) {
            self.state = .delimiter_received;
        } else {
            self.rollback();
            self.out_pipe = null;
            self.object.sendPipeTermAck(self.peer.?);
            self.state = .term_ack_sent;
        }
    }

    pub fn processCommand(self: *Pipe, cmd: Command) void {
        switch (cmd.args) {
            .activate_read => self.processActivateRead(),
            .activate_write => |msgs_read| self.processActivateWrite(msgs_read),
            .pipe_term => self.processPipeTerm(),
            .pipe_term_ack => self.processPipeTermAck(),
            .pipe_hwm => |h| self.setHwms(h.inhwm, h.outhwm),
            .hiccup => |p| self.processHiccup(p),
            .pipe_peer_stats => |s| self.object.sendPipeStatsPublish(s.socket, s.queue_count, self.msgs_written - self.peers_msgs_read, s.endpoint),
            else => unreachable,
        }
    }

    fn processActivateRead(self: *Pipe) void {
        if (!self.in_active and (self.state == .active or self.state == .waiting_for_delimiter)) {
            self.in_active = true;
            self.sink.?.readActivated(self);
        }
    }

    fn processActivateWrite(self: *Pipe, msgs_read: u64) void {
        self.peers_msgs_read = msgs_read;
        if (!self.out_active and self.state == .active and self.deferred_term == null) {
            self.out_active = true;
            self.sink.?.writeActivated(self);
        }
    }

    fn processPipeTerm(self: *Pipe) void {
        switch (self.state) {
            .active => if (self.delay) {
                // Let the reader drain messages up to the delimiter.
                self.state = .waiting_for_delimiter;
            } else {
                self.state = .term_ack_sent;
                self.out_pipe = null;
                self.object.sendPipeTermAck(self.peer.?);
            },
            .delimiter_received => {
                self.state = .term_ack_sent;
                self.out_pipe = null;
                self.object.sendPipeTermAck(self.peer.?);
            },
            .term_req_sent1 => {
                // Both sides started termination at the same time.
                self.state = .term_req_sent2;
                self.out_pipe = null;
                self.object.sendPipeTermAck(self.peer.?);
            },
            else => unreachable,
        }
    }

    fn processPipeTermAck(self: *Pipe) void {
        self.sink.?.pipeTerminated(self);

        if (self.state == .term_req_sent1) {
            self.out_pipe = null;
            self.object.sendPipeTermAck(self.peer.?);
        } else {
            std.debug.assert(self.state == .term_ack_sent or self.state == .term_req_sent2);
        }

        // The peer will not touch our inbound ypipe any more: drain and free it.
        // (Conflate pipes close their message in deinit.)
        if (self.in_pipe) |in| {
            if (!self.conflate) {
                while (in.read()) |m| {
                    var msg = m;
                    msg.close() catch unreachable;
                }
            }
            in.destroy(self.allocator());
            self.in_pipe = null;
        }
        self.disconnect_msg.close() catch unreachable;
        if (self.endpoint_pair) |ep| ep.destroy(self.allocator());
        self.allocator().free(self.routing_id);
        self.allocator().destroy(self);
    }

    pub fn setEndpointPair(self: *Pipe, pair: EndpointPair) void {
        const copy = pair.dupe(self.allocator()) catch @panic("out of memory");
        if (self.endpoint_pair) |ep| ep.destroy(self.allocator());
        self.endpoint_pair = copy;
    }

    /// Asks the peer end for its queue size; the answer goes to `socket` as
    /// a ZMQ_EVENT_PIPES_STATS event.
    pub fn sendStatsToPeer(self: *Pipe, socket: *SocketBase) void {
        if (self.state != .active) return;
        const pair = if (self.endpoint_pair) |ep| ep.* else EndpointPair{};
        const copy = pair.dupe(self.allocator()) catch @panic("out of memory");
        self.object.sendPipePeerStats(self.peer.?, self.msgs_written - self.peers_msgs_read, socket, copy);
    }

    pub fn setDisconnectMsg(self: *Pipe, bytes: []const u8) void {
        self.disconnect_msg.close() catch unreachable;
        self.disconnect_msg.initBuffer(bytes) catch @panic("out of memory");
    }

    /// Writes the disconnect message, if any, in place of a half-written
    /// message, regardless of the HWM.
    pub fn sendDisconnectMsg(self: *Pipe) void {
        const out = self.out_pipe orelse return;
        if (self.disconnect_msg.size() == 0) return;
        self.rollback();
        out.write(self.disconnect_msg, false);
        self.flush();
        self.disconnect_msg.init();
    }

    /// Writes ZMQ_HICCUP_MSG to the socket after a reconnect, regardless of
    /// the HWM.
    pub fn sendHiccupMsg(self: *Pipe, bytes: []const u8) void {
        const out = self.out_pipe orelse return;
        if (bytes.len == 0) return;
        var msg: Msg = .empty();
        msg.initBuffer(bytes) catch @panic("out of memory");
        out.write(msg, false);
        self.flush();
    }
};

/// Sends ZMQ_HELLO_MSG as the first message on `pipe`.
pub fn sendHelloMsg(pipe: *Pipe, options: *const Options) void {
    var hello: Msg = .empty();
    hello.initBuffer(options.helloMsg()) catch @panic("out of memory");
    const written = pipe.write(&hello);
    std.debug.assert(written);
    pipe.flush();
}

/// Sends `options.routing_id` as the first message on `pipe`.
pub fn sendRoutingId(pipe: *Pipe, options: *const Options) void {
    var id: Msg = undefined;
    id.initBuffer(options.routingId()) catch @panic("out of memory");
    id.setFlags(@import("../core/msg.zig").Flags.routing_id);
    const written = pipe.write(&id);
    std.debug.assert(written);
    pipe.flush();
}
