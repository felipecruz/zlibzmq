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
const Options = @import("../sock/options.zig").Options;

const message_pipe_granularity = 256;

/// One direction of a pipe pair.
pub const UPipe = union(enum) {
    normal: YPipe(Msg, message_pipe_granularity),
    conflate: YPipeConflate,

    fn create(allocator: std.mem.Allocator, conflate: bool) error{NoMem}!*UPipe {
        const p = allocator.create(UPipe) catch return error.NoMem;
        errdefer allocator.destroy(p);
        if (conflate) {
            p.* = .{ .conflate = undefined };
            p.conflate.init();
        } else {
            p.* = .{ .normal = undefined };
            try p.normal.init(allocator);
        }
        return p;
    }

    fn destroy(self: *UPipe, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .normal => |*p| p.deinit(),
            .conflate => |*p| p.deinit(),
        }
        allocator.destroy(self);
    }

    fn write(self: *UPipe, m: Msg, incomplete: bool) void {
        switch (self.*) {
            .normal => |*p| p.write(m, incomplete) catch @panic("out of memory"),
            .conflate => |*p| p.write(m, incomplete) catch unreachable,
        }
    }
    fn unwrite(self: *UPipe) ?Msg {
        return switch (self.*) {
            inline else => |*p| p.unwrite(),
        };
    }
    fn flush(self: *UPipe) bool {
        return switch (self.*) {
            inline else => |*p| p.flush(),
        };
    }
    fn checkRead(self: *UPipe) bool {
        return switch (self.*) {
            inline else => |*p| p.checkRead(),
        };
    }
    fn read(self: *UPipe) ?Msg {
        return switch (self.*) {
            inline else => |*p| p.read(),
        };
    }
    fn probe(self: *UPipe, func: *const fn (*const Msg) bool) bool {
        return switch (self.*) {
            inline else => |*p| p.probe(func),
        };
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
    sink: ?*SocketBase = null,
    state: State = .active,
    /// Drain pending inbound messages before acknowledging termination.
    delay: bool = true,
    /// Routing id assigned by a ROUTER socket (owned).
    routing_id: []u8 = &.{},
    conflate: bool,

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

    pub fn setEventSink(self: *Pipe, sink: *SocketBase) void {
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
        if (self.state == .active) self.object.sendPipeHwm(self.peer.?, inhwm, outhwm);
    }

    /// Starts termination. With `delay`, pending inbound messages may still
    /// be read before the pipe goes away.
    pub fn terminate(self: *Pipe, delay: bool) void {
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
        if (!self.out_active and self.state == .active) {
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
        self.allocator().free(self.routing_id);
        self.allocator().destroy(self);
    }
};

/// Sends `options.routing_id` as the first message on `pipe`.
pub fn sendRoutingId(pipe: *Pipe, options: *const Options) void {
    var id: Msg = undefined;
    id.initBuffer(options.routingId()) catch @panic("out of memory");
    id.setFlags(@import("../core/msg.zig").Flags.routing_id);
    const written = pipe.write(&id);
    std.debug.assert(written);
    pipe.flush();
}
