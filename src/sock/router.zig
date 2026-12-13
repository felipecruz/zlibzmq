// SPDX-License-Identifier: MPL-2.0
//! ZMQ_ROUTER: every peer has a routing id. Received messages are prefixed
//! with the sender's routing id; outgoing messages are routed by their
//! first frame.
//! Diagrams: src/sock/README.md.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const random = @import("../core/random.zig");
const Msg = @import("../core/msg.zig").Msg;
const Flags = @import("../core/msg.zig").Flags;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const FairQueue = @import("../pipe/lb_fq.zig").FairQueue;
const SocketBase = @import("socket_base.zig").SocketBase;
const Options = @import("options.zig").Options;

const OutPipe = struct { pipe: *Pipe, active: bool };

pub const Router = struct {
    fq: FairQueue = .{},
    /// Routing id -> outbound pipe. Keys are the pipes' own routing_id slices.
    out_pipes: std.StringHashMapUnmanaged(OutPipe) = .empty,
    /// Pipes whose peer hasn't sent its routing id yet.
    anonymous_pipes: std.ArrayList(*Pipe) = .empty,

    /// A message was prefetched by xhasIn (or split in xrecv): its routing
    /// id frame and first payload frame are delivered from here.
    prefetched: bool = false,
    routing_id_sent: bool = false,
    prefetched_id: Msg,
    prefetched_msg: Msg,
    current_in: ?*Pipe = null,
    /// Terminate current_in once the message being read is complete.
    terminate_current_in: bool = false,
    more_in: bool = false,

    current_out: ?*Pipe = null,
    more_out: bool = false,

    next_integral_routing_id: u32,
    connect_routing_id: std.ArrayList(u8) = .empty,
    mandatory: bool = false,
    raw_socket: bool = false,
    probe_router: bool = false,
    handover: bool = false,

    pub fn init() Router {
        return .{
            .prefetched_id = .empty(),
            .prefetched_msg = .empty(),
            .next_integral_routing_id = random.int(u32),
        };
    }

    pub fn initOptions(_: *Router, options: *Options) void {
        options.recv_routing_id = true;
        options.raw_socket = false;
        options.can_send_hello_msg = true;
        options.can_recv_disconnect_msg = true;
    }

    pub fn deinit(self: *Router, allocator: std.mem.Allocator) void {
        std.debug.assert(self.anonymous_pipes.items.len == 0);
        self.fq.deinit(allocator);
        self.out_pipes.deinit(allocator);
        self.anonymous_pipes.deinit(allocator);
        self.connect_routing_id.deinit(allocator);
        self.prefetched_id.close() catch {};
        self.prefetched_msg.close() catch {};
    }

    pub fn xsetsockopt(self: *Router, s: *SocketBase, option: c_int, optval: []const u8) err.Error!bool {
        if (option == c.ZMQ_ROUTER_NOTIFY) {
            if (optval.len != @sizeOf(c_int)) return error.Inval;
            const v = std.mem.bytesToValue(c_int, optval[0..@sizeOf(c_int)]);
            if (v < 0 or v > c.ZMQ_NOTIFY_CONNECT | c.ZMQ_NOTIFY_DISCONNECT) return error.Inval;
            s.own.options.router_notify = v;
            return true;
        }
        if (option == c.ZMQ_CONNECT_ROUTING_ID) {
            if (optval.len == 0) return error.Inval;
            self.connect_routing_id.clearRetainingCapacity();
            self.connect_routing_id.appendSlice(s.own.object.ctx.allocator, optval) catch return error.NoMem;
            return true;
        }
        const flag = switch (option) {
            c.ZMQ_ROUTER_RAW => &self.raw_socket,
            c.ZMQ_ROUTER_MANDATORY => &self.mandatory,
            c.ZMQ_PROBE_ROUTER => &self.probe_router,
            c.ZMQ_ROUTER_HANDOVER => &self.handover,
            else => return false,
        };
        if (optval.len != @sizeOf(c_int)) return error.Inval;
        const v = std.mem.bytesToValue(c_int, optval[0..@sizeOf(c_int)]);
        if (v < 0) return error.Inval;
        flag.* = v != 0;
        if (option == c.ZMQ_ROUTER_RAW and self.raw_socket) {
            s.own.options.recv_routing_id = false;
            s.own.options.raw_socket = true;
        }
        return true;
    }

    fn allocatorOf(s: *SocketBase) std.mem.Allocator {
        return s.own.object.ctx.allocator;
    }

    pub fn xattachPipe(self: *Router, s: *SocketBase, pipe: *Pipe, _: bool, locally_initiated: bool) error{NoMem}!void {
        if (self.probe_router) {
            var probe: Msg = .empty();
            _ = pipe.write(&probe);
            pipe.flush();
        }
        if (try self.identifyPeer(s, pipe, locally_initiated)) {
            try self.fq.attach(allocatorOf(s), pipe);
        } else {
            self.anonymous_pipes.append(allocatorOf(s), pipe) catch return error.NoMem;
        }
    }

    pub fn xpipeTerminated(self: *Router, _: *SocketBase, pipe: *Pipe) void {
        if (std.mem.indexOfScalar(*Pipe, self.anonymous_pipes.items, pipe)) |i| {
            _ = self.anonymous_pipes.swapRemove(i);
            return;
        }
        const removed = self.out_pipes.remove(pipe.routing_id);
        std.debug.assert(removed);
        self.fq.pipeTerminated(pipe);
        pipe.rollback();
        if (self.current_out == pipe) self.current_out = null;
    }

    pub fn xreadActivated(self: *Router, s: *SocketBase, pipe: *Pipe) void {
        const i = std.mem.indexOfScalar(*Pipe, self.anonymous_pipes.items, pipe) orelse {
            self.fq.activated(pipe);
            return;
        };
        // The routing id may have arrived now.
        if (self.identifyPeer(s, pipe, false) catch @panic("out of memory")) {
            _ = self.anonymous_pipes.swapRemove(i);
            self.fq.attach(allocatorOf(s), pipe) catch @panic("out of memory");
        }
    }

    pub fn xwriteActivated(self: *Router, _: *SocketBase, pipe: *Pipe) void {
        var it = self.out_pipes.valueIterator();
        while (it.next()) |op| {
            if (op.pipe == pipe) {
                std.debug.assert(!op.active);
                op.active = true;
                return;
            }
        }
        unreachable;
    }

    pub fn xsend(self: *Router, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        // The first frame is the routing id of the destination peer.
        if (!self.more_out) {
            std.debug.assert(self.current_out == null);
            if (msg.hasMore()) {
                self.more_out = true;
                if (self.out_pipes.getPtr(msg.slice())) |op| {
                    self.current_out = op.pipe;
                    if (!op.pipe.checkWrite()) {
                        const pipe_full = !op.pipe.checkHwm();
                        op.active = false;
                        self.current_out = null;
                        if (self.mandatory) {
                            self.more_out = false;
                            return if (pipe_full) error.Again else error.HostUnreach;
                        }
                    }
                } else if (self.mandatory) {
                    self.more_out = false;
                    return error.HostUnreach;
                }
            }
            msg.close() catch unreachable;
            msg.init();
            return;
        }

        if (s.own.options.raw_socket) msg.resetFlags(Flags.more);
        self.more_out = msg.hasMore();

        if (self.current_out) |out| {
            // Raw sockets close the connection on an empty message.
            if (self.raw_socket and msg.size() == 0) {
                out.terminate(false);
                msg.close() catch unreachable;
                msg.init();
                self.current_out = null;
                return;
            }
            if (out.write(msg)) {
                if (!self.more_out) {
                    out.flush();
                    self.current_out = null;
                }
            } else {
                // Peer went away or HWM reached: drop the message.
                msg.close() catch unreachable;
                out.rollback();
                self.current_out = null;
            }
        } else {
            // No destination: silently drop.
            msg.close() catch unreachable;
        }
        msg.init();
    }

    pub fn xrecv(self: *Router, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        if (self.prefetched) {
            if (!self.routing_id_sent) {
                msg.move(&self.prefetched_id) catch unreachable;
                self.routing_id_sent = true;
            } else {
                msg.move(&self.prefetched_msg) catch unreachable;
                self.prefetched = false;
            }
            self.more_in = msg.hasMore();
            if (!self.more_in) self.finishCurrentIn();
            return;
        }

        var pipe = try self.fq.recvPipe(msg);
        // Routing id updates from peers are not delivered to the user.
        while (msg.isRoutingId()) pipe = try self.fq.recvPipe(msg);

        if (self.more_in) {
            self.more_in = msg.hasMore();
            if (!self.more_in) self.finishCurrentIn();
        } else {
            // First frame of a message: deliver the routing id first and
            // keep the payload frame for the next call.
            self.prefetched_msg.move(msg) catch unreachable;
            self.prefetched = true;
            self.current_in = pipe;
            try fillRoutingIdFrame(msg, pipe, &self.prefetched_msg);
            self.routing_id_sent = true;
        }
    }

    fn finishCurrentIn(self: *Router) void {
        if (self.terminate_current_in) {
            self.current_in.?.terminate(true);
            self.terminate_current_in = false;
        }
        self.current_in = null;
    }

    fn fillRoutingIdFrame(frame: *Msg, pipe: *Pipe, payload: *Msg) error{NoMem}!void {
        try frame.initBuffer(pipe.routing_id);
        frame.setFlags(Flags.more);
        if (payload.metadata) |md| frame.setMetadata(md);
    }

    /// Abandons a partially sent message.
    pub fn rollback(self: *Router) void {
        if (self.current_out) |out| {
            out.rollback();
            self.current_out = null;
            self.more_out = false;
        }
    }

    pub fn xhasIn(self: *Router, _: *SocketBase) bool {
        if (self.more_in or self.prefetched) return true;

        // Prefetch a message so that xrecv can't fail afterwards.
        var pipe = self.fq.recvPipe(&self.prefetched_msg) catch return false;
        while (self.prefetched_msg.isRoutingId()) pipe = self.fq.recvPipe(&self.prefetched_msg) catch return false;

        self.prefetched_id.close() catch {};
        fillRoutingIdFrame(&self.prefetched_id, pipe, &self.prefetched_msg) catch @panic("out of memory");
        self.prefetched = true;
        self.routing_id_sent = false;
        self.current_in = pipe;
        return true;
    }

    pub fn xhasOut(self: *Router, _: *SocketBase) bool {
        if (!self.mandatory) return true;
        var it = self.out_pipes.valueIterator();
        while (it.next()) |op| if (op.pipe.checkHwm()) return true;
        return false;
    }

    fn generateRoutingId(self: *Router, buf: *[5]u8) []const u8 {
        buf[0] = 0;
        std.mem.writeInt(u32, buf[1..5], self.next_integral_routing_id, .big);
        self.next_integral_routing_id +%= 1;
        return buf;
    }

    /// Determines the peer's routing id. Returns false if it hasn't arrived
    /// yet or is a duplicate that can't be taken over.
    fn identifyPeer(self: *Router, s: *SocketBase, pipe: *Pipe, locally_initiated: bool) error{NoMem}!bool {
        const a = allocatorOf(s);
        var buf: [5]u8 = undefined;
        var id_msg: Msg = .empty();
        defer id_msg.close() catch {};

        const routing_id: []const u8 = blk: {
            if (locally_initiated and self.connect_routing_id.items.len > 0) {
                std.debug.assert(!self.out_pipes.contains(self.connect_routing_id.items));
                break :blk self.connect_routing_id.items;
            }
            if (s.own.options.raw_socket) break :blk self.generateRoutingId(&buf);

            if (!pipe.read(&id_msg)) return false;
            if (id_msg.size() == 0) break :blk self.generateRoutingId(&buf);

            const id = id_msg.slice();
            if (self.out_pipes.getPtr(id)) |existing| {
                if (!self.handover) return false;
                // Give the old pipe a fresh id and disconnect it.
                const old_pipe = existing.pipe;
                const removed = self.out_pipes.remove(old_pipe.routing_id);
                std.debug.assert(removed);
                try old_pipe.setRoutingId(self.generateRoutingId(&buf));
                self.out_pipes.put(a, old_pipe.routing_id, .{ .pipe = old_pipe, .active = true }) catch return error.NoMem;
                if (old_pipe == self.current_in) self.terminate_current_in = true else old_pipe.terminate(true);
            }
            break :blk id;
        };

        try pipe.setRoutingId(routing_id);
        if (locally_initiated and self.connect_routing_id.items.len > 0) self.connect_routing_id.clearRetainingCapacity();
        self.out_pipes.put(a, pipe.routing_id, .{ .pipe = pipe, .active = true }) catch return error.NoMem;
        return true;
    }
};
