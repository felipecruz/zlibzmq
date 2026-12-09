// SPDX-License-Identifier: MPL-2.0
//! ZMQ_STREAM: raw TCP. Every connection is identified by a routing id;
//! received data arrives as [routing id, bytes], and sending [routing id,
//! bytes] writes the bytes to that connection (an empty body closes it).
//! With ZMQ_STREAM_NOTIFY (default on), an empty message announces each
//! connect and disconnect. Port of libzmq's stream.cpp.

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

pub const Stream = struct {
    fq: FairQueue = .{},
    /// Routing id -> pipe. Keys are the pipes' own routing_id slices.
    out_pipes: std.StringHashMapUnmanaged(OutPipe) = .empty,
    /// A message was prefetched by xhasIn: its routing id frame and its
    /// body are delivered from here.
    prefetched: bool = false,
    routing_id_sent: bool = false,
    prefetched_routing_id: Msg,
    prefetched_msg: Msg,
    current_out: ?*Pipe = null,
    more_out: bool = false,
    next_integral_routing_id: u32,
    connect_routing_id: std.ArrayList(u8) = .empty,

    pub fn init() Stream {
        return .{
            .prefetched_routing_id = .empty(),
            .prefetched_msg = .empty(),
            .next_integral_routing_id = random.int(u32),
        };
    }

    pub fn initOptions(_: *Stream, options: *Options) void {
        options.raw_socket = true;
    }

    pub fn deinit(self: *Stream, allocator: std.mem.Allocator) void {
        self.fq.deinit(allocator);
        self.out_pipes.deinit(allocator);
        self.connect_routing_id.deinit(allocator);
        self.prefetched_routing_id.close() catch {};
        self.prefetched_msg.close() catch {};
    }

    pub fn xsetsockopt(self: *Stream, s: *SocketBase, option: c_int, optval: []const u8) err.Error!bool {
        switch (option) {
            c.ZMQ_CONNECT_ROUTING_ID => {
                if (optval.len == 0) return error.Inval;
                self.connect_routing_id.clearRetainingCapacity();
                self.connect_routing_id.appendSlice(s.own.object.ctx.allocator, optval) catch return error.NoMem;
                return true;
            },
            c.ZMQ_STREAM_NOTIFY => {
                if (optval.len != @sizeOf(c_int)) return error.Inval;
                const v = std.mem.bytesToValue(c_int, optval[0..@sizeOf(c_int)]);
                if (v != 0 and v != 1) return error.Inval;
                s.own.options.raw_notify = v != 0;
                return true;
            },
            else => return false,
        }
    }

    pub fn xattachPipe(self: *Stream, s: *SocketBase, pipe: *Pipe, _: bool, locally_initiated: bool) error{NoMem}!void {
        try self.identifyPeer(s, pipe, locally_initiated);
        try self.fq.attach(s.own.object.ctx.allocator, pipe);
    }

    pub fn xpipeTerminated(self: *Stream, _: *SocketBase, pipe: *Pipe) void {
        _ = self.out_pipes.remove(pipe.routing_id);
        self.fq.pipeTerminated(pipe);
        if (self.current_out == pipe) self.current_out = null;
    }

    pub fn xreadActivated(self: *Stream, _: *SocketBase, pipe: *Pipe) void {
        self.fq.activated(pipe);
    }

    pub fn xwriteActivated(self: *Stream, _: *SocketBase, pipe: *Pipe) void {
        var it = self.out_pipes.valueIterator();
        while (it.next()) |op| {
            if (op.pipe == pipe) {
                op.active = true;
                return;
            }
        }
    }

    pub fn xsend(self: *Stream, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        // First frame: the routing id of the connection to write to.
        if (!self.more_out) {
            std.debug.assert(self.current_out == null);
            if (msg.hasMore()) {
                const op = self.out_pipes.getPtr(msg.slice()) orelse return error.HostUnreach;
                self.current_out = op.pipe;
                if (!op.pipe.checkWrite()) {
                    op.active = false;
                    self.current_out = null;
                    return error.Again;
                }
            }
            self.more_out = true;
            msg.close() catch unreachable;
            msg.init();
            return;
        }

        // Second frame: the bytes. Frames beyond it are not supported.
        msg.resetFlags(Flags.more);
        self.more_out = false;
        if (self.current_out) |out| {
            self.current_out = null;
            // An empty body closes the connection.
            if (msg.size() == 0) {
                out.terminate(false);
                msg.close() catch unreachable;
                msg.init();
                return;
            }
            if (out.write(msg)) {
                out.flush();
            } else {
                msg.close() catch unreachable;
            }
        } else {
            msg.close() catch unreachable;
        }
        msg.init();
    }

    pub fn xhasOut(_: *Stream, _: *SocketBase) bool {
        return true;
    }

    pub fn xrecv(self: *Stream, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        if (self.prefetched) {
            if (!self.routing_id_sent) {
                msg.move(&self.prefetched_routing_id) catch unreachable;
                self.routing_id_sent = true;
            } else {
                msg.move(&self.prefetched_msg) catch unreachable;
                self.prefetched = false;
            }
            return;
        }

        const pipe = self.fq.recvPipe(&self.prefetched_msg) catch return error.Again;
        std.debug.assert(!self.prefetched_msg.hasMore());

        // Deliver the routing id now and the data next time.
        msg.close() catch unreachable;
        try msg.initBuffer(pipe.routing_id);
        if (self.prefetched_msg.metadata) |md| msg.setMetadata(md);
        msg.setFlags(Flags.more);
        self.prefetched = true;
        self.routing_id_sent = true;
    }

    pub fn xhasIn(self: *Stream, _: *SocketBase) bool {
        if (self.prefetched) return true;
        const pipe = self.fq.recvPipe(&self.prefetched_msg) catch return false;
        std.debug.assert(!self.prefetched_msg.hasMore());
        self.prefetched_routing_id.close() catch unreachable;
        self.prefetched_routing_id.initBuffer(pipe.routing_id) catch @panic("out of memory");
        if (self.prefetched_msg.metadata) |md| self.prefetched_routing_id.setMetadata(md);
        self.prefetched_routing_id.setFlags(Flags.more);
        self.prefetched = true;
        self.routing_id_sent = false;
        return true;
    }

    /// Names a new connection: ZMQ_CONNECT_ROUTING_ID for our own connect,
    /// else a generated 5-byte id (0 followed by a counter).
    fn identifyPeer(self: *Stream, s: *SocketBase, pipe: *Pipe, locally_initiated: bool) error{NoMem}!void {
        const a = s.own.object.ctx.allocator;
        var buf: [5]u8 = undefined;
        const routing_id: []const u8 = if (locally_initiated and self.connect_routing_id.items.len > 0) blk: {
            std.debug.assert(!self.out_pipes.contains(self.connect_routing_id.items));
            break :blk self.connect_routing_id.items;
        } else blk: {
            buf[0] = 0;
            std.mem.writeInt(u32, buf[1..5], self.next_integral_routing_id, .big);
            self.next_integral_routing_id +%= 1;
            // libzmq also records it as the socket's routing id option.
            @memcpy(s.own.options.routing_id[0..buf.len], &buf);
            s.own.options.routing_id_size = buf.len;
            break :blk &buf;
        };
        try pipe.setRoutingId(routing_id);
        if (locally_initiated and self.connect_routing_id.items.len > 0) self.connect_routing_id.clearRetainingCapacity();
        self.out_pipes.put(a, pipe.routing_id, .{ .pipe = pipe, .active = true }) catch return error.NoMem;
    }
};
