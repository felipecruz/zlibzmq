// SPDX-License-Identifier: MPL-2.0
//! ZMQ_SERVER (draft, thread-safe): ROUTER without multipart. Each peer gets
//! a 32-bit routing id, carried in the message (zmq_msg_routing_id) rather
//! than in a frame.

const std = @import("std");
const random = @import("../core/random.zig");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const FairQueue = @import("../pipe/lb_fq.zig").FairQueue;
const SocketBase = @import("socket_base.zig").SocketBase;
const Options = @import("options.zig").Options;
const recvSinglePart = @import("client.zig").recvSinglePart;

const OutPipe = struct { pipe: *Pipe, active: bool };

pub const Server = struct {
    pub const thread_safe = true;

    fq: FairQueue = .{},
    out_pipes: std.AutoHashMapUnmanaged(u32, OutPipe) = .empty,
    next_routing_id: u32,

    pub fn initOptions(_: *Server, options: *Options) void {
        options.can_send_hello_msg = true;
        options.can_recv_disconnect_msg = true;
    }

    pub fn init() Server {
        return .{ .next_routing_id = random.int(u32) };
    }

    pub fn deinit(self: *Server, allocator: std.mem.Allocator) void {
        std.debug.assert(self.out_pipes.count() == 0);
        self.out_pipes.deinit(allocator);
        self.fq.deinit(allocator);
    }

    pub fn xattachPipe(self: *Server, s: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        // Never routing id zero.
        var id = self.next_routing_id;
        self.next_routing_id +%= 1;
        if (id == 0) {
            id = self.next_routing_id;
            self.next_routing_id +%= 1;
        }
        pipe.server_routing_id = id;
        const a = s.own.object.ctx.allocator;
        const gop = self.out_pipes.getOrPut(a, id) catch return error.NoMem;
        std.debug.assert(!gop.found_existing);
        gop.value_ptr.* = .{ .pipe = pipe, .active = true };
        self.fq.attach(a, pipe) catch {
            _ = self.out_pipes.remove(id);
            return error.NoMem;
        };
    }

    pub fn xpipeTerminated(self: *Server, _: *SocketBase, pipe: *Pipe) void {
        const removed = self.out_pipes.remove(pipe.server_routing_id);
        std.debug.assert(removed);
        self.fq.pipeTerminated(pipe);
    }

    pub fn xreadActivated(self: *Server, _: *SocketBase, pipe: *Pipe) void {
        self.fq.activated(pipe);
    }

    pub fn xwriteActivated(self: *Server, _: *SocketBase, pipe: *Pipe) void {
        const op = self.out_pipes.getPtr(pipe.server_routing_id).?;
        std.debug.assert(!op.active);
        op.active = true;
    }

    pub fn xsend(self: *Server, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        if (msg.hasMore()) return error.Inval;
        const op = self.out_pipes.getPtr(msg.routingId()) orelse return error.HostUnreach;
        if (!op.pipe.checkWrite()) {
            op.active = false;
            return error.Again;
        }
        // The message may travel over inproc; the id means nothing there.
        msg.resetRoutingId();
        if (op.pipe.write(msg)) {
            op.pipe.flush();
        } else {
            msg.close() catch unreachable;
        }
        msg.init();
    }

    pub fn xrecv(self: *Server, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        const pipe = try recvSinglePart(&self.fq, msg);
        msg.setRoutingId(pipe.server_routing_id) catch unreachable;
    }

    pub fn xhasIn(self: *Server, _: *SocketBase) bool {
        return self.fq.hasIn();
    }

    /// Always: whether a send succeeds depends on the peer it is routed to.
    pub fn xhasOut(_: *Server, _: *SocketBase) bool {
        return true;
    }

    /// zmq_disconnect_peer.
    pub fn disconnectPeer(self: *Server, routing_id: u32) error{HostUnreach}!void {
        const op = self.out_pipes.get(routing_id) orelse return error.HostUnreach;
        // xpipeTerminated removes it from the map.
        op.pipe.terminate(false);
    }
};
