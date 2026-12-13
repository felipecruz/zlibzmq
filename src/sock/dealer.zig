// SPDX-License-Identifier: MPL-2.0
//! ZMQ_DEALER: load-balances outgoing messages, fair-queues incoming ones.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const lb_fq = @import("../pipe/lb_fq.zig");
const SocketBase = @import("socket_base.zig").SocketBase;
const Options = @import("options.zig").Options;

pub const Dealer = struct {
    fq: lb_fq.FairQueue = .{},
    lb: lb_fq.LoadBalancer = .{},
    /// Send an empty message to each new peer (ZMQ_PROBE_ROUTER).
    probe_router: bool = false,

    pub fn initOptions(_: *Dealer, options: *Options) void {
        options.can_send_hello_msg = true;
        options.can_recv_hiccup_msg = true;
    }

    pub fn deinit(self: *Dealer, allocator: std.mem.Allocator) void {
        self.fq.deinit(allocator);
        self.lb.deinit(allocator);
    }

    pub fn xsetsockopt(self: *Dealer, _: *SocketBase, option: c_int, optval: []const u8) err.Error!bool {
        switch (option) {
            c.ZMQ_PROBE_ROUTER => {
                if (optval.len != @sizeOf(c_int)) return error.Inval;
                const v = std.mem.bytesToValue(c_int, optval[0..@sizeOf(c_int)]);
                if (v < 0) return error.Inval;
                self.probe_router = v != 0;
                return true;
            },
            else => return false,
        }
    }

    pub fn xattachPipe(self: *Dealer, s: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        if (self.probe_router) {
            var probe: Msg = .empty();
            _ = pipe.write(&probe);
            pipe.flush();
        }
        const a = s.own.object.ctx.allocator;
        try self.fq.attach(a, pipe);
        try self.lb.attach(a, pipe);
    }

    pub fn xsend(self: *Dealer, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        _ = try self.sendPipe(msg);
    }

    pub fn xrecv(self: *Dealer, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        _ = try self.recvPipe(msg);
    }

    pub fn sendPipe(self: *Dealer, msg: *Msg) SocketBase.XError!?*Pipe {
        return self.lb.sendPipe(msg);
    }

    pub fn recvPipe(self: *Dealer, msg: *Msg) SocketBase.XError!*Pipe {
        return self.fq.recvPipe(msg);
    }

    pub fn xhasIn(self: *Dealer, _: *SocketBase) bool {
        return self.fq.hasIn();
    }

    pub fn xhasOut(self: *Dealer, _: *SocketBase) bool {
        return self.lb.hasOut();
    }

    pub fn xreadActivated(self: *Dealer, _: *SocketBase, pipe: *Pipe) void {
        self.fq.activated(pipe);
    }

    pub fn xwriteActivated(self: *Dealer, _: *SocketBase, pipe: *Pipe) void {
        self.lb.activated(pipe);
    }

    pub fn xpipeTerminated(self: *Dealer, _: *SocketBase, pipe: *Pipe) void {
        self.fq.pipeTerminated(pipe);
        self.lb.pipeTerminated(pipe);
    }
};
