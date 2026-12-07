// SPDX-License-Identifier: MPL-2.0
//! ZMQ_PUSH: load-balances messages over its peers; never receives.

const std = @import("std");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const lb_fq = @import("../pipe/lb_fq.zig");
const SocketBase = @import("socket_base.zig").SocketBase;

pub const Push = struct {
    lb: lb_fq.LoadBalancer = .{},

    pub fn deinit(self: *Push, allocator: std.mem.Allocator) void {
        self.lb.deinit(allocator);
    }

    pub fn xattachPipe(self: *Push, s: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        // Nobody would read a delimiter we send back: terminate right away.
        pipe.setNoDelay();
        try self.lb.attach(s.own.object.ctx.allocator, pipe);
    }

    pub fn xsend(self: *Push, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        _ = try self.lb.sendPipe(msg);
    }

    pub fn xrecv(_: *Push, _: *SocketBase, _: *Msg) SocketBase.XError!void {
        return error.NotSup;
    }

    pub fn xhasIn(_: *Push, _: *SocketBase) bool {
        return false;
    }

    pub fn xhasOut(self: *Push, _: *SocketBase) bool {
        return self.lb.hasOut();
    }

    pub fn xreadActivated(_: *Push, _: *SocketBase, _: *Pipe) void {
        unreachable; // peers never write to us
    }

    pub fn xwriteActivated(self: *Push, _: *SocketBase, pipe: *Pipe) void {
        self.lb.activated(pipe);
    }

    pub fn xpipeTerminated(self: *Push, _: *SocketBase, pipe: *Pipe) void {
        self.lb.pipeTerminated(pipe);
    }
};
