// SPDX-License-Identifier: MPL-2.0
//! ZMQ_SCATTER (draft, thread-safe): PUSH without multipart. Load-balances
//! messages to its peers; never receives.

const std = @import("std");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const lb_fq = @import("../pipe/lb_fq.zig");
const SocketBase = @import("socket_base.zig").SocketBase;

pub const Scatter = struct {
    pub const thread_safe = true;

    lb: lb_fq.LoadBalancer = .{},

    pub fn deinit(self: *Scatter, allocator: std.mem.Allocator) void {
        self.lb.deinit(allocator);
    }

    pub fn xattachPipe(self: *Scatter, s: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        try self.lb.attach(s.own.object.ctx.allocator, pipe);
    }

    pub fn xsend(self: *Scatter, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        if (msg.hasMore()) return error.Inval;
        _ = try self.lb.sendPipe(msg);
    }

    pub fn xrecv(_: *Scatter, _: *SocketBase, _: *Msg) SocketBase.XError!void {
        return error.NotSup;
    }

    pub fn xhasIn(_: *Scatter, _: *SocketBase) bool {
        return false;
    }

    pub fn xhasOut(self: *Scatter, _: *SocketBase) bool {
        return self.lb.hasOut();
    }

    pub fn xreadActivated(_: *Scatter, _: *SocketBase, _: *Pipe) void {
        unreachable; // we never read from peers
    }

    pub fn xwriteActivated(self: *Scatter, _: *SocketBase, pipe: *Pipe) void {
        self.lb.activated(pipe);
    }

    pub fn xpipeTerminated(self: *Scatter, _: *SocketBase, pipe: *Pipe) void {
        self.lb.pipeTerminated(pipe);
    }
};
