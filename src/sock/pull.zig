// SPDX-License-Identifier: MPL-2.0
//! ZMQ_PULL: fair-queues messages from its peers; never sends.

const std = @import("std");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const lb_fq = @import("../pipe/lb_fq.zig");
const SocketBase = @import("socket_base.zig").SocketBase;

pub const Pull = struct {
    fq: lb_fq.FairQueue = .{},

    pub fn deinit(self: *Pull, allocator: std.mem.Allocator) void {
        self.fq.deinit(allocator);
    }

    pub fn xattachPipe(self: *Pull, s: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        try self.fq.attach(s.own.object.ctx.allocator, pipe);
    }

    pub fn xsend(_: *Pull, _: *SocketBase, _: *Msg) SocketBase.XError!void {
        return error.NotSup;
    }

    pub fn xrecv(self: *Pull, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        _ = try self.fq.recvPipe(msg);
    }

    pub fn xhasIn(self: *Pull, _: *SocketBase) bool {
        return self.fq.hasIn();
    }

    pub fn xhasOut(_: *Pull, _: *SocketBase) bool {
        return false;
    }

    pub fn xreadActivated(self: *Pull, _: *SocketBase, pipe: *Pipe) void {
        self.fq.activated(pipe);
    }

    pub fn xwriteActivated(_: *Pull, _: *SocketBase, _: *Pipe) void {
        unreachable; // we never write to peers
    }

    pub fn xpipeTerminated(self: *Pull, _: *SocketBase, pipe: *Pipe) void {
        self.fq.pipeTerminated(pipe);
    }
};
