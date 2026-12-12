// SPDX-License-Identifier: MPL-2.0
//! ZMQ_GATHER (draft, thread-safe): PULL without multipart. Fair-queues
//! messages from its peers; never sends.

const std = @import("std");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const lb_fq = @import("../pipe/lb_fq.zig");
const SocketBase = @import("socket_base.zig").SocketBase;
const recvSinglePart = @import("client.zig").recvSinglePart;

pub const Gather = struct {
    pub const thread_safe = true;

    fq: lb_fq.FairQueue = .{},

    pub fn deinit(self: *Gather, allocator: std.mem.Allocator) void {
        self.fq.deinit(allocator);
    }

    pub fn xattachPipe(self: *Gather, s: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        try self.fq.attach(s.own.object.ctx.allocator, pipe);
    }

    pub fn xsend(_: *Gather, _: *SocketBase, _: *Msg) SocketBase.XError!void {
        return error.NotSup;
    }

    pub fn xrecv(self: *Gather, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        _ = try recvSinglePart(&self.fq, msg);
    }

    pub fn xhasIn(self: *Gather, _: *SocketBase) bool {
        return self.fq.hasIn();
    }

    pub fn xhasOut(_: *Gather, _: *SocketBase) bool {
        return false;
    }

    pub fn xreadActivated(self: *Gather, _: *SocketBase, pipe: *Pipe) void {
        self.fq.activated(pipe);
    }

    pub fn xwriteActivated(_: *Gather, _: *SocketBase, _: *Pipe) void {
        unreachable; // we never write to peers
    }

    pub fn xpipeTerminated(self: *Gather, _: *SocketBase, pipe: *Pipe) void {
        self.fq.pipeTerminated(pipe);
    }
};
