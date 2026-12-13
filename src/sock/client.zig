// SPDX-License-Identifier: MPL-2.0
//! ZMQ_CLIENT (draft, thread-safe): DEALER without multipart. Load-balances
//! outgoing messages, fair-queues incoming ones.

const std = @import("std");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const lb_fq = @import("../pipe/lb_fq.zig");
const SocketBase = @import("socket_base.zig").SocketBase;
const Options = @import("options.zig").Options;

pub const Client = struct {
    pub const thread_safe = true;

    fq: lb_fq.FairQueue = .{},
    lb: lb_fq.LoadBalancer = .{},

    pub fn initOptions(_: *Client, options: *Options) void {
        options.can_send_hello_msg = true;
        options.can_recv_hiccup_msg = true;
    }

    pub fn deinit(self: *Client, allocator: std.mem.Allocator) void {
        self.fq.deinit(allocator);
        self.lb.deinit(allocator);
    }

    pub fn xattachPipe(self: *Client, s: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        const a = s.own.object.ctx.allocator;
        try self.fq.attach(a, pipe);
        try self.lb.attach(a, pipe);
    }

    pub fn xsend(self: *Client, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        if (msg.hasMore()) return error.Inval;
        _ = try self.lb.sendPipe(msg);
    }

    pub fn xrecv(self: *Client, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        _ = try recvSinglePart(&self.fq, msg);
    }

    pub fn xhasIn(self: *Client, _: *SocketBase) bool {
        return self.fq.hasIn();
    }

    pub fn xhasOut(self: *Client, _: *SocketBase) bool {
        return self.lb.hasOut();
    }

    pub fn xreadActivated(self: *Client, _: *SocketBase, pipe: *Pipe) void {
        self.fq.activated(pipe);
    }

    pub fn xwriteActivated(self: *Client, _: *SocketBase, pipe: *Pipe) void {
        self.lb.activated(pipe);
    }

    pub fn xpipeTerminated(self: *Client, _: *SocketBase, pipe: *Pipe) void {
        self.fq.pipeTerminated(pipe);
        self.lb.pipeTerminated(pipe);
    }
};

/// Receives the next single-part message, dropping multipart ones (which a
/// libzmq peer of the wrong type might send). Returns the pipe it came from.
pub fn recvSinglePart(fq: *lb_fq.FairQueue, msg: *Msg) error{Again}!*Pipe {
    var pipe = try fq.recvPipe(msg);
    while (msg.hasMore()) {
        // Drop the rest of this message, then take the next one.
        while (msg.hasMore()) _ = try fq.recvPipe(msg);
        pipe = try fq.recvPipe(msg);
    }
    return pipe;
}
