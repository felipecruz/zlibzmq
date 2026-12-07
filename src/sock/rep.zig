// SPDX-License-Identifier: MPL-2.0
//! ZMQ_REP: a ROUTER that alternates receive/send and keeps the request
//! envelope (routing id frames up to the empty delimiter) to route the reply.
//! Diagrams: src/sock/README.md.

const std = @import("std");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const SocketBase = @import("socket_base.zig").SocketBase;
const Router = @import("router.zig").Router;
const Options = @import("options.zig").Options;
const err = @import("../core/err.zig");

pub const Rep = struct {
    router: Router,
    /// A request was received; the reply hasn't been fully sent.
    sending_reply: bool = false,
    /// The next frame received starts a new request (envelope first).
    request_begins: bool = true,

    pub fn initOptions(self: *Rep, options: *Options) void {
        self.router.initOptions(options);
    }

    pub fn deinit(self: *Rep, allocator: std.mem.Allocator) void {
        self.router.deinit(allocator);
    }

    pub fn xsetsockopt(self: *Rep, s: *SocketBase, option: c_int, optval: []const u8) err.Error!bool {
        return self.router.xsetsockopt(s, option, optval);
    }

    pub fn xattachPipe(self: *Rep, s: *SocketBase, pipe: *Pipe, sub: bool, local: bool) error{NoMem}!void {
        return self.router.xattachPipe(s, pipe, sub, local);
    }

    pub fn xsend(self: *Rep, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        if (!self.sending_reply) return error.Fsm;
        const more = msg.hasMore();
        try self.router.xsend(s, msg);
        if (!more) self.sending_reply = false;
    }

    pub fn xrecv(self: *Rep, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        if (self.sending_reply) return error.Fsm;

        // Copy the envelope (routing ids up to the empty delimiter) straight
        // into the reply being prepared.
        if (self.request_begins) {
            while (true) {
                try self.router.xrecv(s, msg);
                if (msg.hasMore()) {
                    const bottom = msg.size() == 0;
                    self.router.xsend(s, msg) catch unreachable;
                    if (bottom) break;
                } else {
                    // Malformed request without delimiter: drop it.
                    self.router.rollback();
                }
            }
            self.request_begins = false;
        }

        try self.router.xrecv(s, msg);
        // Request fully received: the next action must be sending the reply.
        if (!msg.hasMore()) {
            self.sending_reply = true;
            self.request_begins = true;
        }
    }

    pub fn xhasIn(self: *Rep, s: *SocketBase) bool {
        if (self.sending_reply) return false;
        return self.router.xhasIn(s);
    }

    pub fn xhasOut(self: *Rep, s: *SocketBase) bool {
        if (!self.sending_reply) return false;
        return self.router.xhasOut(s);
    }

    pub fn xreadActivated(self: *Rep, s: *SocketBase, pipe: *Pipe) void {
        self.router.xreadActivated(s, pipe);
    }

    pub fn xwriteActivated(self: *Rep, s: *SocketBase, pipe: *Pipe) void {
        self.router.xwriteActivated(s, pipe);
    }

    pub fn xpipeTerminated(self: *Rep, s: *SocketBase, pipe: *Pipe) void {
        self.router.xpipeTerminated(s, pipe);
    }
};
