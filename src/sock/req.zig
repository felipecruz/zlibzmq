// SPDX-License-Identifier: MPL-2.0
//! ZMQ_REQ: a DEALER that enforces strict request/reply alternation and
//! wraps each request in an envelope (empty delimiter frame, optionally
//! preceded by a request id with ZMQ_REQ_CORRELATE).
//! Diagrams: src/sock/README.md.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const Flags = @import("../core/msg.zig").Flags;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const SocketBase = @import("socket_base.zig").SocketBase;
const Dealer = @import("dealer.zig").Dealer;

pub const Req = struct {
    dealer: Dealer = .{},
    /// A request was sent; the reply hasn't been fully received.
    receiving_reply: bool = false,
    /// The next frame starts a new message.
    message_begins: bool = true,
    /// Pipe the current request went to; replies from other pipes are dropped.
    reply_pipe: ?*Pipe = null,
    request_id_frames_enabled: bool = false,
    request_id: u32 = 0,
    /// ZMQ_REQ_RELAXED unset: sending again before the reply is an error.
    strict: bool = true,

    pub fn deinit(self: *Req, allocator: std.mem.Allocator) void {
        self.dealer.deinit(allocator);
    }

    pub fn xsetsockopt(self: *Req, s: *SocketBase, option: c_int, optval: []const u8) err.Error!bool {
        switch (option) {
            c.ZMQ_REQ_CORRELATE, c.ZMQ_REQ_RELAXED => {
                if (optval.len != @sizeOf(c_int)) return error.Inval;
                const v = std.mem.bytesToValue(c_int, optval[0..@sizeOf(c_int)]);
                if (v < 0) return error.Inval;
                if (option == c.ZMQ_REQ_CORRELATE) self.request_id_frames_enabled = v != 0 else self.strict = v == 0;
                return true;
            },
            else => return self.dealer.xsetsockopt(s, option, optval),
        }
    }

    pub fn xattachPipe(self: *Req, s: *SocketBase, pipe: *Pipe, sub: bool, local: bool) error{NoMem}!void {
        return self.dealer.xattachPipe(s, pipe, sub, local);
    }

    pub fn xsend(self: *Req, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        // A request was already sent and the reply has not arrived yet.
        if (self.receiving_reply) {
            if (self.strict) return error.Fsm;
            self.receiving_reply = false;
            self.message_begins = true;
        }

        if (self.message_begins) {
            self.reply_pipe = null;

            if (self.request_id_frames_enabled) {
                self.request_id +%= 1;
                var id: Msg = undefined;
                id.initBuffer(std.mem.asBytes(&self.request_id)) catch return error.NoMem;
                id.setFlags(Flags.more);
                self.reply_pipe = try self.dealer.sendPipe(&id);
            }

            var bottom: Msg = .empty();
            bottom.setFlags(Flags.more);
            if (try self.dealer.sendPipe(&bottom)) |p| self.reply_pipe = p;
            std.debug.assert(self.reply_pipe != null);
            self.message_begins = false;

            // Drop stale replies to earlier requests.
            var drop: Msg = .empty();
            while (true) {
                self.dealer.xrecv(s, &drop) catch break;
            }
            drop.close() catch {};
        }

        const more = msg.hasMore();
        try self.dealer.xsend(s, msg);
        // Request fully sent: now wait for the reply.
        if (!more) {
            self.receiving_reply = true;
            self.message_begins = true;
        }
    }

    pub fn xrecv(self: *Req, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        if (!self.receiving_reply) return error.Fsm;

        // Skip envelope frames, discarding replies that don't match.
        while (self.message_begins) {
            if (self.request_id_frames_enabled) {
                try self.recvReplyPipe(msg);
                const ok = msg.hasMore() and msg.size() == @sizeOf(u32) and
                    std.mem.bytesToValue(u32, msg.slice()[0..4]) == self.request_id;
                if (!ok) {
                    try self.skipRest(msg);
                    continue;
                }
            }
            // The empty delimiter frame.
            try self.recvReplyPipe(msg);
            if (!msg.hasMore() or msg.size() != 0) {
                try self.skipRest(msg);
                continue;
            }
            self.message_begins = false;
        }

        try self.recvReplyPipe(msg);
        // Reply fully received: a new request may be sent.
        if (!msg.hasMore()) {
            self.receiving_reply = false;
            self.message_begins = true;
        }
    }

    fn skipRest(self: *Req, msg: *Msg) SocketBase.XError!void {
        while (msg.hasMore()) self.recvReplyPipe(msg) catch unreachable;
    }

    /// Receives from the pipe the request went to, dropping anything else.
    fn recvReplyPipe(self: *Req, msg: *Msg) SocketBase.XError!void {
        while (true) {
            const pipe = try self.dealer.recvPipe(msg);
            if (self.reply_pipe == null or pipe == self.reply_pipe.?) return;
        }
    }

    pub fn xhasIn(self: *Req, s: *SocketBase) bool {
        if (!self.receiving_reply) return false;
        return self.dealer.xhasIn(s);
    }

    pub fn xhasOut(self: *Req, s: *SocketBase) bool {
        if (self.receiving_reply and self.strict) return false;
        return self.dealer.xhasOut(s);
    }

    pub fn xreadActivated(self: *Req, s: *SocketBase, pipe: *Pipe) void {
        self.dealer.xreadActivated(s, pipe);
    }

    pub fn xwriteActivated(self: *Req, s: *SocketBase, pipe: *Pipe) void {
        self.dealer.xwriteActivated(s, pipe);
    }

    pub fn xpipeTerminated(self: *Req, s: *SocketBase, pipe: *Pipe) void {
        if (self.reply_pipe == pipe) self.reply_pipe = null;
        self.dealer.xpipeTerminated(s, pipe);
    }
};
