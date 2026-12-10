// SPDX-License-Identifier: MPL-2.0
//! ZMQ_XSUB: fair-queues messages from publishers and forwards
//! subscriptions upstream. Subscriptions are sent as messages (a leading
//! 1/0 byte, or subscribe/cancel commands from SUB) and cached in a trie so
//! that new publishers get all of them. SUB (sub.zig) embeds this.
//! Port of libzmq's xsub.cpp.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const build_options = @import("build_options");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const lb_fq = @import("../pipe/lb_fq.zig");
const Dist = @import("../pipe/dist.zig").Dist;
const Trie = @import("../sub/trie.zig").Trie;
const SocketBase = @import("socket_base.zig").SocketBase;
const Options = @import("options.zig").Options;
const options_ = @import("options.zig");

pub const XSub = struct {
    fq: lb_fq.FairQueue = .{},
    dist: Dist = .{},
    subscriptions: Trie,
    /// Forward unsubscriptions even for topics still subscribed (draft
    /// ZMQ_XSUB_VERBOSE_UNSUBSCRIBE).
    verbose_unsubs: bool = false,
    /// A message prefetched by xhasIn.
    has_message: bool = false,
    message: Msg = .empty(),
    more_send: bool = false,
    more_recv: bool = false,
    /// The parts of the current outgoing message are (un)subscriptions.
    process_subscribe: bool = false,
    /// ZMQ_ONLY_FIRST_SUBSCRIBE: only a message's first part may be a subscription.
    only_first_subscribe: bool = false,

    pub fn init(allocator: std.mem.Allocator) XSub {
        return .{ .subscriptions = .init(allocator) };
    }

    pub fn initOptions(_: *XSub, options: *Options) void {
        // Don't wait for pending subscriptions to go out on close.
        options.linger.store(0, .monotonic);
    }

    pub fn deinit(self: *XSub, allocator: std.mem.Allocator) void {
        self.message.close() catch unreachable;
        self.fq.deinit(allocator);
        self.dist.deinit(allocator);
        self.subscriptions.deinit();
    }

    pub fn xattachPipe(self: *XSub, s: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        const a = s.own.object.ctx.allocator;
        try self.fq.attach(a, pipe);
        try self.dist.attach(a, pipe);
        // Send all cached subscriptions to the new upstream peer.
        try self.subscriptions.apply(pipe, sendSubscription);
        pipe.flush();
    }

    /// Reconnected: the new peer needs all subscriptions again.
    pub fn xhiccuped(self: *XSub, _: *SocketBase, pipe: *Pipe) void {
        self.subscriptions.apply(pipe, sendSubscription) catch {};
        pipe.flush();
    }

    pub fn xreadActivated(self: *XSub, _: *SocketBase, pipe: *Pipe) void {
        self.fq.activated(pipe);
    }

    pub fn xwriteActivated(self: *XSub, _: *SocketBase, pipe: *Pipe) void {
        self.dist.activated(pipe);
    }

    pub fn xpipeTerminated(self: *XSub, _: *SocketBase, pipe: *Pipe) void {
        self.fq.pipeTerminated(pipe);
        self.dist.pipeTerminated(pipe);
    }

    pub fn xsetsockopt(self: *XSub, _: *SocketBase, option: c_int, optval: []const u8) err.Error!bool {
        switch (option) {
            c.ZMQ_ONLY_FIRST_SUBSCRIBE => self.only_first_subscribe = try nonNegativeBool(optval),
            c.ZMQ_XSUB_VERBOSE_UNSUBSCRIBE => {
                if (!build_options.draft) return false;
                self.verbose_unsubs = try nonNegativeBool(optval);
            },
            else => return false,
        }
        return true;
    }

    pub fn xgetsockopt(self: *XSub, _: *SocketBase, option: c_int, optval: []u8, optvallen: *usize) err.Error!bool {
        if (option != c.ZMQ_TOPICS_COUNT) return false;
        try options_.putValue(c_int, optval, optvallen, @intCast(self.subscriptions.numPrefixes()));
        return true;
    }

    pub fn xsend(self: *XSub, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        const first_part = !self.more_send;
        self.more_send = msg.hasMore();

        if (first_part) {
            self.process_subscribe = !self.only_first_subscribe;
        } else if (!self.process_subscribe) {
            // A user message sent upstream to XPUB.
            self.dist.sendToAll(msg);
            return;
        }

        _ = s;
        const body = msg.slice();
        if (msg.isSubscribe() or (body.len > 0 and body[0] == 1)) {
            // Duplicates are not filtered here: XPUB does that, and doing it
            // twice breaks ZMQ_XPUB_VERBOSE behind forwarding devices.
            const topic = if (msg.isSubscribe()) msg.commandBody() else body[1..];
            _ = try self.subscriptions.add(topic);
            self.process_subscribe = true;
            self.dist.sendToAll(msg);
            return;
        }
        if (msg.isCancel() or (body.len > 0 and body[0] == 0)) {
            const topic = if (msg.isCancel()) msg.commandBody() else body[1..];
            self.process_subscribe = true;
            const removed = self.subscriptions.rm(topic);
            if (removed or self.verbose_unsubs) {
                self.dist.sendToAll(msg);
                return;
            }
            // Still subscribed downstream: swallow the unsubscription.
            msg.close() catch unreachable;
            msg.init();
            return;
        }
        // A user message sent upstream to XPUB.
        self.dist.sendToAll(msg);
    }

    pub fn xhasOut(_: *XSub, _: *SocketBase) bool {
        // Subscriptions can be added or removed at any time.
        return true;
    }

    pub fn xrecv(self: *XSub, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        // A message prefetched by xhasIn (zmq_poll / ZMQ_EVENTS) goes first.
        if (self.has_message) {
            msg.move(&self.message) catch unreachable;
            self.has_message = false;
            self.more_recv = msg.hasMore();
            return;
        }
        // Like libzmq, a steady stream of non-matching messages keeps us here.
        while (true) {
            _ = try self.fq.recvPipe(msg);
            // Later parts of a message pass through unfiltered.
            if (self.more_recv or !s.own.options.filter or self.match(s, msg)) {
                self.more_recv = msg.hasMore();
                return;
            }
            self.dropRest(msg);
        }
    }

    pub fn xhasIn(self: *XSub, s: *SocketBase) bool {
        if (self.more_recv or self.has_message) return true;
        while (true) {
            _ = self.fq.recvPipe(&self.message) catch return false;
            if (!s.own.options.filter or self.match(s, &self.message)) {
                self.has_message = true;
                return true;
            }
            self.dropRest(&self.message);
        }
    }

    /// Pops the remaining parts of a non-matching message.
    fn dropRest(self: *XSub, msg: *Msg) void {
        while (msg.hasMore()) _ = self.fq.recvPipe(msg) catch unreachable;
    }

    fn match(self: *XSub, s: *SocketBase, msg: *Msg) bool {
        return self.subscriptions.check(msg.slice()) != s.own.options.invert_matching;
    }

    fn sendSubscription(pipe: *Pipe, topic: []const u8) void {
        var msg: Msg = undefined;
        // Out of memory or at SNDHWM, the subscription is dropped, as with
        // zmq_setsockopt(ZMQ_SUBSCRIBE) at the HWM.
        msg.initSubscribe(topic) catch return;
        if (!pipe.write(&msg)) msg.close() catch unreachable;
    }
};

pub fn nonNegativeBool(optval: []const u8) err.Error!bool {
    if (optval.len != @sizeOf(c_int)) return error.Inval;
    const v = std.mem.bytesToValue(c_int, optval[0..@sizeOf(c_int)]);
    if (v < 0) return error.Inval;
    return v != 0;
}
