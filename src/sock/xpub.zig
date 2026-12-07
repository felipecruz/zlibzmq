// SPDX-License-Identifier: MPL-2.0
//! ZMQ_XPUB: distributes messages to subscribers whose subscriptions match
//! (an mtrie keyed by topic prefix, valued by pipe), and hands
//! (un)subscriptions to the application as messages. PUB (pub.zig) embeds
//! this. Port of libzmq's xpub.cpp, including the verbose, manual, nodrop
//! and welcome-message options.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const Metadata = @import("../core/metadata.zig");
const Pipe = @import("../pipe/pipe.zig").Pipe;
const Dist = @import("../pipe/dist.zig").Dist;
const Mtrie = @import("../sub/mtrie.zig").Mtrie(*Pipe);
const SocketBase = @import("socket_base.zig").SocketBase;
const options_ = @import("options.zig");
const nonNegativeBool = @import("xsub.zig").nonNegativeBool;

/// A (un)subscription or upstream user message waiting for xrecv.
const Pending = struct {
    /// Owned.
    data: []u8,
    metadata: ?*Metadata,
    flags: u8,
};

pub const XPub = struct {
    subscriptions: Mtrie,
    /// ZMQ_XPUB_MANUAL: what each pipe asked for, applied to `subscriptions`
    /// only by the application (ZMQ_SUBSCRIBE on this socket).
    manual_subscriptions: Mtrie,
    dist: Dist = .{},
    verbose_subs: bool = false,
    verbose_unsubs: bool = false,
    more_send: bool = false,
    more_recv: bool = false,
    process_subscribe: bool = false,
    only_first_subscribe: bool = false,
    /// Drop messages for subscribers at their HWM (false: ZMQ_XPUB_NODROP).
    lossy: bool = true,
    manual: bool = false,
    /// ZMQ_XPUB_MANUAL_LAST_VALUE: send only to the pipe that last subscribed.
    send_last_pipe: bool = false,
    /// Pipe of the subscription the application read last (manual mode).
    last_pipe: ?*Pipe = null,
    /// Pipe of each pending subscription (manual mode); null for synthetic ones.
    pending_pipes: std.Deque(?*Pipe) = .empty,
    pending: std.Deque(Pending) = .empty,
    welcome_msg: Msg = .empty(),

    pub fn init(allocator: std.mem.Allocator) XPub {
        return .{ .subscriptions = .init(allocator), .manual_subscriptions = .init(allocator) };
    }

    pub fn deinit(self: *XPub, allocator: std.mem.Allocator) void {
        self.welcome_msg.close() catch unreachable;
        while (self.pending.popFront()) |p| freePending(allocator, p);
        self.pending.deinit(allocator);
        self.pending_pipes.deinit(allocator);
        self.subscriptions.deinit();
        self.manual_subscriptions.deinit();
        self.dist.deinit(allocator);
    }

    fn freePending(allocator: std.mem.Allocator, p: Pending) void {
        allocator.free(p.data);
        if (p.metadata) |md| md.release();
    }

    pub fn xattachPipe(self: *XPub, s: *SocketBase, pipe: *Pipe, subscribe_to_all: bool, _: bool) error{NoMem}!void {
        const a = s.own.object.ctx.allocator;
        try self.dist.attach(a, pipe);
        if (subscribe_to_all) _ = try self.subscriptions.add("", pipe);

        if (self.welcome_msg.size() > 0) {
            var copy: Msg = .empty();
            copy.copy(&self.welcome_msg) catch unreachable;
            const ok = pipe.write(&copy);
            std.debug.assert(ok);
            pipe.flush();
        }
        // The pipe is active when attached: read any subscriptions already there.
        self.xreadActivated(s, pipe);
    }

    pub fn xreadActivated(self: *XPub, s: *SocketBase, pipe: *Pipe) void {
        self.readSubscriptions(s, pipe) catch @panic("out of memory");
    }

    fn readSubscriptions(self: *XPub, s: *SocketBase, pipe: *Pipe) error{NoMem}!void {
        const a = s.own.object.ctx.allocator;
        const socket_type = s.own.options.type;
        var msg: Msg = .empty();
        while (pipe.read(&msg)) {
            defer msg.close() catch unreachable;
            const body = msg.slice();
            var topic: []const u8 = &.{};
            var subscribe = false;
            var is_subscription = false;
            const first_part = !self.more_recv;
            self.more_recv = msg.hasMore();

            if (first_part or self.process_subscribe) {
                if (msg.isSubscribe() or msg.isCancel()) {
                    topic = msg.commandBody();
                    subscribe = msg.isSubscribe();
                    is_subscription = true;
                } else if (body.len > 0 and (body[0] == 0 or body[0] == 1)) {
                    topic = body[1..];
                    subscribe = body[0] == 1;
                    is_subscription = true;
                }
            }
            if (first_part) self.process_subscribe = !self.only_first_subscribe or is_subscription;

            if (is_subscription) {
                var notify = false;
                if (self.manual) {
                    // Kept so the pipe's subscriptions can be undone when it goes away.
                    if (subscribe) {
                        _ = try self.manual_subscriptions.add(topic, pipe);
                    } else {
                        _ = self.manual_subscriptions.rm(topic, pipe);
                    }
                    self.pending_pipes.pushBack(a, pipe) catch return error.NoMem;
                } else if (subscribe) {
                    const first_added = try self.subscriptions.add(topic, pipe);
                    notify = first_added or self.verbose_subs;
                } else {
                    const result = self.subscriptions.rm(topic, pipe);
                    notify = result != .values_remain or self.verbose_unsubs;
                }

                // Hand new/removed subscriptions to the application as
                // old-style messages: a 1/0 byte followed by the topic.
                if (self.manual or (socket_type == c.ZMQ_XPUB and notify)) {
                    const data = a.alloc(u8, topic.len + 1) catch return error.NoMem;
                    data[0] = @intFromBool(subscribe);
                    @memcpy(data[1..], topic);
                    try self.pushPending(a, data, msg.metadata, 0);
                }
            } else if (socket_type != c.ZMQ_PUB) {
                // A user message coming upstream from XSUB (PUB ignores them).
                try self.pushPending(a, a.dupe(u8, body) catch return error.NoMem, msg.metadata, msg.flags);
            }
        }
    }

    /// Queues `data` (owned) for xrecv, taking a reference on `metadata`.
    fn pushPending(self: *XPub, a: std.mem.Allocator, data: []u8, metadata: ?*Metadata, flags: u8) error{NoMem}!void {
        self.pending.pushBack(a, .{ .data = data, .metadata = metadata, .flags = flags }) catch {
            a.free(data);
            return error.NoMem;
        };
        if (metadata) |md| md.addRef();
    }

    pub fn xwriteActivated(self: *XPub, _: *SocketBase, pipe: *Pipe) void {
        self.dist.activated(pipe);
    }

    pub fn xsetsockopt(self: *XPub, _: *SocketBase, option: c_int, optval: []const u8) err.Error!bool {
        switch (option) {
            c.ZMQ_XPUB_VERBOSE => {
                self.verbose_subs = try nonNegativeBool(optval);
                self.verbose_unsubs = false;
            },
            c.ZMQ_XPUB_VERBOSER => {
                self.verbose_subs = try nonNegativeBool(optval);
                self.verbose_unsubs = self.verbose_subs;
            },
            c.ZMQ_XPUB_MANUAL_LAST_VALUE => {
                self.manual = try nonNegativeBool(optval);
                self.send_last_pipe = self.manual;
            },
            c.ZMQ_XPUB_NODROP => self.lossy = !try nonNegativeBool(optval),
            c.ZMQ_XPUB_MANUAL => self.manual = try nonNegativeBool(optval),
            c.ZMQ_ONLY_FIRST_SUBSCRIBE => self.only_first_subscribe = try nonNegativeBool(optval),
            c.ZMQ_SUBSCRIBE => {
                if (!self.manual) return false;
                if (self.last_pipe) |p| _ = try self.subscriptions.add(optval, p);
            },
            c.ZMQ_UNSUBSCRIBE => {
                if (!self.manual) return false;
                if (self.last_pipe) |p| _ = self.subscriptions.rm(optval, p);
            },
            c.ZMQ_XPUB_WELCOME_MSG => {
                self.welcome_msg.close() catch unreachable;
                if (optval.len > 0) try self.welcome_msg.initBuffer(optval) else self.welcome_msg.init();
            },
            else => return false,
        }
        return true;
    }

    pub fn xgetsockopt(self: *XPub, _: *SocketBase, option: c_int, optval: []u8, optvallen: *usize) err.Error!bool {
        if (option != c.ZMQ_TOPICS_COUNT) return false;
        try options_.putValue(c_int, optval, optvallen, @intCast(self.subscriptions.numPrefixes()));
        return true;
    }

    pub fn xpipeTerminated(self: *XPub, s: *SocketBase, pipe: *Pipe) void {
        const ctx: UnsubCtx = .{ .xpub = self, .s = s };
        if (self.manual) {
            // Report the pipe's manual subscriptions as unsubscriptions, and
            // drop it from the real trie without reporting anything more.
            // rmAll fails before removing anything; a pipe left in the trie
            // would dangle, so out of memory here is fatal (as in libzmq).
            self.manual_subscriptions.rmAll(pipe, ctx, sendUnsubscription, false) catch @panic("out of memory");
            self.subscriptions.rmAll(pipe, ctx, ignoreUnsubscription, false) catch @panic("out of memory");
            if (self.last_pipe == pipe) self.last_pipe = null;
        } else {
            // Topics nobody wants any more go upstream as unsubscriptions.
            self.subscriptions.rmAll(pipe, ctx, sendUnsubscription, !self.verbose_unsubs) catch @panic("out of memory");
        }
        self.dist.pipeTerminated(pipe);
    }

    const UnsubCtx = struct { xpub: *XPub, s: *SocketBase };

    fn sendUnsubscription(ctx: UnsubCtx, topic: []const u8) void {
        const self = ctx.xpub;
        if (ctx.s.own.options.type == c.ZMQ_PUB) return;
        const a = ctx.s.own.object.ctx.allocator;
        // Out of memory, the notification is lost (libzmq would abort).
        const data = a.alloc(u8, topic.len + 1) catch return;
        data[0] = 0;
        @memcpy(data[1..], topic);
        self.pushPending(a, data, null, 0) catch return;
        if (self.manual) {
            self.last_pipe = null;
            self.pending_pipes.pushBack(a, null) catch {};
        }
    }

    fn ignoreUnsubscription(_: UnsubCtx, _: []const u8) void {}

    fn markAsMatching(self: *XPub, pipe: *Pipe) void {
        self.dist.match(pipe);
    }

    fn markLastPipeAsMatching(self: *XPub, pipe: *Pipe) void {
        if (self.last_pipe == pipe) self.dist.match(pipe);
    }

    pub fn xsend(self: *XPub, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        const msg_more = msg.hasMore();
        // The first part of a message decides who gets all of its parts.
        if (!self.more_send) {
            // Nothing from a previous failed attempt stays matched.
            self.dist.unmatch();
            if (self.manual and self.last_pipe != null and self.send_last_pipe) {
                self.subscriptions.match(msg.slice(), self, markLastPipeAsMatching);
                self.last_pipe = null;
            } else {
                self.subscriptions.match(msg.slice(), self, markAsMatching);
            }
            if (s.own.options.invert_matching) self.dist.reverseMatch();
        }

        if (!self.lossy and !self.dist.checkHwm()) return error.Again;
        self.dist.sendToMatching(msg);
        if (!msg_more) self.dist.unmatch();
        self.more_send = msg_more;
    }

    pub fn xhasOut(self: *XPub, _: *SocketBase) bool {
        return self.dist.hasOut();
    }

    pub fn xrecv(self: *XPub, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        const p = self.pending.popFront() orelse return error.Again;
        const a = s.own.object.ctx.allocator;
        defer freePending(a, p);

        // Reading a subscription in manual mode selects its pipe for
        // ZMQ_SUBSCRIBE / ZMQ_UNSUBSCRIBE.
        if (self.manual) {
            if (self.pending_pipes.popFront()) |pipe| {
                self.last_pipe = pipe;
                // A pipe the distributor no longer knows has terminated.
                if (pipe) |live| if (!self.dist.hasPipe(live)) {
                    self.last_pipe = null;
                };
            }
        }

        msg.close() catch unreachable;
        msg.initBuffer(p.data) catch |e| {
            msg.init();
            return e;
        };
        if (p.metadata) |md| msg.setMetadata(md);
        msg.setFlags(p.flags);
    }

    pub fn xhasIn(self: *XPub, _: *SocketBase) bool {
        return self.pending.len > 0;
    }
};
