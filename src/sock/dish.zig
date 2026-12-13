// SPDX-License-Identifier: MPL-2.0
//! ZMQ_DISH (draft, thread-safe): receives the messages of the groups it
//! joined (zmq_join/zmq_leave). Joins go to every RADIO peer as JOIN/LEAVE
//! messages, and again on hiccups and new connections; messages of other
//! groups are dropped on receipt. Port of libzmq's dish.cpp.

const std = @import("std");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const group_max_length = @import("../core/msg.zig").group_max_length;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const Dist = @import("../pipe/dist.zig").Dist;
const lb_fq = @import("../pipe/lb_fq.zig");
const Options = @import("options.zig").Options;
const SocketBase = @import("socket_base.zig").SocketBase;

pub const Dish = struct {
    pub const thread_safe = true;

    /// Joined groups (owned keys).
    subscriptions: std.StringHashMapUnmanaged(void) = .empty,
    fq: lb_fq.FairQueue = .{},
    dist: Dist = .{},
    /// A matching message xhasIn already took off the pipes.
    message: Msg = .empty(),
    has_message: bool = false,

    pub fn initOptions(_: *Dish, options: *Options) void {
        // Closing the socket doesn't wait for pending joins to be sent.
        options.linger.store(0, .release);
    }

    pub fn deinit(self: *Dish, allocator: std.mem.Allocator) void {
        self.message.close() catch unreachable;
        var it = self.subscriptions.keyIterator();
        while (it.next()) |k| allocator.free(k.*);
        self.subscriptions.deinit(allocator);
        self.fq.deinit(allocator);
        self.dist.deinit(allocator);
    }

    pub fn xattachPipe(self: *Dish, s: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        const a = s.own.object.ctx.allocator;
        try self.fq.attach(a, pipe);
        try self.dist.attach(a, pipe);
        // Send the joined groups to the new peer.
        self.sendSubscriptions(pipe);
    }

    pub fn xreadActivated(self: *Dish, _: *SocketBase, pipe: *Pipe) void {
        self.fq.activated(pipe);
    }

    pub fn xwriteActivated(self: *Dish, _: *SocketBase, pipe: *Pipe) void {
        self.dist.activated(pipe);
    }

    pub fn xpipeTerminated(self: *Dish, _: *SocketBase, pipe: *Pipe) void {
        self.fq.pipeTerminated(pipe);
        self.dist.pipeTerminated(pipe);
    }

    pub fn xhiccuped(self: *Dish, _: *SocketBase, pipe: *Pipe) void {
        self.sendSubscriptions(pipe);
    }

    pub fn xjoin(self: *Dish, s: *SocketBase, group: []const u8) err.Error!void {
        if (group.len > group_max_length) return error.Inval;
        const a = s.own.object.ctx.allocator;
        // A group can't be joined twice.
        if (self.subscriptions.contains(group)) return error.Inval;
        const owned = a.dupe(u8, group) catch return error.NoMem;
        self.subscriptions.put(a, owned, {}) catch {
            a.free(owned);
            return error.NoMem;
        };
        try self.sendJoinLeave(.join, group);
    }

    pub fn xleave(self: *Dish, s: *SocketBase, group: []const u8) err.Error!void {
        if (group.len > group_max_length) return error.Inval;
        const kv = self.subscriptions.fetchRemove(group) orelse return error.Inval;
        s.own.object.ctx.allocator.free(kv.key);
        try self.sendJoinLeave(.leave, group);
    }

    fn sendJoinLeave(self: *Dish, kind: enum { join, leave }, group: []const u8) err.Error!void {
        var msg: Msg = .empty();
        switch (kind) {
            .join => msg.initJoin(),
            .leave => msg.initLeave(),
        }
        msg.setGroup(group) catch |e| {
            msg.close() catch unreachable;
            return e;
        };
        self.dist.sendToAll(&msg);
    }

    fn sendSubscriptions(self: *Dish, pipe: *Pipe) void {
        var it = self.subscriptions.keyIterator();
        while (it.next()) |k| {
            var msg: Msg = .empty();
            msg.initJoin();
            // Out of memory: the peer misses this group, as if the join
            // had been lost.
            msg.setGroup(k.*) catch {
                msg.close() catch unreachable;
                continue;
            };
            if (!pipe.write(&msg)) msg.close() catch unreachable;
        }
        pipe.flush();
    }

    pub fn xsend(_: *Dish, _: *SocketBase, _: *Msg) SocketBase.XError!void {
        return error.NotSup;
    }

    pub fn xhasOut(_: *Dish, _: *SocketBase) bool {
        // Groups can be joined and left at any time.
        return true;
    }

    pub fn xrecv(self: *Dish, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        // A message xhasIn already found (zmq_poll) comes first.
        if (self.has_message) {
            msg.move(&self.message) catch unreachable;
            self.has_message = false;
            return;
        }
        return self.recvMatching(msg);
    }

    pub fn xhasIn(self: *Dish, _: *SocketBase) bool {
        if (self.has_message) return true;
        self.recvMatching(&self.message) catch return false;
        self.has_message = true;
        return true;
    }

    /// Next message of a joined group; messages of other groups are dropped.
    fn recvMatching(self: *Dish, msg: *Msg) error{Again}!void {
        while (true) {
            _ = try self.fq.recvPipe(msg);
            if (self.subscriptions.contains(std.mem.span(msg.groupName()))) return;
        }
    }
};
