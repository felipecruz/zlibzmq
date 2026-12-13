// SPDX-License-Identifier: MPL-2.0
//! ZMQ_RADIO (draft, thread-safe): sends each message to the peers that
//! joined its group. Joins and leaves arrive from DISH peers as JOIN/LEAVE
//! messages (the radio session turns ZMTP commands into those). Pipes of
//! UDP engines get every message. Port of libzmq's radio.cpp.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const Dist = @import("../pipe/dist.zig").Dist;
const SocketBase = @import("socket_base.zig").SocketBase;
const nonNegativeBool = @import("xsub.zig").nonNegativeBool;

/// One (group, pipe) pair of libzmq's subscriptions multimap.
const Subscription = struct {
    /// Owned.
    group: []u8,
    pipe: *Pipe,
};

pub const Radio = struct {
    pub const thread_safe = true;

    subscriptions: std.ArrayList(Subscription) = .empty,
    /// Pipes that subscribe to everything (UDP engines).
    udp_pipes: std.ArrayList(*Pipe) = .empty,
    dist: Dist = .{},
    /// Drop messages for peers at their HWM (false: ZMQ_XPUB_NODROP).
    lossy: bool = true,

    pub fn deinit(self: *Radio, allocator: std.mem.Allocator) void {
        for (self.subscriptions.items) |s| allocator.free(s.group);
        self.subscriptions.deinit(allocator);
        self.udp_pipes.deinit(allocator);
        self.dist.deinit(allocator);
    }

    pub fn xsetsockopt(self: *Radio, _: *SocketBase, option: c_int, optval: []const u8) err.Error!bool {
        if (option != c.ZMQ_XPUB_NODROP) return false;
        self.lossy = !try nonNegativeBool(optval);
        return true;
    }

    pub fn xattachPipe(self: *Radio, s: *SocketBase, pipe: *Pipe, subscribe_to_all: bool, _: bool) error{NoMem}!void {
        const a = s.own.object.ctx.allocator;
        // Don't delay pipe termination: no one receives the delimiter.
        pipe.setNoDelay();
        try self.dist.attach(a, pipe);
        if (subscribe_to_all) {
            self.udp_pipes.append(a, pipe) catch return error.NoMem;
        } else {
            // The pipe is active when attached: read its joins, if any.
            self.xreadActivated(s, pipe);
        }
    }

    pub fn xreadActivated(self: *Radio, s: *SocketBase, pipe: *Pipe) void {
        const a = s.own.object.ctx.allocator;
        var msg: Msg = .empty();
        while (pipe.read(&msg)) {
            defer msg.close() catch unreachable;
            const group = std.mem.span(msg.groupName());
            if (msg.isJoin()) {
                // Out of memory: the peer misses the group, as if the join
                // had been lost.
                const owned = a.dupe(u8, group) catch continue;
                self.subscriptions.append(a, .{ .group = owned, .pipe = pipe }) catch a.free(owned);
            } else if (msg.isLeave()) {
                for (self.subscriptions.items, 0..) |sub, i| {
                    if (sub.pipe == pipe and std.mem.eql(u8, sub.group, group)) {
                        a.free(sub.group);
                        _ = self.subscriptions.orderedRemove(i);
                        break;
                    }
                }
            }
        }
    }

    pub fn xwriteActivated(self: *Radio, _: *SocketBase, pipe: *Pipe) void {
        self.dist.activated(pipe);
    }

    pub fn xpipeTerminated(self: *Radio, s: *SocketBase, pipe: *Pipe) void {
        const a = s.own.object.ctx.allocator;
        var i: usize = 0;
        while (i < self.subscriptions.items.len) {
            const sub = self.subscriptions.items[i];
            if (sub.pipe == pipe) {
                a.free(sub.group);
                _ = self.subscriptions.orderedRemove(i);
            } else i += 1;
        }
        if (std.mem.indexOfScalar(*Pipe, self.udp_pipes.items, pipe)) |j| _ = self.udp_pipes.orderedRemove(j);
        self.dist.pipeTerminated(pipe);
    }

    pub fn xsend(self: *Radio, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        // No multipart messages.
        if (msg.hasMore()) return error.Inval;

        self.dist.unmatch();
        const group = std.mem.span(msg.groupName());
        for (self.subscriptions.items) |sub| {
            if (std.mem.eql(u8, sub.group, group)) self.dist.match(sub.pipe);
        }
        for (self.udp_pipes.items) |p| self.dist.match(p);

        if (!self.lossy and !self.dist.checkHwm()) return error.Again;
        self.dist.sendToMatching(msg);
    }

    pub fn xrecv(_: *Radio, _: *SocketBase, _: *Msg) SocketBase.XError!void {
        return error.NotSup;
    }

    pub fn xhasIn(_: *Radio, _: *SocketBase) bool {
        return false;
    }

    pub fn xhasOut(self: *Radio, _: *SocketBase) bool {
        return self.dist.hasOut();
    }
};
