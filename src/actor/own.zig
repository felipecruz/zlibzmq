// SPDX-License-Identifier: MPL-2.0
//! Objects that take part in the ownership tree. Termination is a
//! handshake: an owner sends `term` to each child, children ack with
//! `term_ack`, and an object is destroyed only once all acks arrived and all
//! commands sent to it (counted by seqnums) were processed.
//! Diagrams: src/actor/README.md.

const std = @import("std");
const Object = @import("object.zig").Object;
const Options = @import("../sock/options.zig").Options;
const SocketBase = @import("../sock/socket_base.zig").SocketBase;
const Session = @import("../io/session.zig").Session;
const Listener = @import("../io/listener.zig").Listener;
const Connecter = @import("../io/connecter.zig").Connecter;

pub const Own = struct {
    object: Object,
    options: Options,
    terminating: bool = false,
    /// Commands sent to this object that carry a seqnum...
    sent_seqnum: std.atomic.Value(u64) = .init(0),
    /// ...and how many of them were processed.
    processed_seqnum: u64 = 0,
    owner: ?*Own = null,
    owned: std.ArrayList(*Own) = .empty,
    /// Outstanding acks from children and pipes.
    term_acks: i32 = 0,

    pub fn deinit(self: *Own) void {
        self.owned.deinit(self.object.ctx.allocator);
    }

    pub fn incSeqnum(self: *Own) void {
        _ = self.sent_seqnum.fetchAdd(1, .acq_rel);
    }

    pub fn processSeqnum(self: *Own) void {
        self.processed_seqnum += 1;
        self.checkTermAcks();
    }

    /// Makes `child` (created in another thread) ours and starts it: it is
    /// plugged into its io thread and terminated together with us.
    pub fn launchChild(self: *Own, child: *Own) void {
        child.owner = self;
        self.object.sendPlug(child, true);
        self.object.sendOwn(self, child);
    }

    /// Terminates one of our children ahead of us (zmq_unbind/disconnect).
    pub fn termChild(self: *Own, child: *Own) void {
        self.processTermReq(child);
    }

    pub fn processTermReq(self: *Own, child: *Own) void {
        if (self.terminating) return; // termination is already under way
        const index = std.mem.indexOfScalar(*Own, self.owned.items, child) orelse return;
        _ = self.owned.swapRemove(index);
        self.registerTermAcks(1);
        self.object.sendTerm(child, self.options.linger.load(.acquire));
    }

    pub fn processOwn(self: *Own, child: *Own) void {
        if (self.terminating) {
            self.registerTermAcks(1);
            self.object.sendTerm(child, 0);
            return;
        }
        self.owned.append(self.object.ctx.allocator, child) catch @panic("out of memory");
    }

    /// Asks the owner to terminate this object, or starts termination
    /// directly if there is no owner (sockets).
    pub fn terminate(self: *Own) void {
        if (self.terminating) return;
        if (self.owner) |owner| {
            self.object.sendTermReq(owner, self);
        } else {
            self.processTermDispatch(self.options.linger.load(.acquire));
        }
    }

    pub fn isTerminating(self: *const Own) bool {
        return self.terminating;
    }

    /// Routes `term` to the most derived handler.
    pub fn processTermDispatch(self: *Own, linger: i32) void {
        switch (self.object.kind) {
            .socket => SocketBase.fromOwn(self).processTerm(linger),
            .session => Session.fromOwn(self).processTerm(linger),
            .listener => Listener.fromOwn(self).processTerm(linger),
            .connecter => Connecter.fromOwn(self).processTerm(linger),
            else => self.processTerm(linger),
        }
    }

    /// Base termination: terminate all children, then wait for acks.
    pub fn processTerm(self: *Own, linger: i32) void {
        std.debug.assert(!self.terminating);
        for (self.owned.items) |child| self.object.sendTerm(child, linger);
        self.registerTermAcks(@intCast(self.owned.items.len));
        self.owned.clearRetainingCapacity();
        self.terminating = true;
        self.checkTermAcks();
    }

    pub fn registerTermAcks(self: *Own, count: i32) void {
        self.term_acks += count;
    }

    pub fn unregisterTermAck(self: *Own) void {
        std.debug.assert(self.term_acks > 0);
        self.term_acks -= 1;
        self.checkTermAcks();
    }

    pub fn processTermAck(self: *Own) void {
        self.unregisterTermAck();
    }

    fn checkTermAcks(self: *Own) void {
        if (self.terminating and
            self.processed_seqnum == self.sent_seqnum.load(.acquire) and
            self.term_acks == 0)
        {
            std.debug.assert(self.owned.items.len == 0);
            if (self.owner) |owner| self.object.sendTermAck(owner);
            self.processDestroy();
        }
    }

    fn processDestroy(self: *Own) void {
        switch (self.object.kind) {
            // The socket is freed by the reaper once it notices `destroyed`.
            .socket => SocketBase.fromOwn(self).destroyed = true,
            .session => Session.fromOwn(self).destroy(),
            .listener => Listener.fromOwn(self).destroy(),
            .connecter => Connecter.fromOwn(self).destroy(),
            else => unreachable,
        }
    }
};
