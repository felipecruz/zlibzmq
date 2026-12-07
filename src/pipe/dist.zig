// SPDX-License-Identifier: MPL-2.0
//! Outbound distribution to many pipes (libzmq's dist_t), used by PUB/XPUB
//! and XSUB. The pipe list is partitioned into prefixes:
//!
//!   [0, matching)  pipes the current message goes to
//!   [0, active)    pipes that can take messages now
//!   [0, eligible)  pipes that will become active once the current
//!                  multipart message is done (attached or reactivated mid-message)
//!
//! A pipe that hits its HWM drops out of all three until `activated`.
//! Diagrams: src/pipe/README.md.

const std = @import("std");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("pipe.zig").Pipe;
const PipeList = @import("lb_fq.zig").PipeList;

pub const Dist = struct {
    pipes: PipeList = .{},
    matching: usize = 0,
    active: usize = 0,
    eligible: usize = 0,
    /// In the middle of a multipart message.
    more: bool = false,

    pub fn deinit(self: *Dist, allocator: std.mem.Allocator) void {
        std.debug.assert(self.pipes.len() == 0);
        self.pipes.items.deinit(allocator);
    }

    pub fn attach(self: *Dist, allocator: std.mem.Allocator, pipe: *Pipe) error{NoMem}!void {
        self.pipes.items.append(allocator, pipe) catch return error.NoMem;
        const last = self.pipes.len() - 1;
        // Mid-message, a new pipe must not receive the remaining parts.
        if (self.more) {
            self.pipes.swap(self.eligible, last);
            self.eligible += 1;
        } else {
            self.pipes.swap(self.active, last);
            self.active += 1;
            self.eligible += 1;
        }
    }

    pub fn hasPipe(self: *const Dist, pipe: *Pipe) bool {
        return self.pipes.find(pipe) != null;
    }

    /// Marks `pipe` as a recipient of the current message.
    pub fn match(self: *Dist, pipe: *Pipe) void {
        const i = self.pipes.index(pipe);
        if (i < self.matching or i >= self.eligible) return;
        self.pipes.swap(i, self.matching);
        self.matching += 1;
    }

    /// Swaps matching and non-matching eligible pipes (ZMQ_INVERT_MATCHING).
    pub fn reverseMatch(self: *Dist) void {
        const prev_matching = self.matching;
        self.unmatch();
        var i = prev_matching;
        while (i < self.eligible) : (i += 1) {
            self.pipes.swap(i, self.matching);
            self.matching += 1;
        }
    }

    pub fn unmatch(self: *Dist) void {
        self.matching = 0;
    }

    pub fn pipeTerminated(self: *Dist, pipe: *Pipe) void {
        if (self.pipes.index(pipe) < self.matching) {
            self.pipes.swap(self.pipes.index(pipe), self.matching - 1);
            self.matching -= 1;
        }
        if (self.pipes.index(pipe) < self.active) {
            self.pipes.swap(self.pipes.index(pipe), self.active - 1);
            self.active -= 1;
        }
        if (self.pipes.index(pipe) < self.eligible) {
            self.pipes.swap(self.pipes.index(pipe), self.eligible - 1);
            self.eligible -= 1;
        }
        self.pipes.erase(pipe);
    }

    pub fn activated(self: *Dist, pipe: *Pipe) void {
        // Passive -> eligible.
        if (self.eligible < self.pipes.len()) {
            self.pipes.swap(self.pipes.index(pipe), self.eligible);
            self.eligible += 1;
        }
        // Eligible -> active, unless a multipart message is under way.
        if (!self.more and self.active < self.pipes.len()) {
            self.pipes.swap(self.eligible - 1, self.active);
            self.active += 1;
        }
    }

    pub fn sendToAll(self: *Dist, msg: *Msg) void {
        self.matching = self.active;
        self.sendToMatching(msg);
    }

    /// Sends to the matching pipes; pipes that are full drop the message.
    /// Never fails. On return `msg` is empty.
    pub fn sendToMatching(self: *Dist, msg: *Msg) void {
        const msg_more = msg.hasMore();
        self.distribute(msg);
        // Once a multipart message is complete, pipes that became eligible
        // during it become active.
        if (!msg_more) self.active = self.eligible;
        self.more = msg_more;
    }

    fn distribute(self: *Dist, msg: *Msg) void {
        if (self.matching == 0) {
            msg.close() catch unreachable;
            msg.init();
            return;
        }

        // Small messages are copied by value into each pipe.
        if (msg.isVsm()) {
            var i: usize = 0;
            while (i < self.matching) {
                // On failure the pipe is swapped out of [0, matching): retry the same index.
                if (self.write(self.pipes.at(i), msg)) i += 1;
            }
            msg.init();
            return;
        }

        // Large messages share one buffer: take a reference per extra pipe.
        msg.addRefs(@intCast(self.matching - 1));
        var failed: u32 = 0;
        var i: usize = 0;
        while (i < self.matching) {
            if (self.write(self.pipes.at(i), msg)) i += 1 else failed += 1;
        }
        if (failed > 0) _ = msg.rmRefs(failed);
        // All references were handed out: detach without closing.
        msg.init();
    }

    pub fn hasOut(_: *const Dist) bool {
        return true;
    }

    fn write(self: *Dist, pipe: *Pipe, msg: *Msg) bool {
        if (!pipe.write(msg)) {
            self.pipes.swap(self.pipes.index(pipe), self.matching - 1);
            self.matching -= 1;
            self.pipes.swap(self.pipes.index(pipe), self.active - 1);
            self.active -= 1;
            self.pipes.swap(self.active, self.eligible - 1);
            self.eligible -= 1;
            return false;
        }
        if (!msg.hasMore()) pipe.flush();
        return true;
    }

    /// True if every matching pipe is below its HWM (ZMQ_XPUB_NODROP).
    pub fn checkHwm(self: *const Dist) bool {
        for (self.pipes.items.items[0..self.matching]) |p| {
            if (!p.checkHwm()) return false;
        }
        return true;
    }
};
