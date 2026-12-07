// SPDX-License-Identifier: MPL-2.0
//! Outbound load balancing (LB) and inbound fair queueing (FQ) over a set
//! of pipes. Pipes [0, active) are usable; inactive ones are swapped to the
//! tail and swapped back when their peer reactivates them.
//! Diagrams: src/pipe/README.md.

const std = @import("std");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("pipe.zig").Pipe;

/// libzmq's array_t: a pipe list whose order encodes state (active,
/// eligible, matching, ...) as prefixes. Also used by `Dist`.
pub const PipeList = struct {
    items: std.ArrayList(*Pipe) = .empty,

    pub fn index(self: *const PipeList, pipe: *Pipe) usize {
        return self.find(pipe).?;
    }

    pub fn find(self: *const PipeList, pipe: *Pipe) ?usize {
        return std.mem.indexOfScalar(*Pipe, self.items.items, pipe);
    }

    pub fn at(self: *const PipeList, i: usize) *Pipe {
        return self.items.items[i];
    }

    pub fn swap(self: *PipeList, a: usize, b: usize) void {
        std.mem.swap(*Pipe, &self.items.items[a], &self.items.items[b]);
    }

    pub fn erase(self: *PipeList, pipe: *Pipe) void {
        // Order of the tail does not matter beyond the active boundary, which
        // the callers have already adjusted.
        _ = self.items.orderedRemove(self.index(pipe));
    }

    pub fn len(self: *const PipeList) usize {
        return self.items.items.len;
    }
};

pub const LoadBalancer = struct {
    pipes: PipeList = .{},
    active: usize = 0,
    current: usize = 0,
    /// In the middle of a multipart message.
    more: bool = false,
    /// Discarding the rest of a multipart message whose pipe went away.
    dropping: bool = false,

    pub fn deinit(self: *LoadBalancer, allocator: std.mem.Allocator) void {
        std.debug.assert(self.pipes.len() == 0);
        self.pipes.items.deinit(allocator);
    }

    pub fn attach(self: *LoadBalancer, allocator: std.mem.Allocator, pipe: *Pipe) error{NoMem}!void {
        self.pipes.items.append(allocator, pipe) catch return error.NoMem;
        self.activated(pipe);
    }

    pub fn pipeTerminated(self: *LoadBalancer, pipe: *Pipe) void {
        const i = self.pipes.index(pipe);
        // Drop the rest of a multipart message being sent to this pipe.
        if (i == self.current and self.more) self.dropping = true;
        if (i < self.active) {
            self.active -= 1;
            self.pipes.swap(i, self.active);
            if (self.current == self.active) self.current = 0;
        }
        self.pipes.erase(pipe);
    }

    pub fn activated(self: *LoadBalancer, pipe: *Pipe) void {
        self.pipes.swap(self.pipes.index(pipe), self.active);
        self.active += 1;
    }

    pub const SendError = error{
        /// No pipe can accept the message.
        Again,
        /// A multipart message was interrupted: the caller should discard
        /// the message and report success (libzmq returns -2).
        Dropped,
    };

    /// Sends `msg`, returning the pipe it went to. On success `msg` is
    /// reset to an empty message.
    pub fn sendPipe(self: *LoadBalancer, msg: *Msg) SendError!?*Pipe {
        if (self.dropping) {
            self.more = msg.hasMore();
            self.dropping = self.more;
            msg.close() catch unreachable;
            msg.init();
            return null;
        }

        while (self.active > 0) {
            const pipe = self.pipes.items.items[self.current];
            if (pipe.write(msg)) break;

            // Failing in the middle of a multipart message: the rest is dropped.
            if (self.more) {
                pipe.rollback();
                self.dropping = msg.hasMore();
                self.more = false;
                return error.Dropped;
            }
            self.active -= 1;
            if (self.current < self.active) {
                self.pipes.swap(self.current, self.active);
            } else {
                self.current = 0;
            }
        }
        if (self.active == 0) return error.Again;

        const pipe = self.pipes.items.items[self.current];
        self.more = msg.hasMore();
        if (!self.more) {
            pipe.flush();
            self.current += 1;
            if (self.current >= self.active) self.current = 0;
        }
        msg.init();
        return pipe;
    }

    pub fn hasOut(self: *LoadBalancer) bool {
        if (self.more) return true;
        while (self.active > 0) {
            if (self.pipes.items.items[self.current].checkWrite()) return true;
            self.active -= 1;
            self.pipes.swap(self.current, self.active);
            if (self.current == self.active) self.current = 0;
        }
        return false;
    }
};

pub const FairQueue = struct {
    pipes: PipeList = .{},
    active: usize = 0,
    current: usize = 0,
    more: bool = false,

    pub fn deinit(self: *FairQueue, allocator: std.mem.Allocator) void {
        std.debug.assert(self.pipes.len() == 0);
        self.pipes.items.deinit(allocator);
    }

    pub fn attach(self: *FairQueue, allocator: std.mem.Allocator, pipe: *Pipe) error{NoMem}!void {
        self.pipes.items.append(allocator, pipe) catch return error.NoMem;
        self.pipes.swap(self.active, self.pipes.len() - 1);
        self.active += 1;
    }

    pub fn pipeTerminated(self: *FairQueue, pipe: *Pipe) void {
        const i = self.pipes.index(pipe);
        if (i < self.active) {
            self.active -= 1;
            self.pipes.swap(i, self.active);
            if (self.current == self.active) self.current = 0;
        }
        self.pipes.erase(pipe);
    }

    pub fn activated(self: *FairQueue, pipe: *Pipe) void {
        self.pipes.swap(self.pipes.index(pipe), self.active);
        self.active += 1;
    }

    /// Receives into `msg` (closing its previous content), returning the
    /// pipe it came from, or error.Again (with `msg` empty).
    pub fn recvPipe(self: *FairQueue, msg: *Msg) error{Again}!*Pipe {
        msg.close() catch unreachable;

        while (self.active > 0) {
            const pipe = self.pipes.items.items[self.current];
            if (pipe.read(msg)) {
                self.more = msg.hasMore();
                if (!self.more) self.current = (self.current + 1) % self.active;
                return pipe;
            }
            // A pipe never runs dry in the middle of a multipart message.
            std.debug.assert(!self.more);
            self.active -= 1;
            self.pipes.swap(self.current, self.active);
            if (self.current == self.active) self.current = 0;
        }
        msg.init();
        return error.Again;
    }

    pub fn hasIn(self: *FairQueue) bool {
        if (self.more) return true;
        while (self.active > 0) {
            if (self.pipes.items.items[self.current].checkRead()) return true;
            self.active -= 1;
            self.pipes.swap(self.current, self.active);
            if (self.current == self.active) self.current = 0;
        }
        return false;
    }
};
