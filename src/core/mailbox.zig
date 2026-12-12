// SPDX-License-Identifier: MPL-2.0
//! Command mailboxes.
//!
//! `Mailbox(T)`: many writers, one reader that waits on a pollable fd (used by
//! io threads, the reaper and non-thread-safe sockets). Writers serialise on a
//! mutex; the reader is lock-free and is woken through a Signaler only when
//! it went to sleep.
//!
//! `SafeMailbox(T)`: many writers, any reader thread, waiting on a condition
//! variable instead of an fd (used by thread-safe sockets, which signal
//! external pollers through registered signalers).
//! Diagrams: src/core/README.md.

const std = @import("std");
const err = @import("err.zig");
const YPipe = @import("ypipe.zig").YPipe;
const Signaler = @import("signaler.zig");
const sync = @import("../os/sync.zig");

/// Granularity of the command pipe (commands per chunk).
const command_pipe_granularity = 16;

pub fn Mailbox(comptime T: type) type {
    return struct {
        const Self = @This();

        cpipe: YPipe(T, command_pipe_granularity),
        signaler: Signaler,
        /// Serialises writers.
        sync: sync.Mutex = .{},
        /// True when the reader is draining the pipe without sleeping.
        active: bool = false,

        /// Self-referential (the pipe), so initialised in place.
        pub fn init(self: *Self, allocator: std.mem.Allocator) err.Error!void {
            self.* = .{ .cpipe = undefined, .signaler = try Signaler.init() };
            errdefer self.signaler.deinit();
            try self.cpipe.init(allocator);
            // Put the reader to sleep so the first write signals it.
            std.debug.assert(!self.cpipe.checkRead());
        }

        pub fn deinit(self: *Self) void {
            // Writers may still hold the lock briefly after signalling.
            self.sync.lock();
            self.sync.unlock();
            self.cpipe.deinit();
            self.signaler.deinit();
            self.sync.deinit();
        }

        pub fn getFd(self: *const Self) c_int {
            return self.signaler.getFd();
        }

        pub fn send(self: *Self, cmd: T) err.Error!void {
            self.sync.lock();
            self.cpipe.write(cmd, false) catch |e| {
                self.sync.unlock();
                return e;
            };
            const reader_awake = self.cpipe.flush();
            self.sync.unlock();
            if (!reader_awake) self.signaler.send();
        }

        /// Receives a command, waiting up to `timeout_ms` (-1 = forever).
        /// Errors: Again (timeout / nothing available), Intr.
        pub fn recv(self: *Self, timeout_ms: c_int) err.Error!T {
            if (self.active) {
                if (self.cpipe.read()) |cmd| return cmd;
                // Pipe drained; go back to waiting on the signaler.
                self.active = false;
            }
            try self.signaler.wait(timeout_ms);
            self.signaler.recv();
            self.active = true;
            return self.cpipe.read() orelse unreachable;
        }
    };
}

pub fn SafeMailbox(comptime T: type) type {
    return struct {
        const Self = @This();

        cpipe: YPipe(T, command_pipe_granularity),
        /// The owning socket's lock, held by the reader; released while it
        /// waits for a command.
        socket_sync: *sync.Mutex,
        /// Guards the pipe, `cond_var` and `signalers`. Innermost: nothing
        /// else is locked while it is held, so a sender holding its own
        /// socket's lock never needs ours (libzmq takes the receiving
        /// socket's lock here, which can deadlock two sockets commanding
        /// each other).
        mutex: sync.Mutex = .{},
        cond_var: sync.Condition = .{},
        /// Signalers of external pollers waiting on this socket.
        signalers: std.ArrayList(*Signaler) = .empty,
        allocator: std.mem.Allocator,

        pub fn init(self: *Self, allocator: std.mem.Allocator, socket_sync: *sync.Mutex) err.Error!void {
            self.* = .{ .cpipe = undefined, .socket_sync = socket_sync, .allocator = allocator };
            try self.cpipe.init(allocator);
            std.debug.assert(!self.cpipe.checkRead());
        }

        pub fn deinit(self: *Self) void {
            self.cpipe.deinit();
            self.cond_var.deinit();
            self.mutex.deinit();
            self.signalers.deinit(self.allocator);
        }

        pub fn addSignaler(self: *Self, signaler: *Signaler) error{NoMem}!void {
            self.mutex.lock();
            defer self.mutex.unlock();
            self.signalers.append(self.allocator, signaler) catch return error.NoMem;
        }

        pub fn removeSignaler(self: *Self, signaler: *Signaler) void {
            self.mutex.lock();
            defer self.mutex.unlock();
            for (self.signalers.items, 0..) |s, i| {
                if (s == signaler) {
                    _ = self.signalers.swapRemove(i);
                    return;
                }
            }
        }

        pub fn clearSignalers(self: *Self) void {
            self.mutex.lock();
            defer self.mutex.unlock();
            self.signalers.clearRetainingCapacity();
        }

        pub fn send(self: *Self, cmd: T) err.Error!void {
            self.mutex.lock();
            defer self.mutex.unlock();
            try self.cpipe.write(cmd, false);
            const reader_awake = self.cpipe.flush();
            if (!reader_awake) {
                self.cond_var.broadcast();
                for (self.signalers.items) |s| s.send();
            }
        }

        /// Caller must hold `socket_sync` (once); it is released while
        /// waiting, so other threads can use the socket meanwhile.
        pub fn recv(self: *Self, timeout_ms: c_int) err.Error!T {
            self.mutex.lock();
            if (self.cpipe.read()) |cmd| {
                self.mutex.unlock();
                return cmd;
            }
            if (timeout_ms == 0) {
                // Let other threads (e.g. a sender) make progress.
                self.mutex.unlock();
                self.socket_sync.unlock();
                self.socket_sync.lock();
                self.mutex.lock();
            } else {
                // Release the socket while waiting; the empty read above
                // and the wait are atomic with respect to senders.
                self.socket_sync.unlock();
                const woken = self.cond_var.timedWait(&self.mutex, timeout_ms);
                self.mutex.unlock();
                // Never take the socket lock while holding ours.
                self.socket_sync.lock();
                if (!woken) return error.Again;
                self.mutex.lock();
            }
            defer self.mutex.unlock();
            return self.cpipe.read() orelse error.Again;
        }
    };
}

test "mailbox send recv across threads" {
    var mb: Mailbox(u32) = undefined;
    try mb.init(std.heap.c_allocator);
    defer mb.deinit();

    try std.testing.expectError(error.Again, mb.recv(0));

    const count = 10_000;
    const Writer = struct {
        fn run(m: *Mailbox(u32), base: u32) void {
            var i: u32 = 0;
            while (i < count) : (i += 1) m.send(base + i) catch unreachable;
        }
    };
    const t1 = try std.Thread.spawn(.{}, Writer.run, .{ &mb, 0 });
    const t2 = try std.Thread.spawn(.{}, Writer.run, .{ &mb, 1_000_000 });

    var next = [2]u32{ 0, 1_000_000 };
    var received: usize = 0;
    while (received < 2 * count) : (received += 1) {
        const v = try mb.recv(-1);
        const lane: usize = @intFromBool(v >= 1_000_000);
        // Per-writer FIFO order is preserved.
        try std.testing.expectEqual(next[lane], v);
        next[lane] += 1;
    }
    t1.join();
    t2.join();
    try std.testing.expectError(error.Again, mb.recv(0));
}

test "safe mailbox" {
    var mutex: sync.Mutex = .{};
    var mb: SafeMailbox(u32) = undefined;
    try mb.init(std.testing.allocator, &mutex);
    defer mb.deinit();

    mutex.lock();
    try std.testing.expectError(error.Again, mb.recv(0));
    mutex.unlock();

    try mb.send(7);
    mutex.lock();
    try std.testing.expectEqual(@as(u32, 7), try mb.recv(10));
    mutex.unlock();
}
