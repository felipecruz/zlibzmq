// SPDX-License-Identifier: MPL-2.0
//! Lock-free single-producer/single-consumer pipe (libzmq's ypipe_t).
//!
//! The writer appends items and periodically `flush`es them; the reader
//! prefetches flushed items in bulk. The only contended word is `c`, which
//! points past the last flushed item, or is null when the reader went to
//! sleep after finding the pipe empty. When `flush` returns false the reader
//! is asleep and the caller must wake it (in libzmq: send an `activate_read`
//! command).
//! Diagrams: src/core/README.md.

const std = @import("std");
const YQueue = @import("yqueue.zig").YQueue;

pub fn YPipe(comptime T: type, comptime N: usize) type {
    return struct {
        const Self = @This();

        /// Front: first prefetched item (reader). Back: last unflushed item (writer).
        queue: YQueue(T, N),
        /// First unflushed item. Writer only.
        w: *T,
        /// First unprefetched item. Reader only.
        r: ?*T,
        /// First item to be flushed in the future. Writer only.
        f: *T,
        /// Single point of contention between writer and reader.
        c: std.atomic.Value(?*T),

        /// The pipe is self-referential, so it is initialised in place.
        pub fn init(self: *Self, allocator: std.mem.Allocator) error{NoMem}!void {
            self.queue = try .init(allocator);
            errdefer self.queue.deinit();
            // Insert the terminator element; all pointers point at it.
            try self.queue.push();
            const terminator = self.queue.back();
            self.w = terminator;
            self.r = terminator;
            self.f = terminator;
            self.c = .init(terminator);
        }

        /// Frees the queue memory. Items still in the pipe are not destroyed.
        pub fn deinit(self: *Self) void {
            self.queue.deinit();
        }

        /// Writes an item without flushing it. An `incomplete` item is
        /// expected to be continued by subsequent writes and is never
        /// flushed on its own (multipart messages are flushed atomically).
        pub fn write(self: *Self, value: T, incomplete: bool) error{NoMem}!void {
            self.queue.back().* = value;
            try self.queue.push();
            if (!incomplete) self.f = self.queue.back();
        }

        /// Pops an incomplete (unflushed) item from the back of the pipe.
        pub fn unwrite(self: *Self) ?T {
            if (self.f == self.queue.back()) return null;
            self.queue.unpush();
            return self.queue.back().*;
        }

        /// Flushes completed items. Returns false if the reader is asleep;
        /// the caller must then wake it before using the pipe again.
        pub fn flush(self: *Self) bool {
            if (self.w == self.f) return true;

            if (self.c.cmpxchgStrong(self.w, self.f, .acq_rel, .acquire) != null) {
                // `c` was null: the reader is asleep, so there is no contention.
                self.c.store(self.f, .release);
                self.w = self.f;
                return false;
            }
            self.w = self.f;
            return true;
        }

        /// Returns true if an item is available for reading.
        pub fn checkRead(self: *Self) bool {
            const front = self.queue.front();
            if (self.r != null and self.r.? != front) return true;

            // Prefetch: take `c`, or set it to null (reader asleep) if
            // nothing new was flushed.
            self.r = self.c.cmpxchgStrong(front, null, .acq_rel, .acquire) orelse front;
            return self.r != null and self.r.? != front;
        }

        pub fn read(self: *Self) ?T {
            if (!self.checkRead()) return null;
            const value = self.queue.front().*;
            self.queue.pop();
            return value;
        }

        /// Applies `func` to the first item. The pipe must not be empty.
        pub fn probe(self: *Self, func: *const fn (*const T) bool) bool {
            std.debug.assert(self.checkRead());
            return func(self.queue.front());
        }
    };
}

test "write flush read" {
    var p: YPipe(u64, 4) = undefined;
    try p.init(std.testing.allocator);
    defer p.deinit();

    try std.testing.expect(p.read() == null); // reader goes to sleep
    try p.write(1, false);
    try std.testing.expect(!p.flush()); // reader was asleep
    try std.testing.expectEqual(@as(?u64, 1), p.read());
    try std.testing.expect(p.read() == null);
}

test "incomplete items are not flushed" {
    var p: YPipe(u64, 4) = undefined;
    try p.init(std.testing.allocator);
    defer p.deinit();

    try p.write(1, true);
    try p.write(2, true);
    _ = p.flush();
    try std.testing.expect(p.read() == null);
    try std.testing.expectEqual(@as(?u64, 2), p.unwrite());
    try p.write(3, false);
    _ = p.flush();
    try std.testing.expectEqual(@as(?u64, 1), p.read());
    try std.testing.expectEqual(@as(?u64, 3), p.read());
}

test "concurrent producer consumer" {
    const P = YPipe(u64, 16);
    var p: P = undefined;
    try p.init(std.heap.c_allocator);
    defer p.deinit();

    const count = 200_000;
    const Producer = struct {
        fn run(pipe: *P) void {
            var i: u64 = 0;
            while (i < count) : (i += 1) {
                pipe.write(i, false) catch unreachable;
                if (i % 7 == 0) _ = pipe.flush();
            }
            _ = pipe.flush();
        }
    };
    const t = try std.Thread.spawn(.{}, Producer.run, .{&p});
    var expected: u64 = 0;
    while (expected < count) {
        if (p.read()) |v| {
            try std.testing.expectEqual(expected, v);
            expected += 1;
        } else {
            std.atomic.spinLoopHint();
        }
    }
    t.join();
}
