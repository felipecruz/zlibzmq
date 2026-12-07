// SPDX-License-Identifier: MPL-2.0
//! Efficient queue of T allocated in chunks of N elements, used by ypipe.
//! Single producer (back) / single consumer (front); the only state the two
//! threads share is the spare chunk, swapped atomically.
//!
//! push/pop do not construct or destroy T. `back()` after `push()` returns the
//! slot to be filled; `front()` the next slot to be read.

const std = @import("std");

pub fn YQueue(comptime T: type, comptime N: usize) type {
    return struct {
        const Self = @This();

        const Chunk = struct {
            values: [N]T,
            prev: ?*Chunk,
            next: ?*Chunk,
        };

        allocator: std.mem.Allocator,
        begin_chunk: *Chunk,
        begin_pos: usize = 0,
        back_chunk: ?*Chunk = null,
        back_pos: usize = 0,
        end_chunk: *Chunk,
        end_pos: usize = 0,
        /// Most recently freed chunk, kept to avoid allocator round trips.
        spare_chunk: std.atomic.Value(?*Chunk) = .init(null),

        pub fn init(allocator: std.mem.Allocator) error{NoMem}!Self {
            const chunk = try allocChunk(allocator);
            return .{ .allocator = allocator, .begin_chunk = chunk, .end_chunk = chunk };
        }

        pub fn deinit(self: *Self) void {
            while (true) {
                if (self.begin_chunk == self.end_chunk) {
                    self.allocator.destroy(self.begin_chunk);
                    break;
                }
                const old = self.begin_chunk;
                self.begin_chunk = old.next.?;
                self.allocator.destroy(old);
            }
            if (self.spare_chunk.swap(null, .acq_rel)) |sc| self.allocator.destroy(sc);
        }

        pub fn front(self: *Self) *T {
            return &self.begin_chunk.values[self.begin_pos];
        }

        pub fn back(self: *Self) *T {
            return &self.back_chunk.?.values[self.back_pos];
        }

        /// Adds an element to the back of the queue.
        pub fn push(self: *Self) error{NoMem}!void {
            self.back_chunk = self.end_chunk;
            self.back_pos = self.end_pos;

            self.end_pos += 1;
            if (self.end_pos != N) return;

            const next = self.spare_chunk.swap(null, .acq_rel) orelse try allocChunk(self.allocator);
            self.end_chunk.next = next;
            next.prev = self.end_chunk;
            self.end_chunk = next;
            self.end_pos = 0;
        }

        /// Removes the element at the back of the queue. The caller is
        /// responsible for destroying the element. Must not be called on an
        /// empty queue or concurrently with the reader touching that element.
        pub fn unpush(self: *Self) void {
            if (self.back_pos > 0) {
                self.back_pos -= 1;
            } else {
                self.back_pos = N - 1;
                self.back_chunk = self.back_chunk.?.prev;
            }

            if (self.end_pos > 0) {
                self.end_pos -= 1;
            } else {
                self.end_pos = N - 1;
                self.end_chunk = self.end_chunk.prev.?;
                self.allocator.destroy(self.end_chunk.next.?);
                self.end_chunk.next = null;
            }
        }

        /// Removes the element at the front of the queue.
        pub fn pop(self: *Self) void {
            self.begin_pos += 1;
            if (self.begin_pos != N) return;

            const old = self.begin_chunk;
            self.begin_chunk = old.next.?;
            self.begin_chunk.prev = null;
            self.begin_pos = 0;

            // Keep the freed chunk as the spare; free the previous spare.
            if (self.spare_chunk.swap(old, .acq_rel)) |cs| self.allocator.destroy(cs);
        }

        fn allocChunk(allocator: std.mem.Allocator) error{NoMem}!*Chunk {
            const chunk = allocator.create(Chunk) catch return error.NoMem;
            chunk.prev = null;
            chunk.next = null;
            return chunk;
        }
    };
}

test "push pop across chunks" {
    var q = try YQueue(u32, 4).init(std.testing.allocator);
    defer q.deinit();
    for (0..10) |i| {
        try q.push();
        q.back().* = @intCast(i);
    }
    for (0..10) |i| {
        try std.testing.expectEqual(@as(u32, @intCast(i)), q.front().*);
        q.pop();
    }
}

test "unpush" {
    var q = try YQueue(u32, 2).init(std.testing.allocator);
    defer q.deinit();
    for (0..5) |i| {
        try q.push();
        q.back().* = @intCast(i);
    }
    q.unpush();
    q.unpush();
    try std.testing.expectEqual(@as(u32, 2), q.back().*);
}
