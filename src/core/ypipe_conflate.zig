// SPDX-License-Identifier: MPL-2.0
//! Pipe for ZMQ_CONFLATE: holds only the most recent message.
//! Same interface as YPipe(Msg, N) so `pipe` can use either.
//!
//! The writer stores into a back buffer and, if the reader is not touching
//! the front buffer, moves it to the front. Unlike YPipe this needs a mutex,
//! but conflating pipes are not on the throughput path.

const std = @import("std");
const Msg = @import("msg.zig").Msg;
const sync = @import("../os/sync.zig");

const YPipeConflate = @This();

back: Msg,
front: Msg,
has_msg: bool = false,
mutex: sync.Mutex = .{},
reader_awake: bool = false,

pub fn init(self: *YPipeConflate) void {
    self.* = .{ .back = .empty(), .front = .empty() };
}

pub fn deinit(self: *YPipeConflate) void {
    self.back.close() catch {};
    self.front.close() catch {};
    self.mutex.deinit();
}

/// Takes ownership of `value`. `incomplete` is ignored: conflation only
/// supports single-part messages.
pub fn write(self: *YPipeConflate, value: Msg, incomplete: bool) error{}!void {
    _ = incomplete;
    std.debug.assert(value.check());
    // Drop whatever the back buffer held; the newest message wins.
    self.back.close() catch unreachable;
    self.back = value;
    if (self.mutex.tryLock()) {
        defer self.mutex.unlock();
        self.front.move(&self.back) catch unreachable;
        self.has_msg = true;
    }
}

pub fn unwrite(self: *YPipeConflate) ?Msg {
    _ = self;
    return null;
}

pub fn flush(self: *YPipeConflate) bool {
    return self.reader_awake;
}

pub fn checkRead(self: *YPipeConflate) bool {
    self.mutex.lock();
    const res = self.has_msg;
    self.mutex.unlock();
    if (!res) self.reader_awake = false;
    return res;
}

pub fn read(self: *YPipeConflate) ?Msg {
    if (!self.checkRead()) return null;
    self.mutex.lock();
    defer self.mutex.unlock();
    if (!self.has_msg) return null;
    const value = self.front;
    self.front = .empty(); // ownership moved to the caller
    self.has_msg = false;
    return value;
}

pub fn probe(self: *YPipeConflate, func: *const fn (*const Msg) bool) bool {
    self.mutex.lock();
    defer self.mutex.unlock();
    return func(&self.front);
}

test "keeps only the latest message" {
    var p: YPipeConflate = undefined;
    p.init();
    defer p.deinit();

    try std.testing.expect(p.read() == null);
    for ([_][]const u8{ "one", "two", "three" }) |s| {
        var m: Msg = undefined;
        try m.initBuffer(s);
        try p.write(m, false);
    }
    var got = p.read().?;
    defer got.close() catch {};
    try std.testing.expectEqualStrings("three", got.slice());
    try std.testing.expect(p.read() == null);
}
