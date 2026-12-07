// SPDX-License-Identifier: MPL-2.0
//! Application timers behind zmq_timers_* (libzmq src/timers.cpp). The
//! application drives them: `timeout` says how long to wait, `execute` runs
//! the handlers that are due. Timers repeat until cancelled.

const std = @import("std");
const clock = @import("../core/clock.zig");
const err = @import("../core/err.zig");

/// zmq_timer_fn.
pub const Handler = *const fn (timer_id: c_int, arg: ?*anyopaque) callconv(.c) void;

const tag_good: u64 = 0xCAFEDADA;
const tag_bad: u64 = 0xdeadbeef;

const Timer = struct {
    /// Expiration time, in clock.nowMs() milliseconds.
    when: u64,
    id: c_int,
    interval: usize,
    handler: Handler,
    arg: ?*anyopaque,
};

const Timers = @This();

/// Checked by the C API to catch invalid pointers. First field, so the
/// check reads only the first bytes of whatever it is given.
tag: u64 = tag_good,
next_timer_id: c_int = 0,
allocator: std.mem.Allocator,
/// Ordered by `when`; timers with the same `when` keep insertion order
/// (libzmq's multimap).
timers: std.ArrayList(Timer) = .empty,
/// Cancelled timers stay in `timers` until `timeout` or `execute` reaches them.
cancelled: std.AutoHashMapUnmanaged(c_int, void) = .empty,

comptime {
    std.debug.assert(@offsetOf(Timers, "tag") == 0);
}

pub fn create(allocator: std.mem.Allocator) error{NoMem}!*Timers {
    const self = allocator.create(Timers) catch return error.NoMem;
    self.* = .{ .allocator = allocator };
    return self;
}

pub fn destroy(self: *Timers) void {
    self.tag = tag_bad;
    self.timers.deinit(self.allocator);
    self.cancelled.deinit(self.allocator);
    self.allocator.destroy(self);
}

/// Reads only the tag, so any readable pointer may be checked.
pub fn checkTag(p: *const anyopaque) bool {
    const tag: *const u64 = @ptrCast(@alignCast(p));
    return tag.* == tag_good;
}

/// Adds a timer that fires every `interval` ms. Returns its id.
pub fn add(self: *Timers, interval: usize, handler: ?Handler, arg: ?*anyopaque) err.Error!c_int {
    const h = handler orelse return error.Fault;
    self.next_timer_id += 1;
    try self.insert(.{ .when = clock.nowMs() +% interval, .id = self.next_timer_id, .interval = interval, .handler = h, .arg = arg });
    return self.next_timer_id;
}

/// Inserts after every timer with the same or an earlier expiration.
fn insert(self: *Timers, timer: Timer) error{NoMem}!void {
    var i = self.timers.items.len;
    while (i > 0 and self.timers.items[i - 1].when > timer.when) i -= 1;
    self.timers.insert(self.allocator, i, timer) catch return error.NoMem;
}

fn find(self: *const Timers, id: c_int) ?usize {
    for (self.timers.items, 0..) |t, i| if (t.id == id) return i;
    return null;
}

pub fn cancel(self: *Timers, id: c_int) err.Error!void {
    if (self.find(id) == null) return error.Inval;
    if (self.cancelled.contains(id)) return error.Inval;
    self.cancelled.put(self.allocator, id, {}) catch return error.NoMem;
}

pub fn setInterval(self: *Timers, id: c_int, interval: usize) err.Error!void {
    const i = self.find(id) orelse return error.Inval;
    var timer = self.timers.orderedRemove(i);
    timer.interval = interval;
    timer.when = clock.nowMs() +% interval;
    try self.insert(timer);
}

pub fn reset(self: *Timers, id: c_int) err.Error!void {
    const i = self.find(id) orelse return error.Inval;
    var timer = self.timers.orderedRemove(i);
    timer.when = clock.nowMs() +% timer.interval;
    try self.insert(timer);
}

/// Milliseconds until the next live timer is due (0 if overdue), or null if
/// there is none. Drops the cancelled timers in front of it.
pub fn timeout(self: *Timers) ?c_long {
    const now = clock.nowMs();
    var res: ?c_long = null;
    var i: usize = 0;
    while (i < self.timers.items.len) : (i += 1) {
        const t = self.timers.items[i];
        if (!self.cancelled.remove(t.id)) {
            // Live timer: report its timeout.
            const left: i64 = @bitCast(t.when -% now);
            res = @intCast(@max(left, 0));
            break;
        }
    }
    self.dropFront(i);
    return res;
}

/// Runs the handlers of every due timer and reschedules them.
pub fn execute(self: *Timers) error{NoMem}!void {
    const now = clock.nowMs();
    // Rescheduled timers are inserted after the loop, so a zero interval
    // doesn't make the loop revisit them (libzmq would spin forever).
    var due: std.ArrayList(Timer) = .empty;
    defer due.deinit(self.allocator);
    var i: usize = 0;
    while (i < self.timers.items.len) : (i += 1) {
        const t = self.timers.items[i];
        if (self.cancelled.remove(t.id)) continue;
        // Ordered by expiration: the rest can wait.
        if (t.when > now) break;
        t.handler(t.id, t.arg);
        var next = t;
        next.when = now +% t.interval;
        due.append(self.allocator, next) catch return error.NoMem;
    }
    self.dropFront(i);
    for (due.items) |t| try self.insert(t);
}

fn dropFront(self: *Timers, n: usize) void {
    if (n == 0) return;
    const items = self.timers.items;
    std.mem.copyForwards(Timer, items[0 .. items.len - n], items[n..]);
    self.timers.shrinkRetainingCapacity(items.len - n);
}

// ---------------------------------------------------------------------------

extern "c" fn usleep(usec: c_uint) c_int;

fn countCalls(_: c_int, arg: ?*anyopaque) callconv(.c) void {
    const n: *u32 = @ptrCast(@alignCast(arg.?));
    n.* += 1;
}

test "add, timeout and execute" {
    const timers = try create(std.testing.allocator);
    defer timers.destroy();
    try std.testing.expectEqual(null, timers.timeout());
    try std.testing.expectError(error.Fault, timers.add(10, null, null));

    var calls: u32 = 0;
    const slow = try timers.add(10_000, countCalls, &calls);
    const fast = try timers.add(20, countCalls, &calls);
    try std.testing.expect(fast != slow);
    try std.testing.expect(timers.timeout().? <= 20);

    try timers.execute();
    try std.testing.expectEqual(0, calls);
    _ = usleep(30 * 1000);
    try timers.execute();
    try std.testing.expectEqual(1, calls);
    // Rescheduled 20 ms from now, ahead of the slow timer.
    try std.testing.expect(timers.timeout().? <= 20);
}

test "cancel, reset and set_interval" {
    const timers = try create(std.testing.allocator);
    defer timers.destroy();
    var calls: u32 = 0;
    const id = try timers.add(0, countCalls, &calls);

    try std.testing.expectError(error.Inval, timers.cancel(id + 1));
    try std.testing.expectError(error.Inval, timers.reset(id + 1));
    try std.testing.expectError(error.Inval, timers.setInterval(id + 1, 5));

    // A zero interval fires once per execute.
    try timers.execute();
    try timers.execute();
    try std.testing.expectEqual(2, calls);

    try timers.setInterval(id, 10_000);
    try std.testing.expect(timers.timeout().? > 5_000);
    try timers.reset(id);
    try timers.cancel(id);
    try std.testing.expectError(error.Inval, timers.cancel(id));
    try std.testing.expectEqual(null, timers.timeout());
    try std.testing.expectError(error.Inval, timers.cancel(id));
}

test "checkTag" {
    const timers = try create(std.testing.allocator);
    try std.testing.expect(checkTag(timers));
    var null_handle: ?*anyopaque = null;
    try std.testing.expect(!checkTag(@ptrCast(&null_handle)));
    timers.destroy();
}
