// SPDX-License-Identifier: MPL-2.0
//! The zmq_poller_* object (libzmq src/socket_poller.cpp). It polls sockets
//! and raw fds with poll(). A socket is watched through its ZMQ_FD, an
//! edge-triggered mailbox fd; whenever it fires, or on the first pass,
//! ZMQ_EVENTS tells which events are actually pending.
//!
//! Thread-safe sockets (CLIENT, SERVER, ...) have no ZMQ_FD: they wake one
//! signaler per poller whenever a command arrives, and the poller watches
//! that signaler's fd instead (first in the pollset).

const std = @import("std");
const c = @import("zmq_h");
const sys = @import("sys");
const clock = @import("../core/clock.zig");
const err = @import("../core/err.zig");
const fd_ = @import("../os/fd.zig");
const Signaler = @import("../core/signaler.zig");
const SocketBase = @import("../sock/socket_base.zig").SocketBase;

const Fd = fd_.Fd;

/// zmq_poller_event_t.
pub const Event = c.zmq_poller_event_t;

const tag_good: u64 = 0xCAFEBABE;
const tag_bad: u64 = 0xdeadbeef;

const Item = struct {
    /// null for a raw fd.
    socket: ?*SocketBase,
    fd: Fd,
    user_data: ?*anyopaque,
    events: c_short,
    /// Raw fds only: index of the fd in `pollfds`.
    pollfd_index: usize = 0,
};

const SocketPoller = @This();

/// Checked by the C API to catch invalid pointers. First field, so the
/// check reads only the first bytes of whatever it is given.
tag: u64 = tag_good,
allocator: std.mem.Allocator,
items: std.ArrayList(Item) = .empty,
/// Does `pollfds` need rebuilding?
need_rebuild: bool = true,
/// The pollset passed to poll(); its length is libzmq's _pollset_size.
pollfds: std.ArrayList(sys.struct_pollfd) = .empty,
/// Created with the first thread-safe socket; registered with each of them.
signaler: ?*Signaler = null,
/// The pollset starts with the signaler's fd.
use_signaler: bool = false,

comptime {
    std.debug.assert(@offsetOf(SocketPoller, "tag") == 0);
}

pub fn create(allocator: std.mem.Allocator) error{NoMem}!*SocketPoller {
    const self = allocator.create(SocketPoller) catch return error.NoMem;
    self.* = .{ .allocator = allocator };
    return self;
}

pub fn destroy(self: *SocketPoller) void {
    self.tag = tag_bad;
    if (self.signaler) |sig| {
        // Sockets closed in the meantime already dropped their signalers.
        for (self.items.items) |item| {
            const socket = item.socket orelse continue;
            if (socket.checkTag() and isThreadSafe(socket)) socket.removeSignaler(sig);
        }
        sig.deinit();
        self.allocator.destroy(sig);
    }
    self.items.deinit(self.allocator);
    self.pollfds.deinit(self.allocator);
    self.allocator.destroy(self);
}

/// Reads only the tag, so any readable pointer may be checked.
pub fn checkTag(p: *const anyopaque) bool {
    const tag: *const u64 = @ptrCast(@alignCast(p));
    return tag.* == tag_good;
}

pub fn size(self: *const SocketPoller) usize {
    return self.items.items.len;
}

/// libzmq asks the socket directly rather than through getsockopt, which
/// fails once the context is terminated.
fn isThreadSafe(socket: *const SocketBase) bool {
    return socket.thread_safe;
}

fn findSocket(self: *const SocketPoller, socket: *const SocketBase) ?usize {
    for (self.items.items, 0..) |item, i| if (item.socket == socket) return i;
    return null;
}

fn findFd(self: *const SocketPoller, fd: Fd) ?usize {
    for (self.items.items, 0..) |item, i| if (item.socket == null and item.fd == fd) return i;
    return null;
}

pub fn add(self: *SocketPoller, socket: *SocketBase, user_data: ?*anyopaque, events: c_short) err.Error!void {
    if (self.findSocket(socket) != null) return error.Inval;
    if (isThreadSafe(socket)) {
        const sig = self.signaler orelse sig: {
            const sig = self.allocator.create(Signaler) catch return error.NoMem;
            sig.* = Signaler.init() catch |e| {
                self.allocator.destroy(sig);
                return e;
            };
            self.signaler = sig;
            break :sig sig;
        };
        try socket.addSignaler(sig);
    }
    self.items.append(self.allocator, .{ .socket = socket, .fd = 0, .user_data = user_data, .events = events }) catch {
        if (isThreadSafe(socket)) socket.removeSignaler(self.signaler.?);
        return error.NoMem;
    };
    self.need_rebuild = true;
}

pub fn addFd(self: *SocketPoller, fd: Fd, user_data: ?*anyopaque, events: c_short) err.Error!void {
    if (self.findFd(fd) != null) return error.Inval;
    self.items.append(self.allocator, .{ .socket = null, .fd = fd, .user_data = user_data, .events = events }) catch
        return error.NoMem;
    self.need_rebuild = true;
}

pub fn modify(self: *SocketPoller, socket: *const SocketBase, events: c_short) err.Error!void {
    const i = self.findSocket(socket) orelse return error.Inval;
    self.items.items[i].events = events;
    self.need_rebuild = true;
}

pub fn modifyFd(self: *SocketPoller, fd: Fd, events: c_short) err.Error!void {
    const i = self.findFd(fd) orelse return error.Inval;
    self.items.items[i].events = events;
    self.need_rebuild = true;
}

pub fn remove(self: *SocketPoller, socket: *SocketBase) err.Error!void {
    const i = self.findSocket(socket) orelse return error.Inval;
    _ = self.items.orderedRemove(i);
    if (isThreadSafe(socket)) socket.removeSignaler(self.signaler.?);
    self.need_rebuild = true;
}

pub fn removeFd(self: *SocketPoller, fd: Fd) err.Error!void {
    const i = self.findFd(fd) orelse return error.Inval;
    _ = self.items.orderedRemove(i);
    self.need_rebuild = true;
}

/// zmq_poller_fd: only pollers with thread-safe sockets have a signaler.
pub fn signalerFd(self: *const SocketPoller) err.Error!Fd {
    const sig = self.signaler orelse return error.Inval;
    return sig.getFd();
}

fn rebuild(self: *SocketPoller) err.Error!void {
    self.pollfds.clearRetainingCapacity();
    self.need_rebuild = true;
    self.use_signaler = false;
    for (self.items.items) |item| {
        const socket = item.socket orelse continue;
        if (item.events != 0 and isThreadSafe(socket)) {
            self.use_signaler = true;
            self.pollfds.append(self.allocator, .{ .fd = self.signaler.?.getFd(), .events = sys.POLLIN, .revents = 0 }) catch
                return error.NoMem;
            break;
        }
    }
    for (self.items.items) |*item| {
        if (item.events == 0) continue;
        if (item.socket) |socket| {
            if (isThreadSafe(socket)) continue;
            var fd: Fd = undefined;
            var len: usize = @sizeOf(Fd);
            // Cannot fail for a non-thread-safe socket, unless its context
            // was terminated; that is reported by the first ZMQ_EVENTS check.
            socket.getsockopt(c.ZMQ_FD, std.mem.asBytes(&fd), &len) catch |e| switch (e) {
                error.Term => fd = fd_.retired,
                else => unreachable,
            };
            self.pollfds.append(self.allocator, .{ .fd = fd, .events = sys.POLLIN, .revents = 0 }) catch return error.NoMem;
        } else {
            item.pollfd_index = self.pollfds.items.len;
            self.pollfds.append(self.allocator, .{ .fd = item.fd, .events = toPollEvents(item.events), .revents = 0 }) catch
                return error.NoMem;
        }
    }
    self.need_rebuild = false;
}

/// ZMQ_POLL* to poll() events for a raw fd.
pub fn toPollEvents(events: c_short) c_short {
    var r: c_short = 0;
    if (events & c.ZMQ_POLLIN != 0) r |= sys.POLLIN;
    if (events & c.ZMQ_POLLOUT != 0) r |= sys.POLLOUT;
    if (events & c.ZMQ_POLLPRI != 0) r |= sys.POLLPRI;
    return r;
}

/// poll() revents to ZMQ_POLL* for a raw fd; anything else is ZMQ_POLLERR.
pub fn fromPollEvents(revents: c_short) c_short {
    var r: c_short = 0;
    if (revents & sys.POLLIN != 0) r |= c.ZMQ_POLLIN;
    if (revents & sys.POLLOUT != 0) r |= c.ZMQ_POLLOUT;
    if (revents & sys.POLLPRI != 0) r |= c.ZMQ_POLLPRI;
    if (revents & ~@as(c_short, sys.POLLIN | sys.POLLOUT | sys.POLLPRI) != 0) r |= c.ZMQ_POLLERR;
    return r;
}

/// Fills `events` with the items that are ready; returns how many.
fn checkEvents(self: *SocketPoller, events: []Event) err.Error!usize {
    var found: usize = 0;
    for (self.items.items) |item| {
        if (found >= events.len) break;
        if (item.socket) |socket| {
            // Pending events come from ZMQ_EVENTS, not from the fd.
            var pending: c_int = 0;
            var len: usize = @sizeOf(c_int);
            try socket.getsockopt(c.ZMQ_EVENTS, std.mem.asBytes(&pending), &len);
            const ready: c_short = item.events & @as(c_short, @truncate(pending));
            if (ready != 0) {
                events[found] = .{ .socket = socket.cHandle(), .fd = fd_.retired, .user_data = item.user_data, .events = ready };
                found += 1;
            }
        } else if (item.events != 0) {
            const ready = fromPollEvents(self.pollfds.items[item.pollfd_index].revents);
            if (ready != 0) {
                events[found] = .{ .socket = null, .fd = item.fd, .user_data = item.user_data, .events = ready };
                found += 1;
            }
        }
    }
    return found;
}

fn zeroTrailEvents(events: []Event, found: usize) void {
    for (events[found..]) |*e| e.* = .{ .socket = null, .fd = fd_.retired, .user_data = null, .events = 0 };
}

extern "c" fn usleep(usec: c_uint) c_int;

/// Waits up to `timeout` ms (< 0: forever) for events and stores them in
/// `events`. Returns the number of events, or error.Again on timeout.
pub fn wait(self: *SocketPoller, events: []Event, timeout: c_long) err.Error!usize {
    if (self.items.items.len == 0 and timeout < 0) return error.Fault;
    if (self.need_rebuild) try self.rebuild();

    if (self.pollfds.items.len == 0) {
        // Fail instead of trying to sleep forever.
        if (timeout < 0) return error.Fault;
        // Report a timeout, as if no registered item had an event.
        if (timeout == 0) return error.Again;
        _ = usleep(@truncate(@as(u64, @bitCast(@as(i64, timeout) *% 1000))));
        return error.Again;
    }

    var now: u64 = 0;
    var end: u64 = 0;
    var first_pass = true;
    while (true) {
        // The first pass only checks for events that are already pending.
        const poll_timeout: c_int = if (first_pass)
            0
        else if (timeout < 0)
            -1
        else
            @intCast(@min(end - now, std.math.maxInt(c_int)));

        const rc = sys.poll(self.pollfds.items.ptr, @intCast(self.pollfds.items.len), poll_timeout);
        if (rc == -1) return err.lastError();
        if (self.use_signaler and self.pollfds.items[0].revents & sys.POLLIN != 0) self.signaler.?.recv();

        const found = try self.checkEvents(events);
        if (found > 0) {
            zeroTrailEvents(events, found);
            return found;
        }

        if (!adjustTimeout(timeout, &now, &end, &first_pass)) break;
    }
    return error.Again;
}

/// Returns false once the timeout has expired.
fn adjustTimeout(timeout: c_long, now: *u64, end: *u64, first_pass: *bool) bool {
    // A zero timeout returns right away, events or not.
    if (timeout == 0) return false;
    // Infinite timeout: loop until there are events.
    if (timeout < 0) {
        first_pass.* = false;
        return true;
    }
    // Finite timeout and no events. The deadline counts from the end of the
    // first pass, which is assumed to take negligible time.
    now.* = clock.nowMs();
    if (first_pass.*) {
        end.* = now.* + @as(u64, @intCast(timeout));
        first_pass.* = false;
        return true;
    }
    return now.* < end.*;
}

// ---------------------------------------------------------------------------

test "raw fds" {
    const poller = try create(std.testing.allocator);
    defer poller.destroy();
    var events: [2]Event = undefined;

    try std.testing.expectError(error.Fault, poller.wait(&events, -1));
    try std.testing.expectError(error.Again, poller.wait(&events, 0));

    const pair = try fd_.makePair();
    defer {
        fd_.close(pair.r);
        if (pair.w != pair.r) fd_.close(pair.w);
    }
    var marker: u8 = 0;
    try poller.addFd(pair.r, &marker, c.ZMQ_POLLIN);
    try std.testing.expectError(error.Inval, poller.addFd(pair.r, null, c.ZMQ_POLLIN));
    try std.testing.expectEqual(1, poller.size());
    try std.testing.expectError(error.Again, poller.wait(&events, 10));

    // Make the read end readable.
    const one: u64 = 1;
    try std.testing.expect(sys.write(pair.w, &one, @sizeOf(u64)) > 0);
    try std.testing.expectEqual(1, try poller.wait(&events, -1));
    try std.testing.expectEqual(pair.r, events[0].fd);
    try std.testing.expectEqual(null, events[0].socket);
    try std.testing.expectEqual(@as(?*anyopaque, &marker), events[0].user_data);
    try std.testing.expectEqual(c.ZMQ_POLLIN, events[0].events);
    try std.testing.expectEqual(fd_.retired, events[1].fd);

    // Disabled items are left out of the pollset.
    try poller.modifyFd(pair.r, 0);
    try std.testing.expectError(error.Fault, poller.wait(&events, -1));
    try std.testing.expectError(error.Again, poller.wait(&events, 0));
    try poller.removeFd(pair.r);
    try std.testing.expectError(error.Inval, poller.removeFd(pair.r));
    try std.testing.expectEqual(0, poller.size());
}

test "checkTag" {
    const poller = try create(std.testing.allocator);
    try std.testing.expect(checkTag(poller));
    var null_handle: ?*anyopaque = null;
    try std.testing.expect(!checkTag(@ptrCast(&null_handle)));
    poller.destroy();
}
