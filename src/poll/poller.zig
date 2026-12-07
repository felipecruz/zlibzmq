// SPDX-License-Identifier: MPL-2.0
//! Reactor used by io threads and the reaper: fd readiness via kqueue
//! (macOS) or epoll (Linux), plus timers. Each poller owns one worker
//! thread; all methods except `start`, `stop`-via-command and `getLoad`
//! must be called from that thread.
//! Diagrams: src/actor/README.md.

const std = @import("std");
const builtin = @import("builtin");
const sys = @import("sys");
const clock = @import("../core/clock.zig");
const fd_ = @import("../os/fd.zig");
const os_thread = @import("../os/thread.zig");

const Fd = fd_.Fd;

/// Receiver of poll events (libzmq's i_poll_events).
pub const Sink = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        inEvent: *const fn (*anyopaque) void,
        outEvent: *const fn (*anyopaque) void = unexpectedEvent,
        timerEvent: *const fn (*anyopaque, id: i32) void = unexpectedTimer,
    };

    fn unexpectedEvent(_: *anyopaque) void {
        unreachable;
    }
    fn unexpectedTimer(_: *anyopaque, _: i32) void {
        unreachable;
    }
};

pub const Handle = *Entry;

const Entry = struct {
    fd: Fd,
    sink: Sink,
    pollin: bool = false,
    pollout: bool = false,
};

const Timer = struct { expiration: u64, sink: Sink, id: i32 };

const max_io_events = 256;

// kqueue filters; ignored by the epoll backend, which recomputes the mask.
const filter_read: i32 = if (builtin.os.tag == .macos) sys.EVFILT_READ else 0;
const filter_write: i32 = if (builtin.os.tag == .macos) sys.EVFILT_WRITE else 0;

const Poller = @This();

allocator: std.mem.Allocator,
backend_fd: Fd,
/// Number of registered fds; the loop exits when it drops to zero and no
/// timers are pending.
load: std.atomic.Value(i32) = .init(0),
timers: std.ArrayList(Timer) = .empty,
/// Entries removed during an event batch, freed after the batch.
retired: std.ArrayList(*Entry) = .empty,
thread: ?std.Thread = null,
/// Applied by the worker thread to itself when it starts.
thread_params: os_thread.Params = .{},

pub fn init(allocator: std.mem.Allocator) error{ NoMem, Unexpected }!Poller {
    const fd = switch (builtin.os.tag) {
        .macos => sys.kqueue(),
        .linux => sys.epoll_create1(sys.EPOLL_CLOEXEC),
        else => @compileError("unsupported OS"),
    };
    if (fd == -1) return error.Unexpected;
    return .{ .allocator = allocator, .backend_fd = fd };
}

/// Joins the worker thread and releases resources.
pub fn deinit(self: *Poller) void {
    if (self.thread) |t| t.join();
    std.debug.assert(self.getLoad() == 0);
    for (self.retired.items) |e| self.allocator.destroy(e);
    self.retired.deinit(self.allocator);
    self.timers.deinit(self.allocator);
    fd_.close(self.backend_fd);
}

pub fn getLoad(self: *const Poller) i32 {
    return self.load.load(.acquire);
}

pub fn addFd(self: *Poller, fd: Fd, sink: Sink) error{NoMem}!Handle {
    const e = self.allocator.create(Entry) catch return error.NoMem;
    e.* = .{ .fd = fd, .sink = sink };
    if (builtin.os.tag == .linux) {
        var ev: sys.struct_epoll_event = .{ .events = 0, .data = .{ .ptr = e } };
        std.debug.assert(sys.epoll_ctl(self.backend_fd, sys.EPOLL_CTL_ADD, fd, &ev) == 0);
    }
    _ = self.load.fetchAdd(1, .acq_rel);
    return e;
}

pub fn rmFd(self: *Poller, h: Handle) void {
    switch (builtin.os.tag) {
        .macos => {
            if (h.pollin) self.kevent(h.fd, sys.EVFILT_READ, sys.EV_DELETE, null);
            if (h.pollout) self.kevent(h.fd, sys.EVFILT_WRITE, sys.EV_DELETE, null);
        },
        .linux => {
            var ev: sys.struct_epoll_event = undefined;
            std.debug.assert(sys.epoll_ctl(self.backend_fd, sys.EPOLL_CTL_DEL, h.fd, &ev) == 0);
        },
        else => unreachable,
    }
    h.fd = fd_.retired;
    self.retired.append(self.allocator, h) catch @panic("out of memory");
    _ = self.load.fetchSub(1, .acq_rel);
}

pub fn setPollin(self: *Poller, h: Handle) void {
    if (h.pollin) return;
    h.pollin = true;
    self.update(h, filter_read, true);
}

pub fn resetPollin(self: *Poller, h: Handle) void {
    if (!h.pollin) return;
    h.pollin = false;
    self.update(h, filter_read, false);
}

pub fn setPollout(self: *Poller, h: Handle) void {
    if (h.pollout) return;
    h.pollout = true;
    self.update(h, filter_write, true);
}

pub fn resetPollout(self: *Poller, h: Handle) void {
    if (!h.pollout) return;
    h.pollout = false;
    self.update(h, filter_write, false);
}

pub fn addTimer(self: *Poller, timeout_ms: u64, sink: Sink, id: i32) error{NoMem}!void {
    const t: Timer = .{ .expiration = clock.nowMs() + timeout_ms, .sink = sink, .id = id };
    // Keep sorted by expiration; equal expirations keep insertion order.
    var i: usize = self.timers.items.len;
    while (i > 0 and self.timers.items[i - 1].expiration > t.expiration) i -= 1;
    self.timers.insert(self.allocator, i, t) catch return error.NoMem;
}

pub fn cancelTimer(self: *Poller, sink: Sink, id: i32) void {
    for (self.timers.items, 0..) |t, i| {
        if (t.sink.ptr == sink.ptr and t.id == id) {
            _ = self.timers.orderedRemove(i);
            return;
        }
    }
}

/// Runs expired timers; returns ms until the next one (0 = none pending).
fn executeTimers(self: *Poller) u64 {
    while (self.timers.items.len > 0) {
        const now = clock.nowMs();
        const first = self.timers.items[0];
        if (first.expiration > now) return first.expiration - now;
        _ = self.timers.orderedRemove(0);
        first.sink.vtable.timerEvent(first.sink.ptr, first.id);
    }
    return 0;
}

/// Starts the worker thread. At least one fd must be registered.
pub fn start(self: *Poller, params: os_thread.Params) error{Again}!void {
    std.debug.assert(self.getLoad() > 0);
    self.thread_params = params;
    self.thread = std.Thread.spawn(.{}, loop, .{self}) catch return error.Again;
}

fn loop(self: *Poller) void {
    os_thread.configureCurrent(&self.thread_params);
    while (true) {
        const timeout = self.executeTimers();
        if (self.getLoad() == 0) {
            if (timeout == 0) break;
            continue;
        }
        switch (builtin.os.tag) {
            .macos => self.waitKqueue(timeout),
            .linux => self.waitEpoll(timeout),
            else => unreachable,
        }
        for (self.retired.items) |e| self.allocator.destroy(e);
        self.retired.clearRetainingCapacity();
    }
}

fn dispatch(e: *Entry, readable: bool, writable: bool, hangup: bool) void {
    if (e.fd == fd_.retired) return;
    if (hangup) e.sink.vtable.inEvent(e.sink.ptr);
    if (e.fd == fd_.retired) return;
    if (writable) e.sink.vtable.outEvent(e.sink.ptr);
    if (e.fd == fd_.retired) return;
    if (readable) e.sink.vtable.inEvent(e.sink.ptr);
}

// --- kqueue ---------------------------------------------------------------

fn kevent(self: *Poller, fd: Fd, filter: i16, flags: u16, udata: ?*anyopaque) void {
    var ev: sys.struct_kevent = std.mem.zeroes(sys.struct_kevent);
    ev.ident = @intCast(fd);
    ev.filter = filter;
    ev.flags = flags;
    ev.udata = udata;
    const rc = sys.kevent(self.backend_fd, &ev, 1, null, 0, null);
    std.debug.assert(rc != -1);
}

fn waitKqueue(self: *Poller, timeout_ms: u64) void {
    var events: [max_io_events]sys.struct_kevent = undefined;
    var ts: sys.struct_timespec = .{
        .tv_sec = @intCast(timeout_ms / 1000),
        .tv_nsec = @intCast((timeout_ms % 1000) * std.time.ns_per_ms),
    };
    const n = sys.kevent(self.backend_fd, null, 0, &events, max_io_events, if (timeout_ms != 0) &ts else null);
    if (n == -1) return; // EINTR
    for (events[0..@intCast(n)]) |ev| {
        const e: *Entry = @ptrCast(@alignCast(ev.udata.?));
        dispatch(e, ev.filter == sys.EVFILT_READ, ev.filter == sys.EVFILT_WRITE, ev.flags & sys.EV_EOF != 0);
    }
}

// --- epoll ----------------------------------------------------------------

fn waitEpoll(self: *Poller, timeout_ms: u64) void {
    var events: [max_io_events]sys.struct_epoll_event = undefined;
    const t: c_int = if (timeout_ms != 0) @intCast(timeout_ms) else -1;
    const n = sys.epoll_wait(self.backend_fd, &events, max_io_events, t);
    if (n == -1) return; // EINTR
    for (events[0..@intCast(n)]) |ev| {
        const e: *Entry = @ptrCast(@alignCast(ev.data.ptr.?));
        dispatch(e, ev.events & sys.EPOLLIN != 0, ev.events & sys.EPOLLOUT != 0, ev.events & (sys.EPOLLERR | sys.EPOLLHUP) != 0);
    }
}

fn update(self: *Poller, h: Handle, filter: i32, enable: bool) void {
    switch (builtin.os.tag) {
        .macos => self.kevent(h.fd, @intCast(filter), if (enable) sys.EV_ADD else sys.EV_DELETE, h),
        .linux => {
            var events: u32 = 0;
            if (h.pollin) events |= sys.EPOLLIN;
            if (h.pollout) events |= sys.EPOLLOUT;
            var ev: sys.struct_epoll_event = .{ .events = events, .data = .{ .ptr = h } };
            std.debug.assert(sys.epoll_ctl(self.backend_fd, sys.EPOLL_CTL_MOD, h.fd, &ev) == 0);
        },
        else => unreachable,
    }
}
