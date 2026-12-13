// SPDX-License-Identifier: MPL-2.0
//! zmq_poll and zmq_ppoll (libzmq src/zmq.cpp and src/polling_util.cpp).
//! zmq_poll uses poll() directly, as libzmq does when no item is a
//! thread-safe socket, and SocketPoller otherwise. zmq_ppoll uses pselect()
//! so that it can atomically swap the signal mask; macOS has no ppoll(), and
//! libzmq builds zmq_ppoll on pselect() everywhere.
//!
//! A socket item is watched through its ZMQ_FD; when that fires, or on the
//! first pass, ZMQ_EVENTS gives the events that are actually pending.

const std = @import("std");
const c = @import("zmq_h");
const sys = @import("sys");
const clock = @import("../core/clock.zig");
const err = @import("../core/err.zig");
const fd_ = @import("../os/fd.zig");
const SocketBase = @import("../sock/socket_base.zig").SocketBase;
const SocketPoller = @import("socket_poller.zig");

pub const Item = c.zmq_pollitem_t;

/// Items handled without allocating (libzmq's ZMQ_POLLITEMS_DFLT).
const pollitems_dflt = 16;

fn asSocket(p: *anyopaque) err.Error!*SocketBase {
    const socket = SocketBase.fromCHandle(p);
    return if (socket.checkTag()) socket else error.NotSock;
}

fn getFd(socket: *SocketBase) err.Error!fd_.Fd {
    var fd: fd_.Fd = undefined;
    var len: usize = @sizeOf(fd_.Fd);
    try socket.getsockopt(c.ZMQ_FD, std.mem.asBytes(&fd), &len);
    return fd;
}

/// ZMQ_POLLIN / ZMQ_POLLOUT pending on `socket`, restricted to `wanted`.
fn socketRevents(socket: *SocketBase, wanted: c_short) err.Error!c_short {
    var pending: c_int = 0;
    var len: usize = @sizeOf(c_int);
    try socket.getsockopt(c.ZMQ_EVENTS, std.mem.asBytes(&pending), &len);
    var revents: c_short = 0;
    if (wanted & c.ZMQ_POLLOUT != 0 and pending & c.ZMQ_POLLOUT != 0) revents |= c.ZMQ_POLLOUT;
    if (wanted & c.ZMQ_POLLIN != 0 and pending & c.ZMQ_POLLIN != 0) revents |= c.ZMQ_POLLIN;
    return revents;
}

/// Mirrors libzmq's `return usleep (timeout_ * 1000)` for an empty item
/// list, including its truncation to useconds_t.
fn sleepMs(timeout: c_long) err.Error!usize {
    const us: u64 = @bitCast(@as(i64, timeout) *% 1000);
    if (sys.usleep(@truncate(us)) == -1) return err.lastError();
    return 0;
}

/// Deadline bookkeeping shared by the poll loops (libzmq's
/// zmq_poll_must_break_loop_).
const Deadline = struct {
    timeout: c_long,
    first_pass: bool = true,
    now: u64 = 0,
    end: u64 = 0,

    /// Milliseconds left before the deadline.
    fn next(self: *const Deadline) u64 {
        return self.end - self.now;
    }

    /// Returns true when the loop should stop.
    fn mustBreak(self: *Deadline, nevents: usize) bool {
        // A zero timeout returns right away, events or not.
        if (self.timeout == 0) return true;
        if (nevents > 0) return true;
        // Infinite timeout: loop until there are events.
        if (self.timeout < 0) {
            self.first_pass = false;
            return false;
        }
        // Finite timeout and no events. The deadline counts from the end of
        // the first pass, which is assumed to take negligible time.
        self.now = clock.nowMs();
        if (self.first_pass) {
            self.end = self.now + @as(u64, @intCast(self.timeout));
            if (self.now == self.end) return true;
            self.first_pass = false;
            return false;
        }
        return self.now >= self.end;
    }
};

/// zmq_poll. Returns the number of items with events.
pub fn poll(items: ?[*]Item, nitems: c_int, timeout: c_long) err.Error!usize {
    if (items) |list| {
        // With a thread-safe socket among the items, poll through a
        // SocketPoller; otherwise poll() is faster.
        for (list[0..@intCast(@max(nitems, 0))]) |item| {
            const s = item.socket orelse continue;
            if (isThreadSafe(try asSocket(s))) return pollerPoll(list[0..@intCast(nitems)], timeout);
        }
    }
    if (nitems < 0) return error.Inval;
    if (nitems == 0) {
        if (timeout == 0) return 0;
        return sleepMs(timeout);
    }
    const list = (items orelse return error.Fault)[0..@intCast(nitems)];

    var stack_buf: [pollitems_dflt]sys.struct_pollfd = undefined;
    const heap_buf = if (list.len > pollitems_dflt)
        std.heap.c_allocator.alloc(sys.struct_pollfd, list.len) catch return error.NoMem
    else
        null;
    defer if (heap_buf) |b| std.heap.c_allocator.free(b);
    const pollfds = heap_buf orelse stack_buf[0..list.len];

    // Sockets are polled on their ZMQ_FD, raw fds for the requested events.
    for (list, pollfds) |item, *pfd| {
        if (item.socket) |s| {
            pfd.* = .{ .fd = try getFd(try asSocket(s)), .events = if (item.events != 0) sys.POLLIN else 0, .revents = 0 };
        } else {
            pfd.* = .{ .fd = item.fd, .events = SocketPoller.toPollEvents(item.events), .revents = 0 };
        }
    }

    var deadline: Deadline = .{ .timeout = timeout };
    var nevents: usize = 0;
    while (true) {
        const poll_timeout: c_int = if (deadline.first_pass)
            0
        else if (timeout < 0)
            -1
        else
            @intCast(@min(deadline.next(), std.math.maxInt(c_int)));
        if (sys.poll(pollfds.ptr, @intCast(pollfds.len), poll_timeout) == -1) return err.lastError();

        for (list, pollfds) |*item, pfd| {
            item.revents = 0;
            if (item.socket) |s| {
                item.revents = try socketRevents(try asSocket(s), item.events);
            } else {
                item.revents = SocketPoller.fromPollEvents(pfd.revents);
            }
            if (item.revents != 0) nevents += 1;
        }

        if (deadline.mustBreak(nevents)) break;
    }
    return nevents;
}

fn isThreadSafe(socket: *const SocketBase) bool {
    return socket.thread_safe;
}

/// zmq_poll on top of SocketPoller, used when an item is a thread-safe
/// socket (libzmq's zmq_poller_poll).
fn pollerPoll(items: []Item, timeout: c_long) err.Error!usize {
    const a = std.heap.c_allocator;
    const events = a.alloc(SocketPoller.Event, items.len) catch return error.NoMem;
    defer a.free(events);
    const poller = try SocketPoller.create(a);
    defer poller.destroy();

    // Repeated sockets or fds are registered once, with the union of their
    // events.
    var repeat_items = false;
    for (items, 0..) |*item, i| {
        item.revents = 0;
        var events_union = item.events;
        var repeat = false;
        for (items[0..i]) |prev| {
            const same = if (item.socket) |s| prev.socket == s else prev.socket == null and prev.fd == item.fd;
            if (same) {
                repeat = true;
                events_union |= prev.events;
            }
        }
        repeat_items = repeat_items or repeat;
        if (item.socket) |s| {
            const socket = try asSocket(s);
            try checkEvents(events_union);
            if (repeat) try poller.modify(socket, events_union) else try poller.add(socket, null, events_union);
        } else {
            if (item.fd == fd_.retired) return error.BadF;
            try checkEvents(events_union);
            if (repeat) try poller.modifyFd(item.fd, events_union) else try poller.addFd(item.fd, null, events_union);
        }
    }

    const found = poller.wait(events, timeout) catch |e| switch (e) {
        error.Again => return 0,
        else => return e,
    };

    // Without repeats, items and events are in the same order, so each item
    // only needs to look at the next unmatched event.
    var j_start: usize = 0;
    for (items) |*item| {
        var j = j_start;
        while (j < found) : (j += 1) {
            const ev = events[j];
            const match = if (item.socket) |s| s == ev.socket else ev.socket == null and item.fd == ev.fd;
            if (match) {
                item.revents = ev.events & item.events;
                if (!repeat_items) j_start += 1;
                break;
            }
            if (!repeat_items) break;
        }
    }
    return found;
}

/// zmq_poller_add's event mask check.
pub fn checkEvents(events: c_short) err.Error!void {
    if (events & ~@as(c_short, c.ZMQ_POLLIN | c.ZMQ_POLLOUT | c.ZMQ_POLLERR | c.ZMQ_POLLPRI) != 0) return error.Inval;
}

// ---------------------------------------------------------------------------
// zmq_ppoll

/// fd_set bit helpers; FD_SET and friends are macros, or inline functions
/// translate-c can't always use.
const FdSet = struct {
    const Bits = if (@hasField(sys.fd_set, "fds_bits"))
        @FieldType(sys.fd_set, "fds_bits")
    else
        @FieldType(sys.fd_set, "__fds_bits");
    const Word = @typeInfo(Bits).array.child;
    const UWord = @Int(.unsigned, @bitSizeOf(Word));
    const word_bits = @bitSizeOf(Word);

    fn bits(s: *sys.fd_set) *Bits {
        return if (@hasField(sys.fd_set, "fds_bits")) &s.fds_bits else &s.__fds_bits;
    }

    fn mask(fd: fd_.Fd) Word {
        return @bitCast(@as(UWord, 1) << @intCast(@as(usize, @intCast(fd)) % word_bits));
    }

    fn set(s: *sys.fd_set, fd: fd_.Fd) void {
        bits(s)[@as(usize, @intCast(fd)) / word_bits] |= mask(fd);
    }

    fn isSet(s: *sys.fd_set, fd: fd_.Fd) bool {
        return bits(s)[@as(usize, @intCast(fd)) / word_bits] & mask(fd) != 0;
    }
};

/// select() can only watch fds below FD_SETSIZE. libzmq asserts on the
/// number of items and writes past the fd_set for larger fds; we refuse.
fn checkSelectFd(fd: fd_.Fd) err.Error!void {
    if (fd < 0 or fd >= sys.FD_SETSIZE) return error.Inval;
}

/// zmq_ppoll: zmq_poll with `sigmask` installed while waiting, as pselect()
/// does. Returns the number of items with events.
pub fn ppoll(items: ?[*]Item, nitems: c_int, timeout: c_long, sigmask: ?*const sys.sigset_t) err.Error!usize {
    if (nitems < 0) return error.Inval;
    if (nitems == 0) {
        if (timeout == 0) return 0;
        return sleepMs(timeout);
    }
    const list = (items orelse return error.Fault)[0..@intCast(nitems)];
    if (list.len > sys.FD_SETSIZE) return error.Inval;

    var pollset_in = std.mem.zeroes(sys.fd_set);
    var pollset_out = std.mem.zeroes(sys.fd_set);
    var pollset_err = std.mem.zeroes(sys.fd_set);
    var maxfd: fd_.Fd = 0;
    for (list) |item| {
        if (item.socket) |s| {
            // Sockets are polled for input on their ZMQ_FD.
            const notify_fd = try getFd(try asSocket(s));
            if (item.events != 0) {
                try checkSelectFd(notify_fd);
                FdSet.set(&pollset_in, notify_fd);
                maxfd = @max(maxfd, notify_fd);
            }
        } else {
            try checkSelectFd(item.fd);
            if (item.events & c.ZMQ_POLLIN != 0) FdSet.set(&pollset_in, item.fd);
            if (item.events & c.ZMQ_POLLOUT != 0) FdSet.set(&pollset_out, item.fd);
            if (item.events & c.ZMQ_POLLERR != 0) FdSet.set(&pollset_err, item.fd);
            maxfd = @max(maxfd, item.fd);
        }
    }

    var deadline: Deadline = .{ .timeout = timeout };
    var nevents: usize = 0;
    while (true) {
        var ts: sys.struct_timespec = undefined;
        const ptimeout: ?*const sys.struct_timespec = if (deadline.first_pass) blk: {
            ts = .{ .tv_sec = 0, .tv_nsec = 0 };
            break :blk &ts;
        } else if (timeout < 0) null else blk: {
            const left = deadline.next();
            ts = .{ .tv_sec = @intCast(left / 1000), .tv_nsec = @intCast(left % 1000 * std.time.ns_per_ms) };
            break :blk &ts;
        };

        var inset = pollset_in;
        var outset = pollset_out;
        var errset = pollset_err;
        if (sys.pselect(maxfd + 1, &inset, &outset, &errset, ptimeout, sigmask) == -1) return err.lastError();

        for (list) |*item| {
            item.revents = 0;
            if (item.socket) |s| {
                item.revents = try socketRevents(try asSocket(s), item.events);
            } else {
                if (FdSet.isSet(&inset, item.fd)) item.revents |= c.ZMQ_POLLIN;
                if (FdSet.isSet(&outset, item.fd)) item.revents |= c.ZMQ_POLLOUT;
                if (FdSet.isSet(&errset, item.fd)) item.revents |= c.ZMQ_POLLERR;
            }
            if (item.revents != 0) nevents += 1;
        }

        if (deadline.mustBreak(nevents)) break;
    }
    return nevents;
}

// ---------------------------------------------------------------------------

test "raw fds" {
    const pair = try fd_.makePair();
    defer {
        fd_.close(pair.r);
        if (pair.w != pair.r) fd_.close(pair.w);
    }
    var items = [_]Item{.{ .socket = null, .fd = pair.r, .events = c.ZMQ_POLLIN, .revents = 0 }};

    try std.testing.expectEqual(0, try poll(&items, 1, 0));
    try std.testing.expectEqual(0, try poll(&items, 1, 10));
    try std.testing.expectEqual(0, try ppoll(&items, 1, 10, null));

    const one: u64 = 1;
    try std.testing.expect(sys.write(pair.w, &one, @sizeOf(u64)) > 0);
    try std.testing.expectEqual(1, try poll(&items, 1, -1));
    try std.testing.expectEqual(c.ZMQ_POLLIN, items[0].revents);
    items[0].revents = 0;
    try std.testing.expectEqual(1, try ppoll(&items, 1, -1, null));
    try std.testing.expectEqual(c.ZMQ_POLLIN, items[0].revents);
}

test "argument errors" {
    try std.testing.expectError(error.Inval, poll(null, -1, 0));
    try std.testing.expectError(error.Fault, poll(null, 1, 0));
    try std.testing.expectEqual(0, try poll(null, 0, 0));
    try std.testing.expectError(error.Inval, ppoll(null, -1, 0, null));
    try std.testing.expectError(error.Fault, ppoll(null, 1, 0, null));

    // Big enough for the tag check to read inside it.
    var not_a_socket: [@sizeOf(SocketBase)]u8 align(@alignOf(SocketBase)) = @splat(0);
    var items = [_]Item{.{ .socket = &not_a_socket, .fd = 0, .events = c.ZMQ_POLLIN, .revents = 0 }};
    try std.testing.expectError(error.NotSock, poll(&items, 1, 0));
    try std.testing.expectError(error.NotSock, ppoll(&items, 1, 0, null));
}

var sigusr2_received: bool = false;

fn onSigusr2(_: c_int) callconv(.c) void {
    sigusr2_received = true;
}

test "ppoll installs the signal mask while waiting" {
    const pair = try fd_.makePair();
    defer {
        fd_.close(pair.r);
        if (pair.w != pair.r) fd_.close(pair.w);
    }
    var items = [_]Item{.{ .socket = null, .fd = pair.r, .events = c.ZMQ_POLLIN, .revents = 0 }};

    // Block SIGUSR2 and leave one pending; ppoll's mask unblocks it.
    var blocked: sys.sigset_t = undefined;
    var unblocked: sys.sigset_t = undefined;
    _ = sys.sigemptyset(&blocked);
    _ = sys.sigaddset(&blocked, sys.SIGUSR2);
    try std.testing.expectEqual(0, sys.pthread_sigmask(sys.SIG_BLOCK, &blocked, &unblocked));
    defer _ = sys.pthread_sigmask(sys.SIG_SETMASK, &unblocked, null);
    const previous = sys.signal(sys.SIGUSR2, onSigusr2);
    defer _ = sys.signal(sys.SIGUSR2, previous);
    try std.testing.expectEqual(0, sys.raise(sys.SIGUSR2));

    // Without a mask the signal stays pending.
    try std.testing.expectEqual(0, try ppoll(&items, 1, 10, null));
    try std.testing.expect(!sigusr2_received);
    try std.testing.expectError(error.Intr, ppoll(&items, 1, -1, &unblocked));
    try std.testing.expect(sigusr2_received);
}

test "sockets" {
    const Ctx = @import("../actor/ctx.zig").Ctx;
    const Msg = @import("../core/msg.zig").Msg;
    const ctx = try Ctx.create(std.heap.c_allocator);
    defer ctx.terminate() catch {};
    const a = try ctx.createSocket(c.ZMQ_PAIR);
    defer a.close();
    const b = try ctx.createSocket(c.ZMQ_PAIR);
    defer b.close();
    try a.bind("inproc://zmq-poll");
    try b.connect("inproc://zmq-poll");

    var items = [_]Item{
        .{ .socket = a.cHandle(), .fd = 0, .events = c.ZMQ_POLLIN, .revents = 0 },
        .{ .socket = b.cHandle(), .fd = 0, .events = c.ZMQ_POLLIN | c.ZMQ_POLLOUT, .revents = 0 },
    };
    try std.testing.expectEqual(1, try poll(&items, 2, 0));
    try std.testing.expectEqual(0, items[0].revents);
    try std.testing.expectEqual(c.ZMQ_POLLOUT, items[1].revents);

    var msg: Msg = undefined;
    try msg.initBuffer("hi");
    try b.send(&msg, 0);
    items[1].events = c.ZMQ_POLLIN;
    try std.testing.expectEqual(1, try poll(&items, 2, -1));
    try std.testing.expectEqual(c.ZMQ_POLLIN, items[0].revents);
    try std.testing.expectEqual(1, try ppoll(&items, 2, -1, null));
    try std.testing.expectEqual(c.ZMQ_POLLIN, items[0].revents);

    // Repeated items, as zmq_poll handles them for thread-safe sockets.
    var repeated = [_]Item{ items[0], items[0], items[1] };
    try std.testing.expectEqual(1, try pollerPoll(&repeated, 0));
    try std.testing.expectEqual(c.ZMQ_POLLIN, repeated[0].revents);
    try std.testing.expectEqual(c.ZMQ_POLLIN, repeated[1].revents);
    try std.testing.expectEqual(0, repeated[2].revents);

    const poller = try SocketPoller.create(std.testing.allocator);
    defer poller.destroy();
    try poller.add(a, null, c.ZMQ_POLLIN);
    try poller.add(b, b, c.ZMQ_POLLIN);
    try std.testing.expectError(error.Inval, poller.add(a, null, c.ZMQ_POLLIN));
    var events: [2]SocketPoller.Event = undefined;
    try std.testing.expectEqual(1, try poller.wait(&events, -1));
    try std.testing.expectEqual(@as(?*anyopaque, a.cHandle()), events[0].socket);
    try std.testing.expectEqual(fd_.retired, events[0].fd);

    var in: Msg = .empty();
    try a.recv(&in, 0);
    try in.close();
    try std.testing.expectError(error.Again, poller.wait(&events, 20));
}

test "context termination interrupts blocked polls" {
    const Ctx = @import("../actor/ctx.zig").Ctx;
    const ctx = try Ctx.create(std.heap.c_allocator);
    const s = try ctx.createSocket(c.ZMQ_DEALER);
    const Waiter = struct {
        poll_result: err.Error!usize = 0,
        wait_result: err.Error!usize = 0,

        fn run(self: *@This(), socket: *SocketBase) void {
            defer socket.close();
            var items = [_]Item{.{ .socket = socket.cHandle(), .fd = 0, .events = c.ZMQ_POLLIN, .revents = 0 }};
            self.poll_result = poll(&items, 1, -1);
            const poller = SocketPoller.create(std.testing.allocator) catch return;
            defer poller.destroy();
            poller.add(socket, null, c.ZMQ_POLLIN) catch return;
            var events: [1]SocketPoller.Event = undefined;
            self.wait_result = poller.wait(&events, -1);
        }
    };
    var waiter: Waiter = .{};
    const t = try std.Thread.spawn(.{}, Waiter.run, .{ &waiter, s });
    _ = sys.usleep(50 * 1000);
    try ctx.terminate();
    t.join();
    try std.testing.expectError(error.Term, waiter.poll_result);
    try std.testing.expectError(error.Term, waiter.wait_result);
}
