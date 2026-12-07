// SPDX-License-Identifier: MPL-2.0
//! Cross-thread wakeup primitive with a pollable file descriptor.
//! `send` makes the fd readable; `recv` consumes one signal.
//! Backed by eventfd (Linux) or a UNIX socketpair (macOS).

const std = @import("std");
const builtin = @import("builtin");
const sys = @import("sys");
const err = @import("err.zig");
const fd_ = @import("../os/fd.zig");

const Signaler = @This();

const use_eventfd = builtin.os.tag == .linux;

r: fd_.Fd,
w: fd_.Fd,
/// Process that created the signaler; a forked child must not signal.
pid: sys.pid_t,

pub fn init() err.Error!Signaler {
    const pair = try fd_.makePair();
    return .{ .r = pair.r, .w = pair.w, .pid = sys.getpid() };
}

pub fn deinit(self: *Signaler) void {
    fd_.close(self.r);
    if (self.w != self.r) fd_.close(self.w);
    self.r = fd_.retired;
    self.w = fd_.retired;
}

pub fn getFd(self: *const Signaler) fd_.Fd {
    return self.r;
}

fn forked(self: *const Signaler) bool {
    return self.pid != sys.getpid();
}

pub fn send(self: *Signaler) void {
    if (self.forked()) return;
    if (use_eventfd) {
        const inc: u64 = 1;
        const n = sys.write(self.w, &inc, @sizeOf(u64));
        std.debug.assert(n == @sizeOf(u64));
        return;
    }
    const dummy: u8 = 0;
    while (true) {
        const n = sys.send(self.w, &dummy, 1, 0);
        if (n == -1 and err.errno() == sys.EINTR) continue;
        std.debug.assert(n == 1);
        return;
    }
}

/// Waits for a signal. `timeout_ms` < 0 waits forever.
/// Errors: Again (timeout), Intr (interrupted or forked child).
pub fn wait(self: *const Signaler, timeout_ms: c_int) err.Error!void {
    if (self.forked()) return error.Intr;
    fd_.waitReadable(self.r, timeout_ms) catch |e| switch (e) {
        error.Again, error.Intr => return e,
        else => unreachable,
    };
    if (self.forked()) return error.Intr;
}

/// Consumes one signal; one must be available.
pub fn recv(self: *Signaler) void {
    self.recvFailable() catch unreachable;
}

/// Consumes one signal if available; error.Again otherwise.
pub fn recvFailable(self: *Signaler) err.Error!void {
    if (use_eventfd) {
        var count: u64 = undefined;
        const n = sys.read(self.r, &count, @sizeOf(u64));
        if (n == -1) {
            std.debug.assert(err.errno() == sys.EAGAIN);
            return error.Again;
        }
        std.debug.assert(n == @sizeOf(u64));
        // eventfd coalesces signals: put back all but one.
        if (count > 1) {
            const rest = count - 1;
            std.debug.assert(sys.write(self.w, &rest, @sizeOf(u64)) == @sizeOf(u64));
        }
        return;
    }
    var dummy: u8 = undefined;
    const n = sys.recv(self.r, &dummy, 1, 0);
    if (n == -1) {
        const e = err.errno();
        if (e == sys.EAGAIN or e == sys.EWOULDBLOCK or e == sys.EINTR) return error.Again;
        unreachable;
    }
    std.debug.assert(n == 1 and dummy == 0);
}

test "send wait recv" {
    var s = try init();
    defer s.deinit();
    try std.testing.expectError(error.Again, s.wait(0));
    s.send();
    s.send();
    try s.wait(0);
    s.recv();
    try s.wait(0);
    s.recv();
    try std.testing.expectError(error.Again, s.recvFailable());
}
