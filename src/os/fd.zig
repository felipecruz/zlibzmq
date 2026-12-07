// SPDX-License-Identifier: MPL-2.0
//! File-descriptor helpers over libc.

const std = @import("std");
const builtin = @import("builtin");
const sys = @import("sys");
const err = @import("../core/err.zig");

pub const Fd = c_int;
pub const retired: Fd = -1;

pub fn setNonBlocking(fd: Fd) err.Error!void {
    const flags = sys.fcntl(fd, sys.F_GETFL, @as(c_int, 0));
    if (flags == -1) return err.lastError();
    if (sys.fcntl(fd, sys.F_SETFL, flags | sys.O_NONBLOCK) == -1) return err.lastError();
}

pub fn setCloseOnExec(fd: Fd) err.Error!void {
    if (sys.fcntl(fd, sys.F_SETFD, @as(c_int, sys.FD_CLOEXEC)) == -1) return err.lastError();
}

/// Closes `fd`, retrying for a short while if the descriptor is busy.
pub fn close(fd: Fd) void {
    std.debug.assert(fd != retired);
    _ = sys.close(fd);
}

/// Waits until `fd` is readable. `timeout_ms` < 0 waits forever.
/// Returns error.Again on timeout, error.Intr if interrupted.
pub fn waitReadable(fd: Fd, timeout_ms: c_int) err.Error!void {
    var pfd: sys.struct_pollfd = .{ .fd = fd, .events = sys.POLLIN, .revents = 0 };
    const rc = sys.poll(&pfd, 1, timeout_ms);
    if (rc < 0) return err.lastError();
    if (rc == 0) return error.Again;
}

pub const Pair = struct { r: Fd, w: Fd };

/// Creates a non-blocking, close-on-exec descriptor pair used for wakeups:
/// a single eventfd on Linux (r == w), a UNIX socketpair elsewhere.
pub fn makePair() err.Error!Pair {
    if (builtin.os.tag == .linux) {
        const fd = sys.eventfd(0, sys.EFD_CLOEXEC | sys.EFD_NONBLOCK);
        if (fd == -1) return err.lastError();
        return .{ .r = fd, .w = fd };
    }
    var sv: [2]c_int = undefined;
    if (sys.socketpair(sys.AF_UNIX, sys.SOCK_STREAM, 0, &sv) == -1) return err.lastError();
    errdefer {
        close(sv[0]);
        close(sv[1]);
    }
    for (sv) |fd| {
        try setCloseOnExec(fd);
        try setNonBlocking(fd);
    }
    return .{ .r = sv[0], .w = sv[1] };
}
