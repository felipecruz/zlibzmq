// SPDX-License-Identifier: MPL-2.0
//! pthread-backed mutex and condition variable.
//! (Zig 0.17 moved std's primitives behind std.Io; the core avoids std.Io.)

const std = @import("std");
const pc = std.c;
const sys = @import("sys");

pub const Mutex = struct {
    inner: pc.pthread_mutex_t = .{},

    pub fn lock(self: *Mutex) void {
        std.debug.assert(pc.pthread_mutex_lock(&self.inner) == .SUCCESS);
    }

    pub fn tryLock(self: *Mutex) bool {
        return pc.pthread_mutex_trylock(&self.inner) == .SUCCESS;
    }

    pub fn unlock(self: *Mutex) void {
        std.debug.assert(pc.pthread_mutex_unlock(&self.inner) == .SUCCESS);
    }

    pub fn deinit(self: *Mutex) void {
        _ = pc.pthread_mutex_destroy(&self.inner);
    }

    /// A mutex the owning thread may lock again (libzmq's mutex_t always is).
    /// Waiting on a condition with it releases one level only.
    pub fn initRecursive(self: *Mutex) void {
        var attr: sys.pthread_mutexattr_t = undefined;
        std.debug.assert(sys.pthread_mutexattr_init(&attr) == 0);
        defer _ = sys.pthread_mutexattr_destroy(&attr);
        std.debug.assert(sys.pthread_mutexattr_settype(&attr, sys.PTHREAD_MUTEX_RECURSIVE) == 0);
        std.debug.assert(sys.pthread_mutex_init(@ptrCast(&self.inner), &attr) == 0);
    }
};

pub const Condition = struct {
    inner: pc.pthread_cond_t = .{},

    pub fn wait(self: *Condition, mutex: *Mutex) void {
        std.debug.assert(pc.pthread_cond_wait(&self.inner, &mutex.inner) == .SUCCESS);
    }

    /// Waits up to `timeout_ms` (-1 = forever). Returns false on timeout.
    pub fn timedWait(self: *Condition, mutex: *Mutex, timeout_ms: i32) bool {
        if (timeout_ms < 0) {
            self.wait(mutex);
            return true;
        }
        var now: pc.timespec = undefined;
        std.debug.assert(pc.clock_gettime(.REALTIME, &now) == 0);
        const ns_total = @as(i64, now.nsec) + @as(i64, @rem(timeout_ms, 1000)) * std.time.ns_per_ms;
        const deadline: pc.timespec = .{
            .sec = now.sec + @divTrunc(timeout_ms, 1000) + @as(@TypeOf(now.sec), @intCast(@divTrunc(ns_total, std.time.ns_per_s))),
            .nsec = @intCast(@rem(ns_total, std.time.ns_per_s)),
        };
        return switch (pc.pthread_cond_timedwait(&self.inner, &mutex.inner, &deadline)) {
            .SUCCESS => true,
            .TIMEDOUT => false,
            else => unreachable,
        };
    }

    pub fn signal(self: *Condition) void {
        _ = pc.pthread_cond_signal(&self.inner);
    }

    pub fn broadcast(self: *Condition) void {
        _ = pc.pthread_cond_broadcast(&self.inner);
    }

    pub fn deinit(self: *Condition) void {
        _ = pc.pthread_cond_destroy(&self.inner);
    }
};

test "mutex try lock" {
    var m: Mutex = .{};
    m.lock();
    try std.testing.expect(!m.tryLock());
    m.unlock();
    try std.testing.expect(m.tryLock());
    m.unlock();
}

test "condition timeout" {
    var m: Mutex = .{};
    var cv: Condition = .{};
    m.lock();
    defer m.unlock();
    try std.testing.expect(!cv.timedWait(&m, 10));
}

test "recursive mutex" {
    comptime std.debug.assert(@sizeOf(pc.pthread_mutex_t) == @sizeOf(sys.pthread_mutex_t));
    var m: Mutex = .{};
    m.initRecursive();
    defer m.deinit();
    m.lock();
    m.lock();
    m.unlock();
    m.unlock();
}
