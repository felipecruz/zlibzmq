// SPDX-License-Identifier: MPL-2.0
//! Monotonic clock.

const std = @import("std");
const builtin = @import("builtin");

fn nowNs() u64 {
    var ts: std.c.timespec = undefined;
    const rc = std.c.clock_gettime(.MONOTONIC, &ts);
    std.debug.assert(rc == 0);
    return @as(u64, @intCast(ts.sec)) * std.time.ns_per_s + @as(u64, @intCast(ts.nsec));
}

pub fn nowUs() u64 {
    return nowNs() / std.time.ns_per_us;
}

pub fn nowMs() u64 {
    return nowNs() / std.time.ns_per_ms;
}

/// A cheap, roughly monotonic tick count for throttling, as libzmq's
/// clock_t::rdtsc: the time-stamp counter on x86 (a few cycles, where
/// clock_gettime costs tens of nanoseconds), nanoseconds elsewhere. It can
/// jump backwards when a thread migrates between cores.
pub fn ticks() u64 {
    switch (builtin.cpu.arch) {
        .x86, .x86_64 => {
            var low: u32 = undefined;
            var high: u32 = undefined;
            asm volatile ("rdtsc"
                : [low] "={eax}" (low),
                  [high] "={edx}" (high),
            );
            return @as(u64, high) << 32 | low;
        },
        else => return nowNs(),
    }
}

test "ticks advance" {
    const a = ticks();
    std.Thread.yield() catch {};
    try std.testing.expect(ticks() != a);
}

test "monotonic" {
    const a = nowUs();
    const b = nowUs();
    try std.testing.expect(b >= a);
}
