// SPDX-License-Identifier: MPL-2.0
//! Monotonic clock.

const std = @import("std");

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

test "monotonic" {
    const a = nowUs();
    const b = nowUs();
    try std.testing.expect(b >= a);
}
