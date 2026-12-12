// SPDX-License-Identifier: MPL-2.0
//! Cryptographically secure random bytes from the OS.

const std = @import("std");
const builtin = @import("builtin");
const sys = @import("sys");

pub fn bytes(buf: []u8) void {
    switch (builtin.os.tag) {
        .macos => sys.arc4random_buf(buf.ptr, buf.len),
        .linux => {
            var filled: usize = 0;
            while (filled < buf.len) {
                const n = sys.getrandom(buf[filled..].ptr, buf.len - filled, 0);
                if (n < 0) switch (std.c.errno(n)) {
                    .INTR => continue,
                    // No secure fallback; spinning or continuing would be worse.
                    else => |e| std.debug.panic("getrandom: {t}", .{e}),
                };
                filled += @intCast(n);
            }
        },
        else => @compileError("unsupported OS"),
    }
}

pub fn int(comptime T: type) T {
    var v: T = undefined;
    bytes(std.mem.asBytes(&v));
    return v;
}
