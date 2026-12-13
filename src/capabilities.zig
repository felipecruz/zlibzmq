// SPDX-License-Identifier: MPL-2.0
//! zmq_has() capabilities. Keep in sync with conformance/platform.hpp, which
//! tells the upstream test_capabilities what to expect.

const std = @import("std");
const build_options = @import("build_options");

/// As libzmq spells them: the WebSocket transports in capitals ("WS",
/// "WSS"), unlike the other protocol names.
const supported = [_][]const u8{ "ipc", "curve", "WS" };

pub fn has(capability: []const u8) bool {
    if (@import("net/vsock_address.zig").supported and std.mem.eql(u8, capability, "vsock")) return true;
    if (build_options.wss and std.mem.eql(u8, capability, "WSS")) return true;
    if (build_options.draft and std.mem.eql(u8, capability, "draft")) return true;
    for (supported) |name| {
        if (std.mem.eql(u8, name, capability)) return true;
    }
    return false;
}

test "capability names as libzmq spells them" {
    try std.testing.expect(has("ipc"));
    try std.testing.expect(has("curve"));
    try std.testing.expect(has("WS"));
    // libzmq answers "WS"/"WSS" only, not the lowercase protocol names.
    try std.testing.expect(!has("ws"));
    try std.testing.expect(!has("wss"));
    try std.testing.expectEqual(build_options.wss, has("WSS"));
}
