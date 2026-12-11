// SPDX-License-Identifier: MPL-2.0
//! zmq_has() capabilities. Keep in sync with conformance/platform.hpp, which
//! tells the upstream test_capabilities what to expect.

const std = @import("std");
const build_options = @import("build_options");

const supported = [_][]const u8{ "ipc", "curve" };

pub fn has(capability: []const u8) bool {
    if (build_options.draft and std.mem.eql(u8, capability, "draft")) return true;
    for (supported) |name| {
        if (std.mem.eql(u8, name, capability)) return true;
    }
    return false;
}
