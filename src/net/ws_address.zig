// SPDX-License-Identifier: MPL-2.0
//! ws:// endpoint addresses (libzmq src/ws_address.cpp): "host:port" with
//! an optional "/path", which defaults to "/". The host and port are
//! resolved like TCP; the host as written goes in the Host header.

const std = @import("std");

pub const WsUri = struct {
    /// "host:port", for the TCP connection.
    host_port: []const u8,
    /// "host", for the Host header.
    host: []const u8,
    /// "/path", or "/".
    path: []const u8,
};

/// Splits "host:port/path"; null without a port.
pub fn parse(address: []const u8) ?WsUri {
    // Host names and IP literals (also [IPv6]) contain no '/'.
    const path_start = std.mem.indexOfScalar(u8, address, '/') orelse address.len;
    const host_port = address[0..path_start];
    const colon = std.mem.lastIndexOfScalar(u8, host_port, ':') orelse return null;
    return .{
        .host_port = host_port,
        .host = host_port[0..colon],
        .path = if (path_start < address.len) address[path_start..] else "/",
    };
}

test parse {
    const a = parse("127.0.0.1:5555/roundtrip").?;
    try std.testing.expectEqualStrings("127.0.0.1:5555", a.host_port);
    try std.testing.expectEqualStrings("127.0.0.1", a.host);
    try std.testing.expectEqualStrings("/roundtrip", a.path);
    const b = parse("[::1]:80").?;
    try std.testing.expectEqualStrings("[::1]", b.host);
    try std.testing.expectEqualStrings("/", b.path);
    try std.testing.expect(parse("localhost/x") == null);
}
