// SPDX-License-Identifier: MPL-2.0
//! The two ends of a connection, as reported in monitor events (libzmq's
//! endpoint_uri_pair_t).

const std = @import("std");

pub const Kind = enum { none, bind, connect };

pub const EndpointPair = struct {
    local: []const u8 = "",
    remote: []const u8 = "",
    kind: Kind = .none,

    /// The user-facing endpoint: what was bound, or what was connected to.
    pub fn identifier(self: EndpointPair) []const u8 {
        return if (self.kind == .bind) self.local else self.remote;
    }

    /// A TCP connection to itself (connect to an ephemeral port that
    /// happens to be our own source port).
    pub fn clash(self: EndpointPair) bool {
        return std.mem.eql(u8, self.local, self.remote);
    }

    pub fn unconnectedBind(endpoint: []const u8) EndpointPair {
        return .{ .local = endpoint, .kind = .bind };
    }

    pub fn unconnectedConnect(endpoint: []const u8) EndpointPair {
        return .{ .remote = endpoint, .kind = .connect };
    }
};
