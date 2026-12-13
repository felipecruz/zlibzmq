// SPDX-License-Identifier: MPL-2.0
//! A connect endpoint as given by the user (libzmq's address_t), kept by
//! the session for reconnects. TCP names are resolved by the connecter on
//! every attempt, so DNS changes are picked up; UDP addresses are
//! resolved once, by zmq_bind / zmq_connect.

const std = @import("std");
const UdpAddress = @import("udp_address.zig").UdpAddress;

pub const Protocol = enum { tcp, ipc, udp, ws, wss, vsock };

pub const Address = struct {
    allocator: std.mem.Allocator,
    protocol: Protocol,
    /// The part after "://" (owned).
    address: []u8,
    /// The resolved address (udp only).
    udp: UdpAddress = .{},

    pub fn create(allocator: std.mem.Allocator, protocol: Protocol, address: []const u8) error{NoMem}!*Address {
        const self = allocator.create(Address) catch return error.NoMem;
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .protocol = protocol,
            .address = allocator.dupe(u8, address) catch return error.NoMem,
        };
        return self;
    }

    pub fn destroy(self: *Address) void {
        self.allocator.free(self.address);
        self.allocator.destroy(self);
    }

    /// "protocol://address" (caller frees).
    pub fn toString(self: *const Address, allocator: std.mem.Allocator) error{NoMem}![]u8 {
        return std.fmt.allocPrint(allocator, "{s}://{s}", .{ @tagName(self.protocol), self.address }) catch error.NoMem;
    }
};
