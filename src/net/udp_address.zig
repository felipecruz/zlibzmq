// SPDX-License-Identifier: MPL-2.0
//! UDP endpoint addresses (libzmq src/udp_address.cpp).
//!
//! The part of "udp://..." after the scheme is "host:port", or
//! "iface;mcast_group:port" to pick the interface for multicast. Without
//! an interface, a unicast address is where to bind (DISH, DGRAM) or where
//! to send (RADIO); a multicast address is the group, with ANY as the
//! bind address.

const std = @import("std");
const sys = @import("sys");
const err = @import("../core/err.zig");
const ip_resolver = @import("ip_resolver.zig");

const IpAddr = ip_resolver.IpAddr;
const Resolver = ip_resolver.Resolver;

pub const UdpAddress = struct {
    bind_address: IpAddr = IpAddr.any(sys.AF_INET),
    /// Interface index for IPv6 multicast: 0 for any, -1 if unknown.
    bind_interface: c_int = -1,
    target_address: IpAddr = IpAddr.any(sys.AF_INET),
    is_multicast: bool = false,

    /// `bind`: the address is for receiving (DISH, DGRAM).
    pub fn resolve(self: *UdpAddress, name_in: []const u8, bind: bool, ipv6: bool) err.Error!void {
        var name = name_in;
        var has_interface = false;

        // "iface;address:port": the interface to use for multicast.
        if (std.mem.lastIndexOfScalar(u8, name, ';')) |delim| {
            const src_name = name[0..delim];
            // Literals and interface names only: no DNS lookups.
            const src_resolver: Resolver = .init(.{ .bindable = true, .allow_nic_name = true, .ipv6 = ipv6 });
            try src_resolver.resolve(&self.bind_address, src_name);
            // A multicast address makes no sense as a source.
            if (self.bind_address.isMulticast()) return error.Inval;

            // IPv6 multicast binds by interface index, which can only be
            // had from an interface name.
            if (std.mem.eql(u8, src_name, "*")) {
                self.bind_interface = 0;
            } else {
                var buf: [sys.IF_NAMESIZE]u8 = undefined;
                const index: c_uint = if (src_name.len < buf.len) blk: {
                    @memcpy(buf[0..src_name.len], src_name);
                    buf[src_name.len] = 0;
                    break :blk sys.if_nametoindex(@ptrCast(&buf));
                } else 0;
                self.bind_interface = if (index == 0) -1 else @intCast(index);
            }
            has_interface = true;
            name = name[delim + 1 ..];
        }

        const resolver: Resolver = .init(.{ .bindable = bind, .allow_dns = true, .allow_nic_name = bind, .expect_port = true, .ipv6 = ipv6 });
        try resolver.resolve(&self.target_address, name);
        self.is_multicast = self.target_address.isMulticast();
        const port = self.target_address.port();

        if (has_interface) {
            // An interface only goes with a multicast group.
            if (!self.is_multicast) return error.Inval;
            self.bind_address.setPort(port);
        } else if (self.is_multicast or !bind) {
            // The target is where to send to (or the group): bind to ANY.
            self.bind_address = IpAddr.any(self.target_address.family());
            self.bind_address.setPort(port);
            self.bind_interface = 0;
        } else {
            // A unicast address to bind to; there is no target.
            self.bind_address = self.target_address;
        }

        if (self.bind_address.family() != self.target_address.family()) return error.Inval;
        // IPv6 multicast needs an interface index: it can't bind by address.
        if (ipv6 and self.is_multicast and self.bind_interface < 0) return error.NoDev;
    }

    pub fn family(self: *const UdpAddress) c_int {
        return self.bind_address.family();
    }
};

const testing = std.testing;

test "unicast bind and connect" {
    var a: UdpAddress = .{};
    try a.resolve("127.0.0.1:5556", true, false);
    try testing.expect(!a.is_multicast);
    try testing.expectEqual(@as(u16, 5556), a.bind_address.port());

    var b: UdpAddress = .{};
    try b.resolve("*:5556", true, false);
    try testing.expectEqual(@as(u32, 0), b.bind_address.ipv4.sin_addr.s_addr);

    var r: UdpAddress = .{};
    try r.resolve("127.0.0.1:5556", false, false);
    try testing.expectEqual(@as(u32, 0), r.bind_address.ipv4.sin_addr.s_addr);
    try testing.expectEqual(@as(u16, 5556), r.target_address.port());
}

test "multicast" {
    var a: UdpAddress = .{};
    try a.resolve("239.0.0.1:5555", true, false);
    try testing.expect(a.is_multicast);
    try testing.expectEqual(@as(u32, 0), a.bind_address.ipv4.sin_addr.s_addr);
    try testing.expectEqual(@as(u16, 5555), a.bind_address.port());

    var b: UdpAddress = .{};
    try b.resolve("127.0.0.1;239.0.0.1:5555", false, false);
    try testing.expectEqual(@as(u16, 5555), b.bind_address.port());
    try testing.expect(b.bind_address.ipv4.sin_addr.s_addr != 0);

    // An interface needs a multicast group; a group can't be the source.
    var c: UdpAddress = .{};
    try testing.expectError(error.Inval, c.resolve("127.0.0.1;127.0.0.2:5555", false, false));
    try testing.expectError(error.Inval, c.resolve("239.0.0.2;239.0.0.1:5555", false, false));
    // IPv6 multicast through an interface given by address, not name.
    try testing.expectError(error.NoDev, c.resolve("::1;[ff02::1]:5555", true, true));
    var d: UdpAddress = .{};
    try d.resolve("*;[ff02::1]:5555", true, true);
    try testing.expectEqual(@as(c_int, 0), d.bind_interface);
}
