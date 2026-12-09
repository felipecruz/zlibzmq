// SPDX-License-Identifier: MPL-2.0
//! TCP endpoint addresses (libzmq src/tcp_address.cpp).
//!
//! `TcpAddress.resolve` parses the part of "tcp://..." after the scheme:
//! "host:port", optionally preceded by a source address for connect
//! ("src_host:src_port;host:port"). `toString` gives libzmq's canonical
//! form, "tcp://1.2.3.4:5555" or "tcp://[::1]:5555", used for
//! ZMQ_LAST_ENDPOINT and monitor events.
//!
//! `TcpAddressMask` is the CIDR filter behind ZMQ_TCP_ACCEPT_FILTER.

const std = @import("std");
const sys = @import("sys");
const err = @import("../core/err.zig");
const ip_resolver = @import("ip_resolver.zig");
const ip = @import("ip.zig");

const IpAddr = ip_resolver.IpAddr;
const Resolver = ip_resolver.Resolver;
const Backend = ip_resolver.Backend;

pub const TcpAddress = struct {
    address: IpAddr = IpAddr.zero(),
    source_address: IpAddr = IpAddr.zero(),
    has_src_addr: bool = false,

    /// Longest string `toString` can produce: "tcp://[" host "]:" port.
    pub const max_string_len = "tcp://[".len + ip.max_host_len + "]:".len + 5;

    pub fn init() TcpAddress {
        return .{};
    }

    /// Wraps an address returned by accept/getsockname/getpeername. A
    /// non-IP or truncated address leaves the struct zeroed.
    pub fn fromSockaddr(sa: *const sys.struct_sockaddr, sa_len: sys.socklen_t) TcpAddress {
        std.debug.assert(sa_len > 0);
        var self: TcpAddress = .{};
        const src: [*]const u8 = @ptrCast(sa);
        const fam: c_int = @intCast(sa.sa_family);
        const n: usize = if (fam == sys.AF_INET and sa_len >= @sizeOf(sys.struct_sockaddr_in))
            @sizeOf(sys.struct_sockaddr_in)
        else if (fam == sys.AF_INET6 and sa_len >= @sizeOf(sys.struct_sockaddr_in6))
            @sizeOf(sys.struct_sockaddr_in6)
        else
            0;
        @memcpy(std.mem.asBytes(&self.address)[0..n], src[0..n]);
        return self;
    }

    /// The local (getsockname) or peer (getpeername) address of `fd`.
    /// Null if it cannot be determined.
    pub fn fromSocket(fd: c_int, end: ip.SocketEnd) ?TcpAddress {
        var ss: sys.struct_sockaddr_storage = undefined;
        const len = ip.getSocketAddress(fd, end, &ss);
        if (len == 0) return null;
        return fromSockaddr(@ptrCast(&ss), len);
    }

    /// Parses "host:port" or, for connect, "src_host:src_port;host:port".
    /// `local` selects bind semantics (wildcards, interface names); `ipv6`
    /// allows IPv6 results. See `Resolver.resolve` for errors.
    pub fn resolve(self: *TcpAddress, name: []const u8, local: bool, ipv6: bool) err.Error!void {
        return self.resolveWith(&Backend.default, name, local, ipv6);
    }

    /// `resolve` with replaceable libc lookups (for tests).
    pub fn resolveWith(self: *TcpAddress, backend: *const Backend, name: []const u8, local: bool, ipv6: bool) err.Error!void {
        var rest = name;
        // A ';' separates a source address from the destination.
        if (std.mem.lastIndexOfScalar(u8, name, ';')) |delim| {
            const src_resolver: Resolver = .{
                .options = .{
                    .bindable = true,
                    // Literals only: no DNS lookups and no service names,
                    // whose meaning depends on the socket type.
                    .allow_dns = false,
                    .allow_nic_name = true,
                    .ipv6 = ipv6,
                    .expect_port = true,
                },
                .backend = backend,
            };
            try src_resolver.resolve(&self.source_address, name[0..delim]);
            rest = name[delim + 1 ..];
            self.has_src_addr = true;
        }

        const resolver: Resolver = .{
            .options = .{
                .bindable = local,
                .allow_dns = true,
                .allow_nic_name = local,
                .ipv6 = ipv6,
                .expect_port = true,
            },
            .backend = backend,
        };
        return resolver.resolve(&self.address, rest);
    }

    /// Formats the address as "tcp://host:port" ("tcp://[host]:port" for
    /// IPv6) into `buf`; size it with `max_string_len`. error.Inval if the
    /// address is not IP or getnameinfo fails; error.NoBufs if `buf` is short.
    pub fn toString(self: *const TcpAddress, buf: []u8) err.Error![]u8 {
        const fam = self.address.family();
        if (fam != sys.AF_INET and fam != sys.AF_INET6) return error.Inval;

        // Numeric host only; no service lookup (libzmq commit 1824574).
        var hbuf: [ip.max_host_len]u8 = undefined;
        const rc = sys.getnameinfo(self.addr(), self.addrlen(), &hbuf, hbuf.len, null, 0, sys.NI_NUMERICHOST);
        if (rc != 0) return error.Inval;
        const host = std.mem.sliceTo(&hbuf, 0);

        const port = self.address.port();
        return if (fam == sys.AF_INET6)
            std.fmt.bufPrint(buf, "tcp://[{s}]:{d}", .{ host, port }) catch error.NoBufs
        else
            std.fmt.bufPrint(buf, "tcp://{s}:{d}", .{ host, port }) catch error.NoBufs;
    }

    pub fn family(self: *const TcpAddress) c_int {
        return self.address.family();
    }

    pub fn addr(self: *const TcpAddress) *const sys.struct_sockaddr {
        return self.address.asSockaddr();
    }

    pub fn addrlen(self: *const TcpAddress) sys.socklen_t {
        return self.address.sockaddrLen();
    }

    pub fn srcAddr(self: *const TcpAddress) *const sys.struct_sockaddr {
        return self.source_address.asSockaddr();
    }

    pub fn srcAddrlen(self: *const TcpAddress) sys.socklen_t {
        return self.source_address.sockaddrLen();
    }

    pub fn hasSrcAddr(self: *const TcpAddress) bool {
        return self.has_src_addr;
    }
};

/// An address with a CIDR mask, e.g. "10.0.0.0/8" or "::1" (libzmq
/// tcp_address_mask_t), matched against peers by ZMQ_TCP_ACCEPT_FILTER.
pub const TcpAddressMask = struct {
    network_address: IpAddr = IpAddr.zero(),
    /// Prefix length in bits; -1 until resolved.
    address_mask: c_int = -1,

    /// Parses "address[/bits]". A missing mask means the full address
    /// (/32 or /128); "/" with nothing after it is an error. Only literal
    /// addresses are accepted.
    pub fn resolve(self: *TcpAddressMask, name: []const u8, ipv6: bool) err.Error!void {
        var addr_str = name;
        var mask_str: ?[]const u8 = null;
        if (std.mem.lastIndexOfScalar(u8, name, '/')) |delim| {
            addr_str = name[0..delim];
            mask_str = name[delim + 1 ..];
            if (mask_str.?.len == 0) return error.Inval;
        }

        const resolver: Resolver = .init(.{ .ipv6 = ipv6 });
        try resolver.resolve(&self.network_address, addr_str);

        const full_mask: c_int = if (self.network_address.family() == sys.AF_INET6) 128 else 32;
        const m = mask_str orelse {
            self.address_mask = full_mask;
            return;
        };
        if (std.mem.eql(u8, m, "0")) {
            self.address_mask = 0;
            return;
        }
        // strtol(): leading digits count, the rest is ignored.
        const mask = ip_resolver.atoi(m);
        if (mask < 1 or mask > full_mask) return error.Inval;
        self.address_mask = mask;
    }

    /// True if `sa` (a peer address) is inside this network.
    pub fn matchAddress(self: *const TcpAddressMask, sa: *const sys.struct_sockaddr, sa_len: sys.socklen_t) bool {
        std.debug.assert(self.address_mask != -1 and sa_len >= @sizeOf(sys.struct_sockaddr));
        if (sa.sa_family != self.network_address.generic.sa_family) return false;
        if (self.address_mask == 0) return true;

        var ours: []const u8 = undefined;
        var theirs: []const u8 = undefined;
        if (sa.sa_family == sys.AF_INET6) {
            std.debug.assert(sa_len == @sizeOf(sys.struct_sockaddr_in6));
            const in6: *const sys.struct_sockaddr_in6 = @ptrCast(@alignCast(sa));
            theirs = std.mem.asBytes(&in6.sin6_addr);
            ours = std.mem.asBytes(&self.network_address.ipv6.sin6_addr);
        } else {
            std.debug.assert(sa_len == @sizeOf(sys.struct_sockaddr_in));
            const in4: *const sys.struct_sockaddr_in = @ptrCast(@alignCast(sa));
            theirs = std.mem.asBytes(&in4.sin_addr);
            ours = std.mem.asBytes(&self.network_address.ipv4.sin_addr);
        }
        const mask: usize = @min(@as(usize, @intCast(self.address_mask)), ours.len * 8);

        const full_bytes = mask / 8;
        if (!std.mem.eql(u8, ours[0..full_bytes], theirs[0..full_bytes])) return false;
        const bits: u3 = @intCast(mask % 8);
        if (bits != 0) {
            const last: u8 = @as(u8, 0xff) << @intCast(8 - @as(u4, bits));
            if (theirs[full_bytes] & last != ours[full_bytes] & last) return false;
        }
        return true;
    }
};

// ---------------------------------------------------------------------------

const testing = std.testing;

fn expectRoundTrip(name: []const u8, local: bool, ipv6: bool, expected: []const u8) !void {
    var a: TcpAddress = .init();
    try a.resolve(name, local, ipv6);
    var buf: [TcpAddress.max_string_len]u8 = undefined;
    try testing.expectEqualStrings(expected, try a.toString(&buf));
}

fn ipv6Available() bool {
    const s = sys.socket(sys.AF_INET6, sys.SOCK_STREAM, sys.IPPROTO_TCP);
    if (s == -1) return false;
    defer _ = sys.close(s);
    var a: TcpAddress = .init();
    a.resolve("[::1]:0", true, true) catch return false;
    ip.bind(s, a.addr(), a.addrlen()) catch return false;
    return true;
}

test "ipv4 parse and toString" {
    try expectRoundTrip("127.0.0.1:5555", false, false, "tcp://127.0.0.1:5555");
    try expectRoundTrip("1.2.3.4:65535", true, false, "tcp://1.2.3.4:65535");
    try expectRoundTrip("*:*", true, false, "tcp://0.0.0.0:0");
    try expectRoundTrip("*:5555", true, false, "tcp://0.0.0.0:5555");
    try expectRoundTrip("[10.0.0.1]:80", false, false, "tcp://10.0.0.1:80");

    var a: TcpAddress = .init();
    try a.resolve("127.0.0.1:1", false, false);
    try testing.expectEqual(sys.AF_INET, a.family());
    try testing.expect(!a.hasSrcAddr());
    // Wildcards are for bind only; malformed input is rejected.
    try testing.expectError(error.Inval, a.resolve("*:5555", false, false));
    try testing.expectError(error.Inval, a.resolve("127.0.0.1:*", false, false));
    try testing.expectError(error.Inval, a.resolve("127.0.0.1", false, false));
    try testing.expectError(error.Inval, a.resolve("127.0.0.1:bad", false, false));
    try testing.expectError(error.NoDev, a.resolve("999.0.0.1:1", true, false));
}

test "ipv6 parse and toString" {
    if (!ipv6Available()) return error.SkipZigTest;
    try expectRoundTrip("[::1]:5555", false, true, "tcp://[::1]:5555");
    try expectRoundTrip("*:*", true, true, "tcp://[::]:0");
    // IPv4 literals map into IPv6 when ipv6 is on.
    try expectRoundTrip("127.0.0.1:80", false, true, "tcp://[::ffff:127.0.0.1]:80");
    var a: TcpAddress = .init();
    try testing.expectError(error.Inval, a.resolve("[::1]:80", false, false));
}

test "source address" {
    var a: TcpAddress = .init();
    try a.resolve("127.0.0.1:5556;127.0.0.1:5555", false, false);
    try testing.expect(a.hasSrcAddr());
    var buf: [TcpAddress.max_string_len]u8 = undefined;
    try testing.expectEqualStrings("tcp://127.0.0.1:5555", try a.toString(&buf));
    const src: TcpAddress = .fromSockaddr(a.srcAddr(), a.srcAddrlen());
    try testing.expectEqualStrings("tcp://127.0.0.1:5556", try src.toString(&buf));

    // The source accepts wildcards (it is bound), but never DNS names.
    var b: TcpAddress = .init();
    try b.resolve("*:*;127.0.0.1:5555", false, false);
    const bsrc: TcpAddress = .fromSockaddr(b.srcAddr(), b.srcAddrlen());
    try testing.expectEqualStrings("tcp://0.0.0.0:0", try bsrc.toString(&buf));
    var c: TcpAddress = .init();
    try testing.expectError(error.NoDev, c.resolve("localhost:1;127.0.0.1:5555", false, false));
}

test "toString errors" {
    var buf: [TcpAddress.max_string_len]u8 = undefined;
    try testing.expectError(error.Inval, TcpAddress.init().toString(&buf));
    var a: TcpAddress = .init();
    try a.resolve("127.0.0.1:5555", false, false);
    var small: [10]u8 = undefined;
    try testing.expectError(error.NoBufs, a.toString(&small));
}

test "address mask" {
    var m: TcpAddressMask = .{};
    try m.resolve("10.1.0.0/16", false);
    var a: TcpAddress = .init();
    try a.resolve("10.1.200.3:1", false, false);
    try testing.expect(m.matchAddress(a.addr(), a.addrlen()));
    try a.resolve("10.2.0.1:1", false, false);
    try testing.expect(!m.matchAddress(a.addr(), a.addrlen()));

    // Partial byte: /12 covers 10.0.0.0 - 10.15.255.255.
    try m.resolve("10.0.0.0/12", false);
    try a.resolve("10.15.1.1:1", false, false);
    try testing.expect(m.matchAddress(a.addr(), a.addrlen()));
    try a.resolve("10.16.1.1:1", false, false);
    try testing.expect(!m.matchAddress(a.addr(), a.addrlen()));

    // No mask: exact match. /0: everything of the family.
    try m.resolve("127.0.0.1", false);
    try testing.expectEqual(@as(c_int, 32), m.address_mask);
    try m.resolve("1.2.3.4/0", false);
    try testing.expect(m.matchAddress(a.addr(), a.addrlen()));

    try testing.expectError(error.Inval, m.resolve("127.0.0.1/", false));
    try testing.expectError(error.Inval, m.resolve("127.0.0.1/33", false));
    try testing.expectError(error.Inval, m.resolve("localhost/8", false));
}
