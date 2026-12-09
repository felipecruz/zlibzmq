// SPDX-License-Identifier: MPL-2.0
//! IP address resolution (libzmq src/ip_resolver.cpp).
//!
//! `Resolver.resolve` turns strings such as "*:5555", "127.0.0.1:0",
//! "[::1]:80", "[fe80::1%eth0]:80", "eth0:5555" or "example.com:80" into an
//! `IpAddr`. Which forms are accepted is controlled by `Options`, exactly as
//! libzmq's ip_resolver_options_t does.
//!
//! The libc lookups (getaddrinfo, getifaddrs, if_nametoindex) go through a
//! `Backend` table so that tests can replace them, like libzmq's unit tests
//! override the virtual do_getaddrinfo/do_if_nametoindex.

const std = @import("std");
const builtin = @import("builtin");
const sys = @import("sys");
const err = @import("../core/err.zig");

/// A socket address of either IP family (libzmq ip_addr_t).
pub const IpAddr = extern union {
    generic: sys.struct_sockaddr,
    ipv4: sys.struct_sockaddr_in,
    ipv6: sys.struct_sockaddr_in6,

    pub fn zero() IpAddr {
        return std.mem.zeroes(IpAddr);
    }

    pub fn family(self: *const IpAddr) c_int {
        return @intCast(self.generic.sa_family);
    }

    pub fn isMulticast(self: *const IpAddr) bool {
        if (self.family() == sys.AF_INET) {
            // IPv4 multicast: 224.0.0.0 - 239.255.255.255 (MSBs 1110).
            const a = std.mem.bigToNative(u32, self.ipv4.sin_addr.s_addr);
            return a & 0xf000_0000 == 0xe000_0000;
        }
        // IPv6 multicast: ff00::/8.
        return std.mem.asBytes(&self.ipv6.sin6_addr)[0] == 0xff;
    }

    pub fn port(self: *const IpAddr) u16 {
        if (self.family() == sys.AF_INET6) return std.mem.bigToNative(u16, self.ipv6.sin6_port);
        return std.mem.bigToNative(u16, self.ipv4.sin_port);
    }

    pub fn setPort(self: *IpAddr, p: u16) void {
        if (self.family() == sys.AF_INET6) {
            self.ipv6.sin6_port = std.mem.nativeToBig(u16, p);
        } else {
            self.ipv4.sin_port = std.mem.nativeToBig(u16, p);
        }
    }

    pub fn asSockaddr(self: *const IpAddr) *const sys.struct_sockaddr {
        return &self.generic;
    }

    pub fn sockaddrLen(self: *const IpAddr) sys.socklen_t {
        return if (self.family() == sys.AF_INET6) @sizeOf(sys.struct_sockaddr_in6) else @sizeOf(sys.struct_sockaddr_in);
    }

    /// The wildcard ("ANY") address of `fam` (AF_INET or AF_INET6), port 0.
    pub fn any(fam: c_int) IpAddr {
        var addr = zero();
        switch (fam) {
            sys.AF_INET => {
                addr.ipv4.sin_family = @intCast(sys.AF_INET);
                addr.ipv4.sin_addr.s_addr = 0; // INADDR_ANY
            },
            sys.AF_INET6 => {
                // in6addr_any is all zeros, which zero() already gave us.
                addr.ipv6.sin6_family = @intCast(sys.AF_INET6);
            },
            else => unreachable, // unsupported address family
        }
        return addr;
    }
};

/// What `Resolver.resolve` accepts (libzmq ip_resolver_options_t).
pub const Options = struct {
    /// The address is for bind(): "*" means ANY, ":*" means any port, and a
    /// failed lookup reports ENODEV instead of EINVAL.
    bindable: bool = false,
    /// The host part may be a network interface name ("eth0").
    allow_nic_name: bool = false,
    /// Resolve to IPv6 (IPv4 literals become IPv4-mapped IPv6).
    ipv6: bool = false,
    /// The name ends with ":port" (port may be "*" or "0").
    expect_port: bool = false,
    /// Host names may be looked up via DNS; otherwise only literals.
    allow_dns: bool = false,
    /// Anything after the first '/' in the host part is ignored (ws://).
    allow_path: bool = false,
};

/// libc lookups used by the resolver; replaceable in tests.
pub const Backend = struct {
    getaddrinfo: *const fn (node: ?[*:0]const u8, service: ?[*:0]const u8, hints: *const sys.struct_addrinfo, res: *?*sys.struct_addrinfo) c_int = realGetaddrinfo,
    freeaddrinfo: *const fn (res: *sys.struct_addrinfo) void = realFreeaddrinfo,
    if_nametoindex: *const fn (ifname: [*:0]const u8) c_uint = realIfNametoindex,
    /// Returns 0 or -1 with errno set, like getifaddrs(3).
    getifaddrs: *const fn (res: *?*sys.struct_ifaddrs) c_int = realGetifaddrs,
    freeifaddrs: *const fn (ifa: *sys.struct_ifaddrs) void = realFreeifaddrs,

    pub const default: Backend = .{};

    pub fn realGetaddrinfo(node: ?[*:0]const u8, service: ?[*:0]const u8, hints: *const sys.struct_addrinfo, res: *?*sys.struct_addrinfo) c_int {
        var out: [*c]sys.struct_addrinfo = null;
        const rc = sys.getaddrinfo(node, service, hints, &out);
        res.* = out;
        return rc;
    }

    pub fn realFreeaddrinfo(res: *sys.struct_addrinfo) void {
        sys.freeaddrinfo(res);
    }

    pub fn realIfNametoindex(ifname: [*:0]const u8) c_uint {
        return sys.if_nametoindex(ifname);
    }

    pub fn realGetifaddrs(res: *?*sys.struct_ifaddrs) c_int {
        var out: [*c]sys.struct_ifaddrs = null;
        const rc = sys.getifaddrs(&out);
        res.* = out;
        return rc;
    }

    pub fn realFreeifaddrs(ifa: *sys.struct_ifaddrs) void {
        sys.freeifaddrs(ifa);
    }
};

/// Longest host string handed to getaddrinfo. Longer names cannot be valid
/// literals or DNS names (max 253 chars), so they fail like a failed lookup.
const max_host_len = 1024;

/// C's atoi(): leading whitespace, optional sign, digits; stops at the first
/// non-digit. libzmq relies on that leniency ("567bad" is port 567).
pub fn atoi(s: []const u8) c_int {
    var i: usize = 0;
    while (i < s.len and std.ascii.isWhitespace(s[i])) i += 1;
    var negative = false;
    if (i < s.len and (s[i] == '+' or s[i] == '-')) {
        negative = s[i] == '-';
        i += 1;
    }
    // Overflow is undefined in C; wrap rather than trap.
    var v: c_int = 0;
    while (i < s.len and std.ascii.isDigit(s[i])) : (i += 1) {
        v = v *% 10 +% @as(c_int, s[i] - '0');
    }
    return if (negative) 0 -% v else v;
}

pub const Resolver = struct {
    options: Options,
    backend: *const Backend = &Backend.default,

    pub fn init(options: Options) Resolver {
        return .{ .options = options };
    }

    /// Resolves `name` into `ip_addr`. Errors: Inval (malformed name, or an
    /// unresolvable one for a non-bindable address), NoDev (unresolvable
    /// bindable address or unknown interface), NoMem.
    pub fn resolve(self: *const Resolver, ip_addr: *IpAddr, name: []const u8) err.Error!void {
        var addr: []const u8 = name;
        var port: u16 = 0;

        if (self.options.expect_port) {
            // 'addr:port'. Use the last colon: IPv6 addresses contain colons.
            const delim = std.mem.lastIndexOfScalar(u8, name, ':') orelse return error.Inval;
            addr = name[0..delim];
            const port_str = name[delim + 1 ..];

            if (std.mem.eql(u8, port_str, "*")) {
                // Port 0 lets the OS pick, which only makes sense for bind.
                if (!self.options.bindable) return error.Inval;
                port = 0;
            } else if (std.mem.eql(u8, port_str, "0")) {
                // "0" is "*" for bind; for connect it means port 0.
                port = 0;
            } else {
                // Like libzmq: atoi truncated to 16 bits; 0 is invalid here.
                port = @truncate(@as(c_uint, @bitCast(atoi(port_str))));
                if (port == 0) return error.Inval;
            }
        }

        // With a path allowed (ws://host:port/path), drop it.
        if (self.options.allow_path) {
            if (std.mem.indexOfScalar(u8, addr, '/')) |pos| addr = addr[0..pos];
        }

        // Strip [] around the address: they separate IPv6 colons from the port.
        if (addr.len >= 2 and addr[0] == '[' and addr[addr.len - 1] == ']') {
            addr = addr[1 .. addr.len - 1];
        }

        // An interface name or zone id after '%' (RFC 4007).
        var zone_id: u32 = 0;
        if (std.mem.lastIndexOfScalar(u8, addr, '%')) |pos| {
            const if_str = addr[pos + 1 ..];
            if (if_str.len == 0) return error.Inval;
            addr = addr[0..pos];

            if (std.ascii.isAlphabetic(if_str[0])) {
                var buf: [max_host_len + 1]u8 = undefined;
                if (toCString(&buf, if_str)) |z| zone_id = self.backend.if_nametoindex(z);
            } else {
                zone_id = @bitCast(atoi(if_str));
            }
            if (zone_id == 0) return error.Inval;
        }

        var resolved = false;

        if (self.options.bindable and std.mem.eql(u8, addr, "*")) {
            ip_addr.* = IpAddr.any(if (self.options.ipv6) sys.AF_INET6 else sys.AF_INET);
            resolved = true;
        }

        if (!resolved and self.options.allow_nic_name) {
            if (self.resolveNicName(ip_addr, addr)) {
                resolved = true;
            } else |e| {
                // Not an interface name: fall through to address parsing.
                if (e != error.NoDev) return e;
            }
        }

        if (!resolved) try self.resolveGetaddrinfo(ip_addr, addr);

        // The port is set by hand: getaddrinfo is not asked to resolve
        // services, and resolveNicName does not set one either.
        ip_addr.setPort(port);
        if (ip_addr.family() == sys.AF_INET6) ip_addr.ipv6.sin6_scope_id = zone_id;
    }

    fn resolveGetaddrinfo(self: *const Resolver, ip_addr: *IpAddr, addr: []const u8) err.Error!void {
        var req = std.mem.zeroes(sys.struct_addrinfo);
        // IPv6 also covers IPv4 via IPv4-mapped addresses.
        req.ai_family = if (self.options.ipv6) sys.AF_INET6 else sys.AF_INET;
        // Not used in the output, but avoids duplicate results.
        req.ai_socktype = sys.SOCK_STREAM;
        req.ai_flags = 0;
        if (self.options.bindable) req.ai_flags |= sys.AI_PASSIVE;
        if (!self.options.allow_dns) req.ai_flags |= sys.AI_NUMERICHOST;
        // Only ask for IPv4-mapped results when there is no native IPv6
        // (~AI_ALL); saves a DNS round trip for IPv4 hosts.
        if (req.ai_family == sys.AF_INET6) req.ai_flags |= sys.AI_V4MAPPED;

        var buf: [max_host_len + 1]u8 = undefined;
        var res: ?*sys.struct_addrinfo = null;
        var rc: c_int = sys.EAI_NONAME;
        if (toCString(&buf, addr)) |node| {
            rc = self.backend.getaddrinfo(node, null, &req, &res);
            // Some systems define AI_V4MAPPED but reject it; retry without.
            if (rc == sys.EAI_BADFLAGS and req.ai_flags & sys.AI_V4MAPPED != 0) {
                req.ai_flags &= ~@as(c_int, sys.AI_V4MAPPED);
                rc = self.backend.getaddrinfo(node, null, &req, &res);
            }
        }

        if (rc != 0) {
            // EAI_* codes have no errno equivalent; libzmq loses them too.
            if (rc == sys.EAI_MEMORY) return error.NoMem;
            return if (self.options.bindable) error.NoDev else error.Inval;
        }

        // Use the first result.
        const first = res.?;
        defer self.backend.freeaddrinfo(first);
        const len: usize = @intCast(first.ai_addrlen);
        std.debug.assert(len <= @sizeOf(IpAddr));
        const src: [*]const u8 = @ptrCast(first.ai_addr);
        @memcpy(std.mem.asBytes(ip_addr)[0..len], src[0..len]);
    }

    /// Looks `nic` up among the interfaces (getifaddrs). error.NoDev if
    /// there is no interface of that name with an address of our family.
    fn resolveNicName(self: *const Resolver, ip_addr: *IpAddr, nic: []const u8) err.Error!void {
        var ifa: ?*sys.struct_ifaddrs = null;
        var rc: c_int = 0;
        // getifaddrs can transiently fail with ECONNREFUSED (netlink on
        // Linux); retry with exponential backoff, as libzmq does.
        const max_attempts = 10;
        var i: u5 = 0;
        while (i < max_attempts) : (i += 1) {
            rc = self.backend.getifaddrs(&ifa);
            if (rc == 0 or (rc < 0 and err.errno() != sys.ECONNREFUSED)) break;
            _ = sys.usleep(@as(c_uint, 1000) << i);
        }

        if (rc != 0) {
            const e = err.errno();
            // Windows Subsystem for Linux compatibility.
            if (e == sys.EINVAL or e == sys.EOPNOTSUPP) return error.NoDev;
            // libzmq asserts here; report the error instead.
            return err.fromErrno(e);
        }
        const list = ifa orelse return error.NoDev;
        defer self.backend.freeifaddrs(list);

        const want: c_int = if (self.options.ipv6) sys.AF_INET6 else sys.AF_INET;
        var it: ?*sys.struct_ifaddrs = list;
        while (it) |ifp| : (it = ifp.ifa_next) {
            const sa: *const sys.struct_sockaddr = ifp.ifa_addr orelse continue;
            const fam: c_int = @intCast(sa.sa_family);
            if (fam != want) continue;
            if (!std.mem.eql(u8, std.mem.span(@as([*:0]const u8, ifp.ifa_name)), nic)) continue;
            const len: usize = if (fam == sys.AF_INET) @sizeOf(sys.struct_sockaddr_in) else @sizeOf(sys.struct_sockaddr_in6);
            const src: [*]const u8 = @ptrCast(sa);
            @memcpy(std.mem.asBytes(ip_addr)[0..len], src[0..len]);
            return;
        }
        return error.NoDev;
    }
};

/// Copies `s` into `buf` as a C string; null if it does not fit or contains
/// a NUL (a C caller could not have passed such a string).
fn toCString(buf: []u8, s: []const u8) ?[*:0]const u8 {
    if (s.len >= buf.len or std.mem.indexOfScalar(u8, s, 0) != null) return null;
    @memcpy(buf[0..s.len], s);
    buf[s.len] = 0;
    return @ptrCast(buf.ptr);
}

// ---------------------------------------------------------------------------
// Tests: libzmq unittests/unittest_ip_resolver.cpp with the same mocks.

const testing = std.testing;

const Mock = struct {
    const DnsEntry = struct { hostname: []const u8, ipv4: ?[:0]const u8, ipv6: [:0]const u8 };
    const dns_lut = [_]DnsEntry{
        .{ .hostname = "ip.zeromq.org", .ipv4 = "10.100.0.1", .ipv6 = "fdf5:d058:d656::1" },
        .{ .hostname = "ipv4only.zeromq.org", .ipv4 = "10.100.0.2", .ipv6 = "::ffff:10.100.0.2" },
        .{ .hostname = "ipv6only.zeromq.org", .ipv4 = null, .ipv6 = "fdf5:d058:d656::2" },
    };

    fn getaddrinfo(node: ?[*:0]const u8, service: ?[*:0]const u8, hints: *const sys.struct_addrinfo, res: *?*sys.struct_addrinfo) c_int {
        std.debug.assert(service == null);
        const name = std.mem.span(node.?);
        const ipv6 = hints.ai_family == sys.AF_INET6;
        const no_dns = hints.ai_flags & sys.AI_NUMERICHOST != 0;
        var ip: ?[*:0]const u8 = null;
        if (!no_dns) {
            for (dns_lut) |entry| {
                if (!std.mem.eql(u8, entry.hostname, name)) continue;
                if (ipv6) {
                    ip = entry.ipv6;
                } else {
                    // No address associated with the name.
                    ip = (entry.ipv4 orelse return sys.EAI_NONAME).ptr;
                }
            }
        }
        // Not in the table (or DNS forbidden): assume a numeric address, and
        // make sure the real getaddrinfo never goes to DNS.
        var ai = hints.*;
        ai.ai_flags |= sys.AI_NUMERICHOST;
        return Backend.realGetaddrinfo(ip orelse node, null, &ai, res);
    }

    fn ifNametoindex(ifname: [*:0]const u8) c_uint {
        const dummy_interfaces = [_][]const u8{ "lo0", "eth0", "eth1" };
        for (dummy_interfaces, 0..) |n, i| {
            // The index is the position + 1 (0 is invalid).
            if (std.mem.eql(u8, n, std.mem.span(ifname))) return @intCast(i + 1);
        }
        return 0;
    }

    const backend: Backend = .{ .getaddrinfo = getaddrinfo, .if_nametoindex = ifNametoindex };
};

fn ipv6Available() bool {
    const s = sys.socket(sys.AF_INET6, sys.SOCK_STREAM, sys.IPPROTO_TCP);
    if (s == -1) return false;
    defer _ = sys.close(s);
    var addr = IpAddr.any(sys.AF_INET6);
    addr.ipv6.sin6_addr = std.mem.zeroes(@TypeOf(addr.ipv6.sin6_addr));
    std.mem.asBytes(&addr.ipv6.sin6_addr)[15] = 1; // ::1
    @import("ip.zig").bind(s, addr.asSockaddr(), addr.sockaddrLen()) catch return false;
    return true;
}

/// libzmq's test_resolve: `expected` null means resolution must fail.
fn testResolve(opts: Options, name: []const u8, expected: ?[:0]const u8, expected_port: u16, expected_zone: u32) !void {
    if (opts.ipv6 and !ipv6Available()) return error.SkipZigTest;

    // Invalid but well-defined contents, so bugs don't read garbage.
    var addr: IpAddr = undefined;
    @memset(std.mem.asBytes(&addr), 0xba);

    const resolver: Resolver = .{ .options = opts, .backend = &Mock.backend };
    resolver.resolve(&addr, name) catch |e| {
        if (expected == null) return;
        std.debug.print("resolve({s}) failed: {}\n", .{ name, e });
        return e;
    };
    if (expected == null) {
        std.debug.print("resolve({s}) should have failed\n", .{name});
        return error.TestUnexpectedResult;
    }
    try validateAddress(if (opts.ipv6) sys.AF_INET6 else sys.AF_INET, &addr, expected.?, expected_port, expected_zone);
}

fn validateAddress(fam: c_int, addr: *const IpAddr, expected: [:0]const u8, expected_port: u16, expected_zone: u32) !void {
    try testing.expectEqual(fam, addr.family());
    if (fam == sys.AF_INET6) {
        var want: sys.struct_in6_addr = undefined;
        try testing.expectEqual(@as(c_int, 1), sys.inet_pton(sys.AF_INET6, expected, &want));
        try testing.expectEqualSlices(u8, std.mem.asBytes(&want), std.mem.asBytes(&addr.ipv6.sin6_addr));
        try testing.expectEqual(expected_port, addr.port());
        try testing.expectEqual(expected_zone, addr.ipv6.sin6_scope_id);
    } else {
        var want: sys.struct_in_addr = undefined;
        try testing.expectEqual(@as(c_int, 1), sys.inet_pton(sys.AF_INET, expected, &want));
        try testing.expectEqual(want.s_addr, addr.ipv4.sin_addr.s_addr);
        try testing.expectEqual(expected_port, addr.port());
    }
}

fn t(opts: Options, name: []const u8, expected: ?[:0]const u8) !void {
    return testResolve(opts, name, expected, 0, 0);
}

fn tp(opts: Options, name: []const u8, expected: ?[:0]const u8, port: u16) !void {
    return testResolve(opts, name, expected, port, 0);
}

test "bind any" {
    for ([_]bool{ false, true }) |v6| {
        const opts: Options = .{ .bindable = true, .expect_port = true, .ipv6 = v6 };
        const expected: [:0]const u8 = if (v6) "::" else "0.0.0.0";
        testResolve(opts, "*:*", expected, 0, 0) catch |e| if (e != error.SkipZigTest) return e;
        // "*:0" is equivalent to "*:*".
        testResolve(opts, "*:0", expected, 0, 0) catch |e| if (e != error.SkipZigTest) return e;
    }
}

test "nobind wildcards rejected, port 0 accepted" {
    for ([_]bool{ false, true }) |v6| {
        const opts: Options = .{ .expect_port = true, .ipv6 = v6 };
        // The wildcard host and port are only for bindable addresses.
        for ([_][]const u8{ "*:*", "*:1234", "127.0.0.1:*" }) |name| {
            testResolve(opts, name, null, 0, 0) catch |e| if (e != error.SkipZigTest) return e;
        }
        // Connecting to port 0 is allowed, if not very useful.
        const expected: [:0]const u8 = if (v6) "::ffff:127.0.0.1" else "127.0.0.1";
        testResolve(opts, "127.0.0.1:0", expected, 0, 0) catch |e| if (e != error.SkipZigTest) return e;
    }
}

test "parse ipv4" {
    const none: Options = .{};
    try t(none, "1.2.128.129", "1.2.128.129");
    try t(none, "0.0.0.0", "0.0.0.0");
    try t(none, "255.255.255.255", "255.255.255.255");
    // Not particularly useful, but valid.
    try t(none, "[1.2.128.129]", "1.2.128.129");
    try t(none, "1.2.128.129]", null);
    try t(none, "[1.2.128.129", null);
    try t(none, "[1.2.128].129", null);
    // No port expected.
    try t(none, "1.2.128.129:123", null);
    try t(none, "1.2.128.129:*", null);
    try t(none, "::1", null);

    const port: Options = .{ .expect_port = true };
    try tp(port, "1.2.128.129:123", "1.2.128.129", 123);
    try tp(port, "1.2.128.129:0", "1.2.128.129", 0);
    // The port is not checked for trailing garbage.
    try tp(port, "1.2.3.4:567bad", "1.2.3.4", 567);
    try t(port, "1.2.3.4", null);
    try t(port, "1.2.3.4:bad", null);
    try tp(port, "[192.168.1.1]:5555", "192.168.1.1", 5555);
    try t(port, "[192.168.1.1:]5555", null);
    try t(port, "[192.168.1.1:5555]", null);
    try t(port, "[192.168.1.1:*]", null);
    try t(port, "[::1]:1234", null);
}

test "parse ipv6" {
    if (!ipv6Available()) return error.SkipZigTest;
    const v6: Options = .{ .ipv6 = true };
    try t(v6, "::1", "::1");
    try t(v6, "abcd:1234::1:0:234", "abcd:1234::1:0:234");
    try t(v6, "::", "::");
    try t(v6, "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff");
    try t(v6, "[::1]", "::1");
    try t(v6, "::1]", null);
    try t(v6, "[::1", null);
    try t(v6, "[abcd:1234::1:]0:234", null);
    // IPv4 literals become IPv4-mapped IPv6 addresses.
    try t(v6, "11.22.33.44", "::ffff:11.22.33.44");

    const v6port: Options = .{ .ipv6 = true, .expect_port = true };
    try tp(v6port, "[1234::1]:80", "1234::1", 80);
    try tp(.{ .ipv6 = true, .expect_port = true, .bindable = true }, "[1234::1]:*", "1234::1", 0);
    // Error-prone, but accepted by libzmq.
    try tp(v6port, "abcd:1234::1:0:234:123", "abcd:1234::1:0:234", 123);
    try tp(v6port, "11.22.33.44:55", "::ffff:11.22.33.44", 55);
}

test "parse ipv6 scope" {
    if (!ipv6Available()) return error.SkipZigTest;
    const v6: Options = .{ .ipv6 = true };
    const v6port: Options = .{ .ipv6 = true, .expect_port = true };
    try testResolve(v6, "3000:4:5::1:234%2", "3000:4:5::1:234", 0, 2);
    try t(v6, "3000:4:5::1:234%0", null);
    try testResolve(v6port, "3000:4:5::1:234%2:1111", "3000:4:5::1:234", 1111, 2);
    try testResolve(v6, "3000:4:5::1:234%eth1", "3000:4:5::1:234", 0, 3);
    try testResolve(v6port, "3000:4:5::1:234%eth0:8080", "3000:4:5::1:234", 8080, 2);
    try testResolve(v6port, "[3000:4:5::1:234%eth0]:8080", "3000:4:5::1:234", 8080, 2);
    try t(v6, "3000:4:5::1:234%bad0", null);
}

test "dns ipv4" {
    const dns: Options = .{ .allow_dns = true };
    try t(dns, "ip.zeromq.org", "10.100.0.1");
    try t(dns, "ipv4only.zeromq.org", "10.100.0.2");
    try t(dns, "invalid.zeromq.org", null);
    try t(dns, "ipv6only.zeromq.org", null);
    // Numeric addresses still work.
    try t(dns, "5.4.3.2", "5.4.3.2");
    try tp(.{ .allow_dns = true, .expect_port = true }, "ip.zeromq.org:1234", "10.100.0.1", 1234);
    try t(dns, "[ip.zeromq.org]", "10.100.0.1");
    try t(dns, "[ip.zeromq].org", null);
    // libzmq's test_dns_brackets_port{,_bad} pass these without expect_port,
    // so both are rejected (and libzmq never registers them with RUN_TEST).
    try t(dns, "[ip.zeromq.org]:22", null);
    try t(dns, "[ip.zeromq.org:22]", null);
    // DNS is not used when disallowed.
    try t(.{}, "ip.zeromq.org", null);
}

test "dns ipv6" {
    if (!ipv6Available()) return error.SkipZigTest;
    const dns: Options = .{ .ipv6 = true, .allow_dns = true };
    try t(dns, "ip.zeromq.org", "fdf5:d058:d656::1");
    try t(dns, "ipv6only.zeromq.org", "fdf5:d058:d656::2");
    try t(dns, "invalid.zeromq.org", null);
    // A host without IPv6 resolves to an IPv4-mapped address.
    try t(dns, "ipv4only.zeromq.org", "::ffff:10.100.0.2");
    try t(dns, "fdf5:d058:d656::1", "fdf5:d058:d656::1");
    const dns_port: Options = .{ .ipv6 = true, .allow_dns = true, .expect_port = true };
    try tp(dns_port, "ip.zeromq.org:1234", "fdf5:d058:d656::1", 1234);
    try t(.{ .ipv6 = true }, "ip.zeromq.org", null);
    // A scope id on a hostname is technically allowed.
    try testResolve(dns, "ip.zeromq.org%lo0", "fdf5:d058:d656::1", 0, 1);
    try testResolve(dns_port, "ip.zeromq.org%lo0:4444", "fdf5:d058:d656::1", 4444, 1);
    try testResolve(dns_port, "[ip.zeromq.org%lo0]:4444", "fdf5:d058:d656::1", 4444, 1);
}

fn testAddr(fam: c_int, name: []const u8, multicast: bool) !void {
    if (fam == sys.AF_INET6 and !ipv6Available()) return error.SkipZigTest;
    const resolver: Resolver = .{ .options = .{ .ipv6 = fam == sys.AF_INET6 }, .backend = &Mock.backend };
    var addr: IpAddr = undefined;
    try resolver.resolve(&addr, name);
    try testing.expectEqual(fam, addr.family());
    try testing.expectEqual(multicast, addr.isMulticast());
}

test "multicast detection" {
    try testAddr(sys.AF_INET, "1.2.3.4", false);
    try testAddr(sys.AF_INET, "230.1.2.3", true);
    try testAddr(sys.AF_INET, "224.0.0.0", true);
    try testAddr(sys.AF_INET, "239.255.255.255", true);
    try testAddr(sys.AF_INET, "223.255.255.255", false);
    try testAddr(sys.AF_INET, "240.0.0.0", false);
    if (!ipv6Available()) return;
    try testAddr(sys.AF_INET6, "abcd::1", false);
    try testAddr(sys.AF_INET6, "ffab::1234", true);
    try testAddr(sys.AF_INET6, "ff00::", true);
    try testAddr(sys.AF_INET6, "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", true);
    try testAddr(sys.AF_INET6, "feff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", false);
}

test "nic name via getifaddrs" {
    const Fake = struct {
        var sa: sys.struct_sockaddr_in = undefined;
        var node: sys.struct_ifaddrs = undefined;
        var freed = false;
        fn getifaddrs(res: *?*sys.struct_ifaddrs) c_int {
            sa = std.mem.zeroes(sys.struct_sockaddr_in);
            sa.sin_family = @intCast(sys.AF_INET);
            sa.sin_addr.s_addr = std.mem.nativeToBig(u32, 0x0a000005); // 10.0.0.5
            node = std.mem.zeroes(sys.struct_ifaddrs);
            node.ifa_name = @constCast("fake0");
            node.ifa_addr = @ptrCast(&sa);
            res.* = &node;
            return 0;
        }
        fn freeifaddrs(_: *sys.struct_ifaddrs) void {
            freed = true;
        }
    };
    const backend: Backend = .{ .getifaddrs = Fake.getifaddrs, .freeifaddrs = Fake.freeifaddrs };
    const resolver: Resolver = .{ .options = .{ .allow_nic_name = true, .expect_port = true, .bindable = true }, .backend = &backend };
    var addr: IpAddr = undefined;
    try resolver.resolve(&addr, "fake0:5555");
    try validateAddress(sys.AF_INET, &addr, "10.0.0.5", 5555, 0);
    try testing.expect(Fake.freed);
    // Unknown names fall back to address parsing; bindable failures are NoDev.
    try testing.expectError(error.NoDev, resolver.resolve(&addr, "nosuchnic0:1"));
    try resolver.resolve(&addr, "127.0.0.1:1");
    try validateAddress(sys.AF_INET, &addr, "127.0.0.1", 1, 0);
}

test "allow_path strips the path" {
    var addr: IpAddr = undefined;
    const with_path: Resolver = .{ .options = .{ .allow_path = true } };
    try with_path.resolve(&addr, "127.0.0.1/some/path");
    try validateAddress(sys.AF_INET, &addr, "127.0.0.1", 0, 0);
    const without: Resolver = .{ .options = .{} };
    try testing.expectError(error.Inval, without.resolve(&addr, "127.0.0.1/some/path"));
}

test "atoi" {
    try testing.expectEqual(@as(c_int, 567), atoi("567bad"));
    try testing.expectEqual(@as(c_int, 0), atoi("bad"));
    try testing.expectEqual(@as(c_int, -12), atoi("  -12"));
    try testing.expectEqual(@as(c_int, 70000), atoi("70000"));
}
