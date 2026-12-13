// SPDX-License-Identifier: MPL-2.0
//! The engine of a udp:// endpoint (libzmq's udp_engine_t): one datagram
//! per message, no handshake, no connection.
//!
//! RADIO/DISH datagrams are [group length : u8] [group] [body]; the
//! session hands the engine (and takes from it) a group frame then a body
//! frame. DGRAM (raw) datagrams are just the body, with the peer as an
//! "ip:port" frame in front.
//!
//! Errors end the engine like a broken TCP connection: the session gets
//! engineError and, for RADIO, opens a new engine right away.

const std = @import("std");
const sys = @import("sys");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const Flags = @import("../core/msg.zig").Flags;
const Options = @import("../sock/options.zig").Options;
const IoThread = @import("../actor/io_thread.zig").IoThread;
const Poller = @import("../poll/poller.zig");
const fd_ = @import("../os/fd.zig");
const Fd = fd_.Fd;
const ip = @import("../net/ip.zig");
const IpAddr = @import("../net/ip_resolver.zig").IpAddr;
const UdpAddress = @import("../net/udp_address.zig").UdpAddress;
const Session = @import("session.zig").Session;

/// Largest datagram sent or received (libzmq's MAX_UDP_MSG).
const max_udp_msg = 8192;

pub const UdpEngine = struct {
    allocator: std.mem.Allocator,
    options: Options,
    /// Owned by the session's Address, which outlives the engine.
    address: *const UdpAddress,
    s: Fd,
    send_enabled: bool,
    recv_enabled: bool,
    plugged: bool = false,
    session: ?*Session = null,
    poller: ?*Poller = null,
    handle: ?Poller.Handle = null,
    /// Where datagrams go: the target, or (DGRAM) the last address frame.
    out_address: IpAddr = IpAddr.zero(),
    out_buffer: [max_udp_msg]u8 = undefined,
    in_buffer: [max_udp_msg]u8 = undefined,

    pub fn create(allocator: std.mem.Allocator, options: *const Options, address: *const UdpAddress, send: bool, recv: bool) err.Error!*UdpEngine {
        std.debug.assert(send or recv);
        const s = try ip.openSocket(address.family(), sys.SOCK_DGRAM, sys.IPPROTO_UDP);
        errdefer fd_.close(s);
        ip.unblockSocket(s);
        const self = allocator.create(UdpEngine) catch return error.NoMem;
        self.* = .{
            .allocator = allocator,
            .options = options.*,
            .address = address,
            .s = s,
            .send_enabled = send,
            .recv_enabled = recv,
        };
        self.options.linger.store(options.linger.load(.acquire), .release);
        return self;
    }

    fn destroy(self: *UdpEngine) void {
        std.debug.assert(!self.plugged);
        fd_.close(self.s);
        self.options.wipeSecrets();
        self.allocator.destroy(self);
    }

    pub fn plug(self: *UdpEngine, io_thread: *IoThread, session: *Session) void {
        std.debug.assert(!self.plugged and self.session == null);
        self.plugged = true;
        self.session = session;
        self.poller = &io_thread.poller;
        self.handle = self.poller.?.addFd(self.s, self.sink()) catch @panic("out of memory");

        self.setup() catch |e| {
            // A device that can't be bound to may come back; the rest are
            // configuration errors.
            return self.fail(if (e == error.Connection) .connection else .protocol);
        };

        if (self.send_enabled) self.poller.?.setPollout(self.handle.?);
        if (self.recv_enabled) {
            self.poller.?.setPollin(self.handle.?);
            // Drop the joins and leaves DISH queued: UDP doesn't use them.
            self.restartOutput();
        }
    }

    fn setup(self: *UdpEngine) error{ Connection, Protocol }!void {
        const addr = self.address;
        if (self.options.boundDevice().len > 0) {
            ip.bindToDevice(self.s, self.options.boundDevice()) catch return error.Connection;
        }

        if (self.send_enabled and !self.options.raw_socket) {
            const out = &addr.target_address;
            self.out_address = out.*;
            if (out.isMulticast()) {
                const ipv6 = out.family() == sys.AF_INET6;
                try self.setMulticastLoop(ipv6);
                if (self.options.multicast_hops > 0) try self.setMulticastHops(ipv6);
                try self.setMulticastIface(ipv6);
            }
        }

        if (self.recv_enabled) {
            try self.setInt(sys.SOL_SOCKET, sys.SO_REUSEADDR, 1);
            // Multicast binds ANY and joins the group on the interface.
            var bind_addr = addr.bind_address;
            if (addr.is_multicast) {
                // Every socket bound to the port gets the group's datagrams.
                if (@hasDecl(sys, "SO_REUSEPORT")) try self.setInt(sys.SOL_SOCKET, sys.SO_REUSEPORT, 1);
                const port = bind_addr.port();
                bind_addr = IpAddr.any(bind_addr.family());
                bind_addr.setPort(port);
            }
            ip.bind(self.s, bind_addr.asSockaddr(), bind_addr.sockaddrLen()) catch return error.Protocol;
            if (addr.is_multicast) try self.addMembership();
        }
    }

    fn setInt(self: *UdpEngine, level: c_int, name: c_int, value: c_int) error{Protocol}!void {
        return self.setOpt(level, name, std.mem.asBytes(&value));
    }

    fn setOpt(self: *UdpEngine, level: c_int, name: c_int, value: []const u8) error{Protocol}!void {
        const rc = sys.setsockopt(self.s, level, name, value.ptr, @intCast(value.len));
        if (rc != 0) {
            ip.assertSuccessOrRecoverable(self.s, rc);
            return error.Protocol;
        }
    }

    fn setMulticastLoop(self: *UdpEngine, ipv6: bool) error{Protocol}!void {
        const loop = @intFromBool(self.options.multicast_loop);
        if (ipv6) {
            // Linux and macOS take an int for IPv6 and a byte for IPv4.
            return self.setInt(sys.IPPROTO_IPV6, sys.IPV6_MULTICAST_LOOP, loop);
        }
        return self.setOpt(sys.IPPROTO_IP, sys.IP_MULTICAST_LOOP, &.{loop});
    }

    fn setMulticastHops(self: *UdpEngine, ipv6: bool) error{Protocol}!void {
        // libzmq sets IP_MULTICAST_TTL at the IPv6 level, which is not the
        // IPv6 option; IPV6_MULTICAST_HOPS is.
        if (ipv6) return self.setInt(sys.IPPROTO_IPV6, sys.IPV6_MULTICAST_HOPS, self.options.multicast_hops);
        return self.setOpt(sys.IPPROTO_IP, sys.IP_MULTICAST_TTL, &.{@intCast(@min(self.options.multicast_hops, 255))});
    }

    fn setMulticastIface(self: *UdpEngine, ipv6: bool) error{Protocol}!void {
        const addr = self.address;
        if (ipv6) {
            // Send multicast through the given interface, if any.
            if (addr.bind_interface > 0) try self.setInt(sys.IPPROTO_IPV6, sys.IPV6_MULTICAST_IF, addr.bind_interface);
        } else {
            const bind_addr = addr.bind_address.ipv4.sin_addr;
            if (bind_addr.s_addr != 0) try self.setOpt(sys.IPPROTO_IP, sys.IP_MULTICAST_IF, std.mem.asBytes(&bind_addr));
        }
    }

    fn addMembership(self: *UdpEngine) error{Protocol}!void {
        const addr = self.address;
        const group = &addr.target_address;
        if (group.family() == sys.AF_INET) {
            const mreq: sys.struct_ip_mreq = .{
                .imr_multiaddr = group.ipv4.sin_addr,
                .imr_interface = addr.bind_address.ipv4.sin_addr,
            };
            return self.setOpt(sys.IPPROTO_IP, sys.IP_ADD_MEMBERSHIP, std.mem.asBytes(&mreq));
        }
        std.debug.assert(addr.bind_interface >= 0);
        const mreq: sys.struct_ipv6_mreq = .{
            .ipv6mr_multiaddr = group.ipv6.sin6_addr,
            .ipv6mr_interface = @intCast(addr.bind_interface),
        };
        // macOS calls it IPV6_JOIN_GROUP.
        const join = if (@hasDecl(sys, "IPV6_ADD_MEMBERSHIP")) sys.IPV6_ADD_MEMBERSHIP else sys.IPV6_JOIN_GROUP;
        return self.setOpt(sys.IPPROTO_IPV6, join, std.mem.asBytes(&mreq));
    }

    /// Tells the session the engine is gone, and goes.
    fn fail(self: *UdpEngine, reason: Session.ErrorReason) void {
        self.session.?.engineError(false, reason);
        self.terminate();
    }

    fn unplug(self: *UdpEngine) void {
        std.debug.assert(self.plugged);
        self.plugged = false;
        self.poller.?.rmFd(self.handle.?);
        self.handle = null;
        self.poller = null;
        self.session = null;
    }

    /// Called by the session when it goes away.
    pub fn terminate(self: *UdpEngine) void {
        self.unplug();
        self.destroy();
    }

    // --- poller events --------------------------------------------------------

    fn sink(self: *UdpEngine) Poller.Sink {
        return .{ .ptr = self, .vtable = &sink_vtable };
    }

    const sink_vtable: Poller.Sink.VTable = .{ .inEvent = inEventThunk, .outEvent = outEventThunk };

    fn inEventThunk(ptr: *anyopaque) void {
        const self: *UdpEngine = @ptrCast(@alignCast(ptr));
        self.inEvent();
    }

    fn outEventThunk(ptr: *anyopaque) void {
        const self: *UdpEngine = @ptrCast(@alignCast(ptr));
        self.outEvent();
    }

    fn outEvent(self: *UdpEngine) void {
        const session = self.session.?;
        var group_msg: Msg = .empty();
        session.pullMsg(&group_msg) catch {
            self.poller.?.resetPollout(self.handle.?);
            return;
        };
        defer group_msg.close() catch unreachable;
        // A group (or address) frame is always followed by its body.
        var body_msg: Msg = .empty();
        session.pullMsg(&body_msg) catch return;
        defer body_msg.close() catch unreachable;

        const group = group_msg.slice();
        const body = body_msg.slice();
        var size: usize = undefined;
        if (self.options.raw_socket) {
            // Datagrams to an invalid address are dropped.
            self.out_address = resolveRawAddress(group) orelse return;
            if (body.len > max_udp_msg) return;
            size = body.len;
            @memcpy(self.out_buffer[0..size], body);
        } else {
            size = 1 + group.len + body.len;
            if (size > max_udp_msg) return;
            self.out_buffer[0] = @intCast(group.len);
            @memcpy(self.out_buffer[1..][0..group.len], group);
            @memcpy(self.out_buffer[1 + group.len ..][0..body.len], body);
        }

        const rc = sys.sendto(self.s, &self.out_buffer, size, 0, ip.constSockaddrArg(self.out_address.asSockaddr()), self.out_address.sockaddrLen());
        if (rc < 0) {
            // A full socket buffer drops the datagram, as the network may.
            const e = err.errno();
            if (e == sys.EAGAIN or e == sys.EWOULDBLOCK or e == sys.ENOBUFS) return;
            ip.assertSuccessOrRecoverable(self.s, @intCast(rc));
            return self.fail(.connection);
        }
    }

    fn inEvent(self: *UdpEngine) void {
        var in_address: sys.struct_sockaddr_storage = undefined;
        var in_addrlen: sys.socklen_t = @sizeOf(sys.struct_sockaddr_storage);
        const rc = sys.recvfrom(self.s, &self.in_buffer, max_udp_msg, 0, ip.sockaddrArg(@ptrCast(&in_address)), &in_addrlen);
        if (rc < 0) {
            const e = err.errno();
            if (e == sys.EAGAIN or e == sys.EWOULDBLOCK) return;
            ip.assertSuccessOrRecoverable(self.s, @intCast(rc));
            return self.fail(.connection);
        }
        const datagram = self.in_buffer[0..@intCast(rc)];

        var msg: Msg = .empty();
        var body: []const u8 = undefined;
        if (self.options.raw_socket) {
            // DGRAM speaks IPv4 only, like libzmq.
            if (in_address.ss_family != sys.AF_INET) return;
            const sin: *const sys.struct_sockaddr_in = @ptrCast(&in_address);
            addressToMsg(&msg, sin) catch return;
            body = datagram;
        } else {
            // Drop datagrams shorter than their group length says.
            if (datagram.len < 1 or datagram.len - 1 < datagram[0]) return;
            const group = datagram[1..][0..datagram[0]];
            msg.initBuffer(group) catch return;
            msg.setFlags(Flags.more);
            body = datagram[1 + group.len ..];
        }

        const session = self.session.?;
        // The pipe is full: drop the datagram and wait for room.
        session.pushMsg(&msg) catch {
            msg.close() catch unreachable;
            self.poller.?.resetPollin(self.handle.?);
            return;
        };
        msg.close() catch unreachable;

        msg.initBuffer(body) catch {
            session.reset();
            return;
        };
        session.pushMsg(&msg) catch {
            msg.close() catch unreachable;
            session.reset();
            self.poller.?.resetPollin(self.handle.?);
            return;
        };
        msg.close() catch unreachable;
        session.flush();
    }

    /// The session has room again.
    pub fn restartInput(self: *UdpEngine) bool {
        if (self.recv_enabled) {
            self.poller.?.setPollin(self.handle.?);
            self.inEvent();
        }
        return true;
    }

    /// The socket queued messages.
    pub fn restartOutput(self: *UdpEngine) void {
        if (!self.send_enabled) {
            // Nothing is sent: drop them.
            var msg: Msg = .empty();
            while (true) {
                self.session.?.pullMsg(&msg) catch break;
                msg.close() catch unreachable;
                msg.init();
            }
            return;
        }
        self.poller.?.setPollout(self.handle.?);
        self.outEvent();
    }
};

/// "a.b.c.d:port" with a terminating NUL in the frame, as libzmq sends it.
fn addressToMsg(msg: *Msg, sin: *const sys.struct_sockaddr_in) error{NoMem}!void {
    const a = std.mem.asBytes(&sin.sin_addr.s_addr);
    var buf: [32]u8 = undefined;
    const text = std.fmt.bufPrint(&buf, "{d}.{d}.{d}.{d}:{d}\x00", .{ a[0], a[1], a[2], a[3], std.mem.bigToNative(u16, sin.sin_port) }) catch unreachable;
    try msg.initBuffer(text);
    msg.setFlags(Flags.more);
}

/// Parses "a.b.c.d:port" (a DGRAM address frame); null if invalid.
fn resolveRawAddress(name_in: []const u8) ?IpAddr {
    // The frame may carry a terminating NUL (see addressToMsg).
    const name = std.mem.sliceTo(name_in, 0);
    const delim = std.mem.lastIndexOfScalar(u8, name, ':') orelse return null;
    const port = std.fmt.parseInt(u16, name[delim + 1 ..], 10) catch return null;
    if (port == 0) return null;
    var host: [16]u8 = undefined;
    if (delim >= host.len) return null;
    @memcpy(host[0..delim], name[0..delim]);
    host[delim] = 0;
    var addr = IpAddr.any(sys.AF_INET);
    if (sys.inet_pton(sys.AF_INET, @ptrCast(&host), &addr.ipv4.sin_addr) != 1) return null;
    addr.setPort(port);
    return addr;
}

test "raw addresses" {
    const a = resolveRawAddress("127.0.0.1:5556\x00").?;
    try std.testing.expectEqual(@as(u16, 5556), a.port());
    try std.testing.expectEqual(@as(u8, 127), std.mem.asBytes(&a.ipv4.sin_addr.s_addr)[0]);
    try std.testing.expect(resolveRawAddress("127.0.0.1:0") == null);
    try std.testing.expect(resolveRawAddress("127.0.0.1") == null);
    try std.testing.expect(resolveRawAddress("localhost:5556") == null);

    var m: Msg = .empty();
    try addressToMsg(&m, &a.ipv4);
    try std.testing.expectEqualStrings("127.0.0.1:5556\x00", m.slice());
    try m.close();
}
