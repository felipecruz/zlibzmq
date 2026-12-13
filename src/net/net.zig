// SPDX-License-Identifier: MPL-2.0
//! The address and socket helpers the io layer (listeners, connecters,
//! engines) uses, gathered in one place: TCP/IPC addresses, socket
//! tuning, and endpoint strings for monitor events and LAST_ENDPOINT.

const std = @import("std");
const builtin = @import("builtin");
const sys = @import("sys");
const err = @import("../core/err.zig");
const Options = @import("../sock/options.zig").Options;

pub const ip = @import("ip.zig");
pub const tcp = @import("tcp.zig");
pub const TcpAddress = @import("tcp_address.zig").TcpAddress;
pub const TcpAddressMask = @import("tcp_address.zig").TcpAddressMask;
pub const IpcAddress = @import("ipc_address.zig").IpcAddress;
pub const Protocol = @import("address.zig").Protocol;
const vsock_address = @import("vsock_address.zig");

const Fd = c_int;

/// The socket options `tcp.tcpOpenSocket` applies.
pub fn socketParams(o: *const Options) tcp.SocketParams {
    return .{
        .ipv6 = o.ipv6,
        .tos = o.tos,
        .priority = o.priority,
        .bound_device = o.boundDevice(),
        .sndbuf = o.sndbuf,
        .rcvbuf = o.rcvbuf,
        .busy_poll = o.busy_poll,
    };
}

pub fn setReuseAddr(fd: Fd) err.Error!void {
    const flag: c_int = 1;
    if (sys.setsockopt(fd, sys.SOL_SOCKET, sys.SO_REUSEADDR, &flag, @sizeOf(c_int)) != 0) return err.lastError();
}

/// "tcp://1.2.3.4:5555" / "ipc://path" for one end of a connected or
/// bound socket (libzmq get_socket_name); "" if it can't be determined.
/// Caller frees.
pub fn socketName(allocator: std.mem.Allocator, protocol: Protocol, fd: Fd, end: ip.SocketEnd) error{NoMem}![]u8 {
    var ss: sys.struct_sockaddr_storage = undefined;
    const len = ip.getSocketAddress(fd, end, &ss);
    var buf: [@max(TcpAddress.max_string_len, IpcAddress.max_string_len)]u8 = undefined;
    const name: []const u8 = if (len == 0) "" else switch (protocol) {
        .tcp => TcpAddress.fromSockaddr(@ptrCast(&ss), len).toString(&buf) catch "",
        .ipc => IpcAddress.fromSockaddr(@ptrCast(&ss), len).toString(&buf) catch "",
        .udp => unreachable, // UDP endpoints have no connected sockets
        .vsock => if (vsock_address.supported)
            vsock_address.VsockAddress.fromSockaddr(@ptrCast(&ss)).toString(&buf) catch ""
        else
            unreachable,
        // "ws://" / "wss://" + host:port; the caller adds the path.
        .ws, .wss => blk: {
            var tcp_buf: [TcpAddress.max_string_len]u8 = undefined;
            const name = TcpAddress.fromSockaddr(@ptrCast(&ss), len).toString(&tcp_buf) catch break :blk "";
            const rest = name["tcp://".len..];
            const scheme = if (protocol == .ws) "ws://" else "wss://";
            @memcpy(buf[0..scheme.len], scheme);
            @memcpy(buf[scheme.len..][0..rest.len], rest);
            break :blk buf[0 .. scheme.len + rest.len];
        },
    };
    return allocator.dupe(u8, name) catch error.NoMem;
}

/// The "Peer-Address" property: the peer's IP, or for IPC the peer's
/// credentials as ":uid:gid:pid" (pid only on Linux). Caller frees.
pub fn peerAddress(allocator: std.mem.Allocator, fd: Fd) error{NoMem}![]u8 {
    var buf: [ip.max_host_len]u8 = undefined;
    const peer = ip.getPeerIpAddress(fd, &buf) orelse return allocator.dupe(u8, "") catch error.NoMem;
    if (peer.family != sys.AF_UNIX) return allocator.dupe(u8, peer.ip) catch error.NoMem;

    var cred_buf: [64]u8 = undefined;
    const cred: []const u8 = switch (builtin.os.tag) {
        .linux => blk: {
            var cr: sys.struct_ucred = undefined;
            var size: sys.socklen_t = @sizeOf(sys.struct_ucred);
            if (sys.getsockopt(fd, sys.SOL_SOCKET, sys.SO_PEERCRED, &cr, &size) != 0) break :blk "";
            break :blk std.fmt.bufPrint(&cred_buf, ":{d}:{d}:{d}", .{ cr.uid, cr.gid, cr.pid }) catch "";
        },
        .macos => blk: {
            var cr: sys.struct_xucred = undefined;
            var size: sys.socklen_t = @sizeOf(sys.struct_xucred);
            if (sys.getsockopt(fd, 0, sys.LOCAL_PEERCRED, &cr, &size) != 0 or cr.cr_version != sys.XUCRED_VERSION) break :blk "";
            if (cr.cr_ngroups > 0) break :blk std.fmt.bufPrint(&cred_buf, ":{d}:{d}:", .{ cr.cr_uid, cr.cr_groups[0] }) catch "";
            break :blk std.fmt.bufPrint(&cred_buf, ":{d}::", .{cr.cr_uid}) catch "";
        },
        else => "",
    };
    return std.mem.concat(allocator, u8, &.{ peer.ip, cred }) catch error.NoMem;
}

/// Reads into `buf`; 0 means the peer closed the connection.
pub fn read(fd: Fd, buf: []u8) err.Error!usize {
    return tcp.tcpRead(fd, buf);
}

/// Writes from `buf`; 0 if the socket buffer is full (libzmq tcp_write).
pub fn write(fd: Fd, buf: []const u8) err.Error!usize {
    return tcp.tcpWrite(fd, buf) catch |e| if (e == error.Again) 0 else e;
}

/// ZMQ_TCP_ACCEPT_FILTER: true if the peer at `sa` may connect.
pub fn acceptFilterMatches(o: *const Options, sa: *const sys.struct_sockaddr, len: sys.socklen_t) bool {
    if (o.tcp_accept_filter_count == 0) return true;
    for (o.tcp_accept_filters[0..o.tcp_accept_filter_count]) |*f| {
        if (f.matchAddress(sa, len)) return true;
    }
    return false;
}

pub fn unlinkPath(path: []const u8) void {
    var buf: [std.fs.max_path_bytes:0]u8 = undefined;
    if (path.len >= buf.len) return;
    @memcpy(buf[0..path.len], path);
    buf[path.len] = 0;
    _ = sys.unlink(&buf);
}
