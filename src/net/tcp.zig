// SPDX-License-Identifier: MPL-2.0
//! TCP socket tuning and I/O (libzmq src/tcp.cpp).
//!
//! I/O results, in Zig form:
//!   - `tcpWrite` returns the bytes written (possibly fewer than asked).
//!     error.Again means nothing could be written right now (EAGAIN or
//!     EINTR), which libzmq reports as a 0-byte write; any other error is
//!     a peer failure, and the connection should be dropped.
//!   - `tcpRead` returns the bytes read, and 0 when the peer closed the
//!     connection in an orderly way (as recv does). error.Again means no
//!     data yet (EAGAIN, EWOULDBLOCK or EINTR); any other error (ConnReset,
//!     TimedOut, ...) is a peer failure.
//!
//! The tuning calls take plain values rather than socket options, so they
//! do not depend on how the options struct is laid out.

const std = @import("std");
const builtin = @import("builtin");
const sys = @import("sys");
const err = @import("../core/err.zig");
const fd_ = @import("../os/fd.zig");
const ip = @import("ip.zig");
const TcpAddress = @import("tcp_address.zig").TcpAddress;

const Fd = fd_.Fd;
const is_linux = builtin.os.tag == .linux;

/// setsockopt of an int; on failure checks the error is a network one and
/// returns it.
fn setIntOpt(s: Fd, level: c_int, name: c_int, value: c_int) err.Error!void {
    const rc = sys.setsockopt(s, level, name, &value, @sizeOf(c_int));
    if (rc == 0) return;
    const e = err.errno();
    ip.assertSuccessOrRecoverable(s, rc);
    return err.fromErrno(e);
}

/// Disables Nagle's algorithm: 0MQ batches on its own, and Nagle would
/// only add latency.
pub fn tuneTcpSocket(s: Fd) err.Error!void {
    return setIntOpt(s, sys.IPPROTO_TCP, sys.TCP_NODELAY, 1);
}

/// SO_SNDBUF.
pub fn setTcpSendBuffer(s: Fd, bufsize: c_int) err.Error!void {
    return setIntOpt(s, sys.SOL_SOCKET, sys.SO_SNDBUF, bufsize);
}

/// SO_RCVBUF.
pub fn setTcpReceiveBuffer(s: Fd, bufsize: c_int) err.Error!void {
    return setIntOpt(s, sys.SOL_SOCKET, sys.SO_RCVBUF, bufsize);
}

/// Tunes TCP keep-alives (ZMQ_TCP_KEEPALIVE*). A value of -1 leaves that
/// setting to the OS; with `keepalive` -1 nothing is touched. The idle time
/// is TCP_KEEPIDLE on Linux and TCP_KEEPALIVE on macOS.
pub fn tuneTcpKeepalives(s: Fd, keepalive: c_int, cnt: c_int, idle: c_int, intvl: c_int) err.Error!void {
    if (keepalive == -1) return;
    try setIntOpt(s, sys.SOL_SOCKET, sys.SO_KEEPALIVE, keepalive);
    if (@hasDecl(sys, "TCP_KEEPCNT") and cnt != -1) try setIntOpt(s, sys.IPPROTO_TCP, sys.TCP_KEEPCNT, cnt);
    if (idle != -1) {
        if (@hasDecl(sys, "TCP_KEEPIDLE")) {
            try setIntOpt(s, sys.IPPROTO_TCP, sys.TCP_KEEPIDLE, idle);
        } else if (@hasDecl(sys, "TCP_KEEPALIVE")) {
            try setIntOpt(s, sys.IPPROTO_TCP, sys.TCP_KEEPALIVE, idle);
        }
    }
    if (@hasDecl(sys, "TCP_KEEPINTVL") and intvl != -1) try setIntOpt(s, sys.IPPROTO_TCP, sys.TCP_KEEPINTVL, intvl);
}

/// Maximum retransmission time in ms (ZMQ_TCP_MAXRT): TCP_USER_TIMEOUT on
/// Linux, a no-op elsewhere. `timeout` <= 0 leaves the OS default.
pub fn tuneTcpMaxrt(s: Fd, timeout: c_int) err.Error!void {
    if (timeout <= 0) return;
    if (!@hasDecl(sys, "TCP_USER_TIMEOUT")) return;
    return setIntOpt(s, sys.IPPROTO_TCP, sys.TCP_USER_TIMEOUT, timeout);
}

/// SO_BUSY_POLL (ZMQ_BUSY_POLL), Linux only. Failures are only checked,
/// as in libzmq.
pub fn tuneTcpBusyPoll(s: Fd, busy_poll: c_int) void {
    if (!is_linux or busy_poll <= 0) return;
    const rc = sys.setsockopt(s, sys.SOL_SOCKET, sys.SO_BUSY_POLL, &busy_poll, @sizeOf(c_int));
    ip.assertSuccessOrRecoverable(s, rc);
}

/// Writes up to `data.len` bytes. See the module doc for the result.
pub fn tcpWrite(s: Fd, data: []const u8) err.Error!usize {
    const n = sys.send(s, data.ptr, data.len, 0);
    if (n >= 0) return @intCast(n);
    const e = err.errno();
    // A speculative write may find the buffer full; a debugger's SIGSTOP
    // can cause EINTR. Neither is a failure.
    if (e == sys.EAGAIN or e == sys.EWOULDBLOCK or e == sys.EINTR) return error.Again;
    // Anything else must be the peer's doing, not a bug of ours.
    std.debug.assert(e != sys.EACCES and e != sys.EBADF and e != sys.EDESTADDRREQ and
        e != sys.EFAULT and e != sys.EISCONN and e != sys.EMSGSIZE and e != sys.ENOMEM and
        e != sys.ENOTSOCK and e != sys.EOPNOTSUPP);
    return err.fromErrno(e);
}

/// Reads up to `buf.len` bytes; 0 means the peer closed the connection.
/// See the module doc for the errors.
pub fn tcpRead(s: Fd, buf: []u8) err.Error!usize {
    const n = sys.recv(s, buf.ptr, buf.len, 0);
    if (n >= 0) return @intCast(n);
    const e = err.errno();
    std.debug.assert(e != sys.EBADF and e != sys.EFAULT and e != sys.ENOMEM and e != sys.ENOTSOCK);
    if (e == sys.EAGAIN or e == sys.EWOULDBLOCK or e == sys.EINTR) return error.Again;
    return err.fromErrno(e);
}

/// Socket-level settings applied by `tcpOpenSocket`. The field names and
/// defaults follow the matching libzmq options_t members.
pub const SocketParams = struct {
    /// ZMQ_IPV6.
    ipv6: bool = false,
    /// ZMQ_TOS; 0 leaves it alone.
    tos: c_int = 0,
    /// ZMQ_PRIORITY; 0 leaves it alone.
    priority: c_int = 0,
    /// ZMQ_BINDTODEVICE; empty leaves it alone.
    bound_device: []const u8 = "",
    /// ZMQ_SNDBUF / ZMQ_RCVBUF; -1 leaves the OS default.
    sndbuf: c_int = -1,
    rcvbuf: c_int = -1,
    /// ZMQ_BUSY_POLL; 0 leaves it alone.
    busy_poll: c_int = 0,
};

/// Resolves `address` into `out`, opens a TCP socket for it and applies
/// `params` (libzmq tcp_open_socket). With `fallback_to_ipv4`, an IPv6
/// request on a system without IPv6 is retried as IPv4. On error, `out`
/// may be partially filled.
pub fn tcpOpenSocket(address: []const u8, params: SocketParams, local: bool, fallback_to_ipv4: bool, out: *TcpAddress) err.Error!Fd {
    try out.resolve(address, local, params.ipv6);

    const s = ip.openSocket(out.family(), sys.SOCK_STREAM, sys.IPPROTO_TCP) catch |e| s: {
        // IPv6 not supported here: downgrade to IPv4.
        if (e == error.AfNoSupport and fallback_to_ipv4 and params.ipv6 and out.family() == sys.AF_INET6) {
            try out.resolve(address, local, false);
            break :s try ip.openSocket(sys.AF_INET, sys.SOCK_STREAM, sys.IPPROTO_TCP);
        }
        return e;
    };
    errdefer fd_.close(s);

    // Some systems disable IPv4 mapping on IPv6 sockets by default.
    if (out.family() == sys.AF_INET6) ip.enableIpv4Mapping(s);
    if (params.tos != 0) ip.setIpTypeOfService(s, params.tos);
    if (params.priority != 0) ip.setSocketPriority(s, params.priority);
    if (params.bound_device.len > 0) try ip.bindToDevice(s, params.bound_device);

    // libzmq ignores failures here (they are only checked to be
    // network-related); so do we.
    if (params.sndbuf >= 0) setTcpSendBuffer(s, params.sndbuf) catch {};
    if (params.rcvbuf >= 0) setTcpReceiveBuffer(s, params.rcvbuf) catch {};
    if (params.busy_poll != 0) tuneTcpBusyPoll(s, params.busy_poll);
    return s;
}

// ---------------------------------------------------------------------------

const testing = std.testing;

test "loopback smoke test" {
    // Listener on 127.0.0.1 with an OS-chosen port.
    var listen_addr: TcpAddress = .init();
    const l = try tcpOpenSocket("127.0.0.1:*", .{}, true, false, &listen_addr);
    defer fd_.close(l);
    try ip.bind(l, listen_addr.addr(), listen_addr.addrlen());
    try testing.expectEqual(@as(c_int, 0), sys.listen(l, 1));
    const bound = TcpAddress.fromSocket(l, .local).?;
    var name_buf: [TcpAddress.max_string_len]u8 = undefined;
    const endpoint = try bound.toString(&name_buf);
    try testing.expect(std.mem.startsWith(u8, endpoint, "tcp://127.0.0.1:"));
    try testing.expect(bound.address.port() != 0);

    // Connect to it: "tcp://" stripped, as the connecter will do.
    var conn_addr: TcpAddress = .init();
    const c = try tcpOpenSocket(endpoint["tcp://".len..], .{ .sndbuf = 65536, .rcvbuf = 65536 }, false, true, &conn_addr);
    defer fd_.close(c);
    try tuneTcpSocket(c);
    try tuneTcpKeepalives(c, 1, 3, 30, 5);
    try tuneTcpMaxrt(c, 1000);
    try ip.connect(c, conn_addr.addr(), conn_addr.addrlen());

    const a = sys.accept(l, ip.sockaddrArg(null), null);
    try testing.expect(a != -1);
    defer fd_.close(a);
    ip.unblockSocket(a);

    var peer_buf: [ip.max_host_len]u8 = undefined;
    const peer = ip.getPeerIpAddress(a, &peer_buf).?;
    try testing.expectEqual(@as(c_int, sys.AF_INET), peer.family);
    try testing.expectEqualStrings("127.0.0.1", peer.ip);

    // Nothing sent yet: a non-blocking read has nothing to return.
    var buf: [16]u8 = undefined;
    try testing.expectError(error.Again, tcpRead(a, &buf));

    try testing.expectEqual(@as(usize, 5), try tcpWrite(c, "hello"));
    try fd_.waitReadable(a, 1000);
    try testing.expectEqualStrings("hello", buf[0..try tcpRead(a, &buf)]);

    // Orderly shutdown reads as 0 bytes.
    try testing.expectEqual(@as(c_int, 0), sys.shutdown(c, sys.SHUT_WR));
    try fd_.waitReadable(a, 1000);
    try testing.expectEqual(@as(usize, 0), try tcpRead(a, &buf));
}

test "tcpOpenSocket rejects bad addresses" {
    var out: TcpAddress = .init();
    try testing.expectError(error.Inval, tcpOpenSocket("127.0.0.1", .{}, false, false, &out));
    try testing.expectError(error.NoDev, tcpOpenSocket("300.0.0.1:1", .{}, true, false, &out));
}
