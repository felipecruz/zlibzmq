// SPDX-License-Identifier: MPL-2.0
//! Socket helpers shared by the IP and IPC transports (libzmq src/ip.cpp,
//! plus get_socket_address from src/address.cpp).
//!
//! Like libzmq, calls that can only fail through a bug in the library
//! (bad fd, bad option) assert; network conditions come back as errors.

const std = @import("std");
const builtin = @import("builtin");
const sys = @import("sys");
const err = @import("../core/err.zig");
const fd_ = @import("../os/fd.zig");

const Fd = fd_.Fd;

const is_linux = builtin.os.tag == .linux;

/// Room for getnameinfo's numeric host output (NI_MAXHOST).
pub const max_host_len = 1025;

/// Same as socket(2), but close-on-exec and without SIGPIPE on write.
pub fn openSocket(domain: c_int, sock_type: c_int, protocol: c_int) err.Error!Fd {
    // Close-on-exec so exec'd children don't keep our ports open. Linux can
    // set it atomically; macOS needs fcntl afterwards.
    const flags: c_int = if (is_linux) sys.SOCK_CLOEXEC else 0;
    const s = sys.socket(domain, sock_type | flags, protocol);
    if (s == -1) return err.lastError();
    makeSocketNoninheritable(s);

    // The socket is not connected yet, so EINVAL cannot mean "peer reset".
    setNosigpipe(s) catch unreachable;
    return s;
}

/// Sets O_NONBLOCK on the socket.
pub fn unblockSocket(s: Fd) void {
    var flags = sys.fcntl(s, sys.F_GETFL, @as(c_int, 0));
    if (flags == -1) flags = 0;
    const rc = sys.fcntl(s, sys.F_SETFL, flags | sys.O_NONBLOCK);
    std.debug.assert(rc != -1);
}

/// Turns IPV6_V6ONLY off, so an IPv6 socket also handles IPv4 peers.
pub fn enableIpv4Mapping(s: Fd) void {
    const flag: c_int = 0;
    const rc = sys.setsockopt(s, sys.IPPROTO_IPV6, sys.IPV6_V6ONLY, &flag, @sizeOf(c_int));
    std.debug.assert(rc == 0);
}

/// The sockaddr parameter types of bind/connect and accept/getsockname.
/// With _GNU_SOURCE, glibc declares them as transparent unions
/// (__CONST_SOCKADDR_ARG / __SOCKADDR_ARG), which Zig does not convert
/// to implicitly; on macOS they are plain pointers.
pub const ConstSockaddrArg = @typeInfo(@TypeOf(sys.bind)).@"fn".param_types[1].?;
pub const SockaddrArg = @typeInfo(@TypeOf(sys.accept)).@"fn".param_types[1].?;

pub fn constSockaddrArg(sa: *const sys.struct_sockaddr) ConstSockaddrArg {
    return if (@typeInfo(ConstSockaddrArg) == .@"union") .{ .__sockaddr__ = sa } else sa;
}

pub fn sockaddrArg(sa: ?*sys.struct_sockaddr) SockaddrArg {
    return if (@typeInfo(SockaddrArg) == .@"union") .{ .__sockaddr__ = sa } else sa;
}

/// bind(2).
pub fn bind(s: Fd, sa: *const sys.struct_sockaddr, len: sys.socklen_t) err.Error!void {
    if (sys.bind(s, constSockaddrArg(sa), len) != 0) return err.lastError();
}

/// connect(2). A non-blocking socket gives error.InProgress.
pub fn connect(s: Fd, sa: *const sys.struct_sockaddr, len: sys.socklen_t) err.Error!void {
    if (sys.connect(s, constSockaddrArg(sa), len) != 0) return err.lastError();
}

pub const SocketEnd = enum { local, remote };

/// getsockname / getpeername into `ss`. Returns the address length, or 0
/// on failure (errno is left set), like libzmq's get_socket_address.
pub fn getSocketAddress(s: Fd, end: SocketEnd, ss: *sys.struct_sockaddr_storage) sys.socklen_t {
    var len: sys.socklen_t = @sizeOf(sys.struct_sockaddr_storage);
    const sa = sockaddrArg(@ptrCast(ss));
    const rc = switch (end) {
        .local => sys.getsockname(s, sa, &len),
        .remote => sys.getpeername(s, sa, &len),
    };
    return if (rc != 0) 0 else len;
}

pub const PeerAddress = struct {
    /// AF_INET, AF_INET6, AF_UNIX...
    family: c_int,
    /// Numeric host, e.g. "127.0.0.1" or "::1"; points into the caller's buffer.
    ip: [:0]const u8,
};

/// The numeric address of a connected socket's peer, used for the
/// "Peer-Address" message property. Null if it cannot be determined
/// (libzmq returns 0 then).
pub fn getPeerIpAddress(s: Fd, buf: *[max_host_len]u8) ?PeerAddress {
    var ss: sys.struct_sockaddr_storage = undefined;
    const len = getSocketAddress(s, .remote, &ss);
    if (len == 0) {
        const e = err.errno();
        std.debug.assert(e != sys.EBADF and e != sys.EFAULT and e != sys.ENOTSOCK);
        return null;
    }
    const rc = sys.getnameinfo(@ptrCast(&ss), len, buf, buf.len, null, 0, sys.NI_NUMERICHOST);
    if (rc != 0) return null;
    return .{
        .family = @intCast(@as(*const sys.struct_sockaddr, @ptrCast(&ss)).sa_family),
        .ip = std.mem.sliceTo(@as([*:0]const u8, @ptrCast(buf)), 0),
    };
}

/// Sets IP_TOS, and IPV6_TCLASS where IPv6 is enabled.
pub fn setIpTypeOfService(s: Fd, iptos: c_int) void {
    var rc = sys.setsockopt(s, sys.IPPROTO_IP, sys.IP_TOS, &iptos, @sizeOf(c_int));
    std.debug.assert(rc == 0);

    rc = sys.setsockopt(s, sys.IPPROTO_IPV6, sys.IPV6_TCLASS, &iptos, @sizeOf(c_int));
    // Without IPv6 this fails with ENOPROTOOPT (Linux) or EINVAL (macOS).
    if (rc == -1) {
        const e = err.errno();
        std.debug.assert(e == sys.ENOPROTOOPT or e == sys.EINVAL);
    }
}

/// Sets SO_PRIORITY (Linux only; a no-op elsewhere).
pub fn setSocketPriority(s: Fd, priority: c_int) void {
    if (!is_linux) return;
    const rc = sys.setsockopt(s, sys.SOL_SOCKET, sys.SO_PRIORITY, &priority, @sizeOf(c_int));
    std.debug.assert(rc == 0);
}

/// Sets SO_NOSIGPIPE where it exists (macOS) so writing to a closed peer
/// does not raise SIGPIPE. error.Inval means the peer already reset the
/// connection: close the socket and retry.
pub fn setNosigpipe(s: Fd) err.Error!void {
    if (!@hasDecl(sys, "SO_NOSIGPIPE")) return;
    const set: c_int = 1;
    const rc = sys.setsockopt(s, sys.SOL_SOCKET, sys.SO_NOSIGPIPE, &set, @sizeOf(c_int));
    if (rc != 0 and err.errno() == sys.EINVAL) return error.Inval;
    std.debug.assert(rc == 0);
}

/// Binds the socket to a device (interface or VRF) with SO_BINDTODEVICE.
/// error.NotSup where the option does not exist (macOS).
pub fn bindToDevice(s: Fd, device: []const u8) err.Error!void {
    if (!is_linux) return error.NotSup;
    const rc = sys.setsockopt(s, sys.SOL_SOCKET, sys.SO_BINDTODEVICE, device.ptr, @intCast(device.len));
    if (rc != 0) {
        const e = err.errno();
        assertSuccessOrRecoverable(s, rc);
        return err.fromErrno(e);
    }
}

/// Marks the socket close-on-exec where it could not be created that way.
pub fn makeSocketNoninheritable(s: Fd) void {
    if (is_linux) return; // SOCK_CLOEXEC / accept4 already did it.
    const rc = sys.fcntl(s, sys.F_SETFD, @as(c_int, sys.FD_CLOEXEC));
    std.debug.assert(rc != -1);
}

/// Asserts that a failed socket call (`rc` == -1) failed for a network
/// reason, not because of a bug in the library. Leaves errno set to the
/// socket's pending error, if any.
pub fn assertSuccessOrRecoverable(s: Fd, rc: c_int) void {
    if (rc != -1) return;
    var e: c_int = 0;
    var len: sys.socklen_t = @sizeOf(c_int);
    // Handles both Berkeley-derived stacks and Solaris (which reports the
    // error through getsockopt's own errno).
    if (sys.getsockopt(s, sys.SOL_SOCKET, sys.SO_ERROR, &e, &len) == -1) e = err.errno();
    if (e != 0) {
        err.setErrno(e);
        std.debug.assert(e == sys.ECONNREFUSED or e == sys.ECONNRESET or e == sys.ECONNABORTED or
            e == sys.EINTR or e == sys.ETIMEDOUT or e == sys.EHOSTUNREACH or e == sys.ENETUNREACH or
            e == sys.ENETDOWN or e == sys.ENETRESET or e == sys.EINVAL);
    }
}

/// Environment variables naming the temporary directory, in order.
const tmp_env_vars = [_][*:0]const u8{ "TMPDIR", "TEMPDIR", "TMP" };

pub const IpcWildcard = struct {
    /// The fresh, private (0700) directory; remove it when done.
    dir: [:0]u8,
    /// `dir` ++ "/socket": the path to bind to.
    file: [:0]u8,

    pub fn deinit(self: IpcWildcard, allocator: std.mem.Allocator) void {
        allocator.free(self.dir);
        allocator.free(self.file);
    }
};

/// Creates a private directory for an "ipc://*" bind (libzmq
/// create_ipc_wildcard_address): mkdtemp under $TMPDIR, $TEMPDIR or $TMP
/// (the first that is a directory), else relative to the working directory.
pub fn createIpcWildcardAddress(allocator: std.mem.Allocator) err.Error!IpcWildcard {
    var tmp_dir: []const u8 = "";
    for (tmp_env_vars) |name| {
        const value = sys.getenv(name) orelse continue;
        var st: sys.struct_stat = undefined;
        // Use it only if it really is a directory.
        if (sys.stat(value, &st) == 0 and st.st_mode & sys.S_IFMT == sys.S_IFDIR) {
            tmp_dir = std.mem.span(@as([*:0]const u8, value));
            break;
        }
    }
    const sep: []const u8 = if (tmp_dir.len > 0 and tmp_dir[tmp_dir.len - 1] != '/') "/" else "";

    // mkdtemp creates the directory 0700 under a unique name, so nobody
    // else can race us to the socket file inside it.
    const dir = std.mem.concatWithSentinel(allocator, u8, &.{ tmp_dir, sep, "tmpXXXXXX" }, 0) catch return error.NoMem;
    errdefer allocator.free(dir);
    if (sys.mkdtemp(dir.ptr) == null) return err.lastError();
    errdefer _ = sys.rmdir(dir.ptr);

    const file = std.mem.concatWithSentinel(allocator, u8, &.{ dir, "/socket" }, 0) catch return error.NoMem;
    return .{ .dir = dir, .file = file };
}

// ---------------------------------------------------------------------------

const testing = std.testing;

test "openSocket is close-on-exec" {
    const s = try openSocket(sys.AF_INET, sys.SOCK_STREAM, sys.IPPROTO_TCP);
    defer fd_.close(s);
    try testing.expect(sys.fcntl(s, sys.F_GETFD, @as(c_int, 0)) & sys.FD_CLOEXEC != 0);
    unblockSocket(s);
    try testing.expect(sys.fcntl(s, sys.F_GETFL, @as(c_int, 0)) & sys.O_NONBLOCK != 0);
    setIpTypeOfService(s, 0x10);
    setSocketPriority(s, 1);
    if (!is_linux) try testing.expectError(error.NotSup, bindToDevice(s, "lo"));
}

test "createIpcWildcardAddress" {
    const w = try createIpcWildcardAddress(testing.allocator);
    defer w.deinit(testing.allocator);
    defer _ = sys.rmdir(w.dir.ptr);
    try testing.expect(std.mem.endsWith(u8, w.file, "/socket"));
    try testing.expect(std.mem.startsWith(u8, w.file, w.dir));
    var st: sys.struct_stat = undefined;
    try testing.expectEqual(@as(c_int, 0), sys.stat(w.dir.ptr, &st));
    try testing.expect(st.st_mode & sys.S_IFMT == sys.S_IFDIR);
    try testing.expect(st.st_mode & 0o777 == 0o700);
}
