// SPDX-License-Identifier: MPL-2.0
//! Error model. Inside the library everything returns Zig errors; the C ABI
//! layer converts them to errno values with `toErrno`/`setErrno`.

const std = @import("std");
const c = @import("zmq_h");

pub const Error = error{
    Again,
    Inval,
    NotSup,
    ProtoNoSupport,
    NoBufs,
    NetDown,
    AddrInUse,
    AddrNotAvail,
    ConnRefused,
    InProgress,
    NotSock,
    MsgSize,
    AfNoSupport,
    NetUnreach,
    ConnAborted,
    ConnReset,
    NotConn,
    TimedOut,
    HostUnreach,
    NetReset,
    Intr,
    Fault,
    NoMem,
    NoEnt,
    NoDev,
    MFile,
    Acces,
    Pipe,
    BadF,
    /// EPROTO: malformed ZMTP input or a ZMTP/ZAP handshake protocol violation.
    Proto,
    NameTooLong,
    /// libzmq-specific
    Fsm,
    NoCompatProto,
    Term,
    MThread,
    /// An errno we have no name for; the raw value is kept in `unexpected_errno`.
    Unexpected,
};

const Entry = struct { err: Error, errno: c_int };

const table = [_]Entry{
    .{ .err = error.Again, .errno = c.EAGAIN },
    .{ .err = error.Inval, .errno = c.EINVAL },
    .{ .err = error.NotSup, .errno = c.ENOTSUP },
    .{ .err = error.ProtoNoSupport, .errno = c.EPROTONOSUPPORT },
    .{ .err = error.NoBufs, .errno = c.ENOBUFS },
    .{ .err = error.NetDown, .errno = c.ENETDOWN },
    .{ .err = error.AddrInUse, .errno = c.EADDRINUSE },
    .{ .err = error.AddrNotAvail, .errno = c.EADDRNOTAVAIL },
    .{ .err = error.ConnRefused, .errno = c.ECONNREFUSED },
    .{ .err = error.InProgress, .errno = c.EINPROGRESS },
    .{ .err = error.NotSock, .errno = c.ENOTSOCK },
    .{ .err = error.MsgSize, .errno = c.EMSGSIZE },
    .{ .err = error.AfNoSupport, .errno = c.EAFNOSUPPORT },
    .{ .err = error.NetUnreach, .errno = c.ENETUNREACH },
    .{ .err = error.ConnAborted, .errno = c.ECONNABORTED },
    .{ .err = error.ConnReset, .errno = c.ECONNRESET },
    .{ .err = error.NotConn, .errno = c.ENOTCONN },
    .{ .err = error.TimedOut, .errno = c.ETIMEDOUT },
    .{ .err = error.HostUnreach, .errno = c.EHOSTUNREACH },
    .{ .err = error.NetReset, .errno = c.ENETRESET },
    .{ .err = error.Intr, .errno = c.EINTR },
    .{ .err = error.Fault, .errno = c.EFAULT },
    .{ .err = error.NoMem, .errno = c.ENOMEM },
    .{ .err = error.NoEnt, .errno = c.ENOENT },
    .{ .err = error.NoDev, .errno = c.ENODEV },
    .{ .err = error.MFile, .errno = c.EMFILE },
    .{ .err = error.Acces, .errno = c.EACCES },
    .{ .err = error.Pipe, .errno = c.EPIPE },
    .{ .err = error.BadF, .errno = c.EBADF },
    .{ .err = error.Proto, .errno = c.EPROTO },
    .{ .err = error.NameTooLong, .errno = c.ENAMETOOLONG },
    .{ .err = error.Fsm, .errno = c.EFSM },
    .{ .err = error.NoCompatProto, .errno = c.ENOCOMPATPROTO },
    .{ .err = error.Term, .errno = c.ETERM },
    .{ .err = error.MThread, .errno = c.EMTHREAD },
};

pub threadlocal var unexpected_errno: c_int = 0;

pub fn toErrno(e: Error) c_int {
    if (e == error.Unexpected) return unexpected_errno;
    inline for (table) |entry| {
        if (e == entry.err) return entry.errno;
    }
    unreachable;
}

pub fn fromErrno(value: c_int) Error {
    inline for (table) |entry| {
        if (value == entry.errno) return entry.err;
    }
    // EWOULDBLOCK may differ from EAGAIN on some platforms.
    if (value == c.EWOULDBLOCK) return error.Again;
    unexpected_errno = value;
    return error.Unexpected;
}

/// Current libc errno of the calling thread.
pub fn errno() c_int {
    return std.c._errno().*;
}

pub fn setErrno(value: c_int) void {
    std.c._errno().* = value;
}

/// Converts the libc errno left by a failed libc call into a Zig error.
pub fn lastError() Error {
    return fromErrno(errno());
}

extern "c" fn strerror(errnum: c_int) [*:0]const u8;

pub fn strError(errnum: c_int) [*:0]const u8 {
    return switch (errnum) {
        c.EFSM => "Operation cannot be accomplished in current state",
        c.ENOCOMPATPROTO => "The protocol is not compatible with the socket type",
        c.ETERM => "Context was terminated",
        c.EMTHREAD => "No thread available",
        c.EHOSTUNREACH => "Host unreachable",
        else => strerror(errnum),
    };
}

test "errno round trip" {
    inline for (table) |entry| {
        try std.testing.expectEqual(entry.errno, toErrno(fromErrno(entry.errno)));
    }
    try std.testing.expectEqual(error.Unexpected, fromErrno(99999));
    try std.testing.expectEqual(@as(c_int, 99999), toErrno(error.Unexpected));
}
