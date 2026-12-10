// SPDX-License-Identifier: MPL-2.0
//! UNIX domain socket addresses for the ipc:// transport (libzmq
//! src/ipc_address.cpp). A leading '@' names a socket in Linux's abstract
//! namespace: it is stored as a leading NUL byte.

const std = @import("std");
const sys = @import("sys");
const err = @import("../core/err.zig");

pub const IpcAddress = struct {
    address: sys.struct_sockaddr_un,
    len: sys.socklen_t,

    const path_offset = @offsetOf(sys.struct_sockaddr_un, "sun_path");
    const path_capacity = @sizeOf(@FieldType(sys.struct_sockaddr_un, "sun_path"));

    /// Longest string `toString` can produce: "ipc://" + sun_path.
    pub const max_string_len = "ipc://".len + path_capacity;

    pub fn init() IpcAddress {
        return .{ .address = std.mem.zeroes(sys.struct_sockaddr_un), .len = 0 };
    }

    /// Wraps an address returned by accept/getsockname. A non-AF_UNIX
    /// address leaves the struct zeroed, so toString fails.
    pub fn fromSockaddr(sa: *const sys.struct_sockaddr, sa_len: sys.socklen_t) IpcAddress {
        std.debug.assert(sa_len > 0);
        var self = init();
        self.len = sa_len;
        if (sa.sa_family == sys.AF_UNIX) {
            const n = @min(@as(usize, @intCast(sa_len)), @sizeOf(sys.struct_sockaddr_un));
            const src: [*]const u8 = @ptrCast(sa);
            @memcpy(std.mem.asBytes(&self.address)[0..n], src[0..n]);
        }
        return self;
    }

    /// Sets up the address for `path` ("/tmp/sock", or "@name" for the
    /// abstract namespace). Errors: NameTooLong, Inval (a bare "@").
    pub fn resolve(self: *IpcAddress, path: []const u8) err.Error!void {
        // A NUL ends the path, as it would for a C caller.
        const p = if (std.mem.indexOfScalar(u8, path, 0)) |n| path[0..n] else path;
        // Room is needed for the terminating NUL.
        if (p.len >= path_capacity) return error.NameTooLong;
        if (p.len == 1 and p[0] == '@') return error.Inval;

        self.address.sun_family = @intCast(sys.AF_UNIX);
        const dst: []u8 = @ptrCast(&self.address.sun_path);
        @memset(dst, 0);
        @memcpy(dst[0..p.len], p);
        // Abstract sockets start with '\0'.
        if (p.len > 0 and p[0] == '@') dst[0] = 0;

        // The length covers the path but not a terminating NUL; abstract
        // names are length-delimited, so this matters for them.
        self.len = @intCast(path_offset + p.len);
    }

    /// Formats the address as "ipc://path" (or "ipc://@name") into `buf`.
    /// error.Inval if it is not an AF_UNIX address; error.NoBufs if `buf`
    /// is shorter than `max_string_len` would guarantee.
    pub fn toString(self: *const IpcAddress, buf: []u8) err.Error![]u8 {
        if (self.address.sun_family != sys.AF_UNIX) return error.Inval;

        const sun_path: []const u8 = @ptrCast(&self.address.sun_path);
        var w: std.Io.Writer = .fixed(buf);
        w.writeAll("ipc://") catch return error.NoBufs;
        var start: usize = 0;
        if (sun_path[0] == 0 and sun_path[1] != 0) {
            w.writeByte('@') catch return error.NoBufs;
            start = 1;
        }
        // sun_path need not be NUL-terminated (unix(7), NOTES): bound the
        // scan by the address length.
        const avail = @as(usize, @intCast(self.len)) -| path_offset -| start;
        const tail = sun_path[start..][0..@min(avail, path_capacity - start)];
        w.writeAll(std.mem.sliceTo(tail, 0)) catch return error.NoBufs;
        return w.buffered();
    }

    pub fn addr(self: *const IpcAddress) *const sys.struct_sockaddr {
        return @ptrCast(&self.address);
    }

    pub fn addrlen(self: *const IpcAddress) sys.socklen_t {
        return self.len;
    }
};

// ---------------------------------------------------------------------------

const testing = std.testing;
const builtin = @import("builtin");
const ip = @import("ip.zig");

test "resolve and toString" {
    var a = IpcAddress.init();
    try a.resolve("/tmp/zmq-test.sock");
    try testing.expectEqual(@as(sys.socklen_t, @intCast(IpcAddress.path_offset + 18)), a.addrlen());
    var buf: [IpcAddress.max_string_len]u8 = undefined;
    try testing.expectEqualStrings("ipc:///tmp/zmq-test.sock", try a.toString(&buf));

    // Round trip through fromSockaddr, as for getsockname.
    const b = IpcAddress.fromSockaddr(a.addr(), a.addrlen());
    try testing.expectEqualStrings("ipc:///tmp/zmq-test.sock", try b.toString(&buf));
}

test "abstract namespace" {
    var a = IpcAddress.init();
    try a.resolve("@zmq-abstract");
    const sun_path: []const u8 = @ptrCast(&a.address.sun_path);
    try testing.expectEqual(@as(u8, 0), sun_path[0]);
    try testing.expectEqualStrings("zmq-abstract", sun_path[1..13]);
    try testing.expectEqual(@as(sys.socklen_t, @intCast(IpcAddress.path_offset + 13)), a.addrlen());
    var buf: [IpcAddress.max_string_len]u8 = undefined;
    try testing.expectEqualStrings("ipc://@zmq-abstract", try a.toString(&buf));

    if (builtin.os.tag == .linux) {
        // The kernel accepts it, and getsockname gives back the same name.
        const s = sys.socket(sys.AF_UNIX, sys.SOCK_STREAM, 0);
        try testing.expect(s != -1);
        defer _ = sys.close(s);
        try ip.bind(s, a.addr(), a.addrlen());
        var ss: sys.struct_sockaddr_storage = undefined;
        const len = ip.getSocketAddress(s, .local, &ss);
        try testing.expect(len != 0);
        const b = IpcAddress.fromSockaddr(@ptrCast(&ss), len);
        try testing.expectEqualStrings("ipc://@zmq-abstract", try b.toString(&buf));
    }
}

test "errors" {
    var a = IpcAddress.init();
    try testing.expectError(error.Inval, a.resolve("@"));
    var long: [IpcAddress.path_capacity + 1]u8 = undefined;
    @memset(&long, 'x');
    long[0] = '/';
    try testing.expectError(error.NameTooLong, a.resolve(&long));
    try testing.expectError(error.NameTooLong, a.resolve(long[0..IpcAddress.path_capacity]));
    try a.resolve(long[0 .. IpcAddress.path_capacity - 1]);

    var buf: [IpcAddress.max_string_len]u8 = undefined;
    try testing.expectError(error.Inval, IpcAddress.init().toString(&buf));
    var small: [8]u8 = undefined;
    try testing.expectError(error.NoBufs, a.toString(&small));
}

test "bind and connect" {
    const w = try ip.createIpcWildcardAddress(testing.allocator);
    defer w.deinit(testing.allocator);
    defer _ = sys.rmdir(w.dir.ptr);
    defer _ = sys.unlink(w.file.ptr);

    var a = IpcAddress.init();
    try a.resolve(w.file);
    const l = sys.socket(sys.AF_UNIX, sys.SOCK_STREAM, 0);
    defer _ = sys.close(l);
    try ip.bind(l, a.addr(), a.addrlen());
    try testing.expectEqual(@as(c_int, 0), sys.listen(l, 1));
    const c = sys.socket(sys.AF_UNIX, sys.SOCK_STREAM, 0);
    defer _ = sys.close(c);
    try ip.connect(c, a.addr(), a.addrlen());
}
