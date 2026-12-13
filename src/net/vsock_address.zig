// SPDX-License-Identifier: MPL-2.0
//! vsock:// endpoint addresses (libzmq src/vsock_address.cpp, Linux only):
//! "cid:port" for virtual machine sockets (AF_VSOCK). The cid may be "*"
//! or "-1" (any), "@" (VMADDR_CID_LOCAL, the loopback); the port "*" or
//! "-1" (any).

const std = @import("std");
const builtin = @import("builtin");
const sys = @import("sys");
const err = @import("../core/err.zig");

pub const supported = builtin.os.tag == .linux;

/// VMADDR_CID_ANY / VMADDR_PORT_ANY, VMADDR_CID_LOCAL.
const any: u32 = 0xffff_ffff;
const cid_local: u32 = 1;

pub const VsockAddress = struct {
    cid: u32 = any,
    port: u32 = any,

    pub fn resolve(self: *VsockAddress, name: []const u8) err.Error!void {
        const colon = std.mem.lastIndexOfScalar(u8, name, ':') orelse return error.Inval;
        const cid_str = name[0..colon];
        const port_str = name[colon + 1 ..];
        if (cid_str.len == 0 or port_str.len == 0) return error.Inval;
        self.cid = if (std.mem.eql(u8, cid_str, "@")) cid_local else try parseOrAny(cid_str);
        self.port = try parseOrAny(port_str);
    }

    fn parseOrAny(s: []const u8) err.Error!u32 {
        if (std.mem.eql(u8, s, "*") or std.mem.eql(u8, s, "-1")) return any;
        return std.fmt.parseInt(u32, s, 10) catch error.Inval;
    }

    /// The sockaddr_vm (Linux).
    pub fn sockaddr(self: VsockAddress) sys.struct_sockaddr_vm {
        var sa = std.mem.zeroes(sys.struct_sockaddr_vm);
        sa.svm_family = @intCast(sys.AF_VSOCK);
        sa.svm_cid = self.cid;
        sa.svm_port = self.port;
        return sa;
    }

    pub fn fromSockaddr(sa: *const sys.struct_sockaddr_vm) VsockAddress {
        return .{ .cid = sa.svm_cid, .port = sa.svm_port };
    }

    /// "vsock://cid:port", "*" for any.
    pub fn toString(self: VsockAddress, buf: []u8) error{NoSpaceLeft}![]u8 {
        var w: std.Io.Writer = .fixed(buf);
        w.writeAll("vsock://") catch return error.NoSpaceLeft;
        if (self.cid == any) w.writeAll("*") catch return error.NoSpaceLeft else w.print("{d}", .{self.cid}) catch return error.NoSpaceLeft;
        w.writeAll(":") catch return error.NoSpaceLeft;
        if (self.port == any) w.writeAll("*") catch return error.NoSpaceLeft else w.print("{d}", .{self.port}) catch return error.NoSpaceLeft;
        return w.buffered();
    }

    pub const max_string_len = "vsock://".len + 10 + 1 + 10;
};

test "resolve and print" {
    var a: VsockAddress = .{};
    try a.resolve("@:5562");
    try std.testing.expectEqual(@as(u32, 1), a.cid);
    try std.testing.expectEqual(@as(u32, 5562), a.port);
    var buf: [VsockAddress.max_string_len]u8 = undefined;
    try std.testing.expectEqualStrings("vsock://1:5562", try a.toString(&buf));
    try a.resolve("*:-1");
    try std.testing.expectEqualStrings("vsock://*:*", try a.toString(&buf));
    try std.testing.expectError(error.Inval, a.resolve("3"));
    try std.testing.expectError(error.Inval, a.resolve(":5"));
    try std.testing.expectError(error.Inval, a.resolve("x:5"));
}
