// SPDX-License-Identifier: MPL-2.0
//! Test double for `mechanism.Host`: records ZAP request frames and monitor
//! events, and serves queued ZAP reply frames. Only imported by tests.

const std = @import("std");
const err = @import("../core/err.zig");
const msg_mod = @import("../core/msg.zig");
const Msg = msg_mod.Msg;
const Flags = msg_mod.Flags;
const Host = @import("mechanism.zig").Host;

pub const MockHost = struct {
    allocator: std.mem.Allocator,
    peer_address: []const u8 = "127.0.0.1",
    zap_connect_result: err.Error!void = {},
    zap_connects: usize = 0,
    written: std.ArrayList(Frame) = .empty,
    replies: std.ArrayList(Msg) = .empty,
    next_reply: usize = 0,
    protocol_events: std.ArrayList(c_int) = .empty,
    auth_events: std.ArrayList(c_int) = .empty,
    no_detail_events: std.ArrayList(c_int) = .empty,

    pub const Frame = struct { data: []u8, more: bool };

    pub fn init(allocator: std.mem.Allocator) MockHost {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *MockHost) void {
        for (self.written.items) |f| self.allocator.free(f.data);
        self.written.deinit(self.allocator);
        for (self.replies.items[self.next_reply..]) |*m| m.close() catch unreachable;
        self.replies.deinit(self.allocator);
        self.protocol_events.deinit(self.allocator);
        self.auth_events.deinit(self.allocator);
        self.no_detail_events.deinit(self.allocator);
    }

    /// Queues a reply; every frame but the last gets MORE.
    pub fn queueReply(self: *MockHost, frames: []const []const u8) !void {
        for (frames, 0..) |f, i| {
            var m: Msg = undefined;
            try m.initBuffer(f);
            if (i + 1 < frames.len) m.setFlags(Flags.more);
            try self.replies.append(self.allocator, m);
        }
    }

    pub fn host(self: *MockHost) Host {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable: Host.VTable = .{
        .zapConnect = zapConnect,
        .writeZapMsg = writeZapMsg,
        .readZapMsg = readZapMsg,
        .peerAddress = peerAddress,
        .eventHandshakeFailedNoDetail = eventNoDetail,
        .eventHandshakeFailedProtocol = eventProtocol,
        .eventHandshakeFailedAuth = eventAuth,
    };

    fn from(ptr: *anyopaque) *MockHost {
        return @ptrCast(@alignCast(ptr));
    }

    fn zapConnect(ptr: *anyopaque) err.Error!void {
        const self = from(ptr);
        self.zap_connects += 1;
        return self.zap_connect_result;
    }

    fn writeZapMsg(ptr: *anyopaque, m: *Msg) err.Error!void {
        const self = from(ptr);
        const data = self.allocator.dupe(u8, m.slice()) catch return error.NoMem;
        self.written.append(self.allocator, .{ .data = data, .more = m.hasMore() }) catch {
            self.allocator.free(data);
            return error.NoMem;
        };
        try m.close();
        m.init();
    }

    fn readZapMsg(ptr: *anyopaque, m: *Msg) err.Error!void {
        const self = from(ptr);
        if (self.next_reply == self.replies.items.len) return error.Again;
        m.* = self.replies.items[self.next_reply];
        self.next_reply += 1;
    }

    fn peerAddress(ptr: *anyopaque) []const u8 {
        return from(ptr).peer_address;
    }

    fn eventNoDetail(ptr: *anyopaque, errno: c_int) void {
        const self = from(ptr);
        self.no_detail_events.append(self.allocator, errno) catch @panic("OOM");
    }

    fn eventProtocol(ptr: *anyopaque, code: c_int) void {
        const self = from(ptr);
        self.protocol_events.append(self.allocator, code) catch @panic("OOM");
    }

    fn eventAuth(ptr: *anyopaque, status_code: c_int) void {
        const self = from(ptr);
        self.auth_events.append(self.allocator, status_code) catch @panic("OOM");
    }
};
