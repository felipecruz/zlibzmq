// SPDX-License-Identifier: MPL-2.0
//! ZAP 1.0 client (RFC 27, libzmq's zap_client_t): the server side of a
//! security handshake asks the application's ZAP handler, over the
//! session's inproc pipe to "inproc://zeromq.zap.01", whether a peer may
//! connect.
//!
//! Request frames: "" | "1.0" | request id "1" | domain | peer address |
//!   local routing id | mechanism | credentials...
//! Reply frames:   "" | "1.0" | request id | status code | status text |
//!   user id | metadata
//!
//! A mechanism embeds a `ZapClient` next to its `Base` and passes the base
//! in. The PLAIN and CURVE servers embed a `CommonHandshake` instead
//! (libzmq's zap_client_common_handshake_t), which also tracks their state.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const msg_mod = @import("../core/msg.zig");
const Msg = msg_mod.Msg;
const Flags = msg_mod.Flags;
const mechanism_mod = @import("mechanism.zig");
const Base = mechanism_mod.Base;
const Status = mechanism_mod.Status;

pub const ZapClient = struct {
    /// Status code of the last valid reply: "200", "300", "400" or "500".
    status_code: [3]u8 = "000".*,

    pub const version = "1.0";
    pub const request_id = "1";
    pub const reply_frame_count = 7;

    pub fn statusCode(self: *const ZapClient) []const u8 {
        return &self.status_code;
    }

    /// Writes a ZAP request; `credentials` become one frame each.
    pub fn sendZapRequest(base: *const Base, mechanism: []const u8, credentials: []const []const u8) err.Error!void {
        try writeFrame(base, "", true); // address delimiter
        try writeFrame(base, version, true);
        try writeFrame(base, request_id, true);
        try writeFrame(base, base.config.zap_domain, true);
        try writeFrame(base, base.host.peerAddress(), true);
        try writeFrame(base, base.config.routing_id, true);
        try writeFrame(base, mechanism, credentials.len > 0);
        for (credentials, 0..) |cred, i| try writeFrame(base, cred, i + 1 < credentials.len);
    }

    fn writeFrame(base: *const Base, bytes: []const u8, more: bool) err.Error!void {
        var m: Msg = undefined;
        try m.initBuffer(bytes);
        if (more) m.setFlags(Flags.more);
        base.host.writeZapMsg(&m) catch |e| {
            m.close() catch unreachable;
            return e;
        };
    }

    /// Reads and validates a ZAP reply. Returns false if the reply has not
    /// arrived yet. On success the status code is stored, the user id and
    /// reply metadata go into the ZAP properties, and a non-200 status emits
    /// an auth-failure event. Malformed replies emit a protocol-error event
    /// and fail with error.Proto.
    pub fn receiveAndProcessZapReply(self: *ZapClient, base: *Base) err.Error!bool {
        var frames: [reply_frame_count]Msg = undefined;
        for (&frames) |*f| f.init();
        defer for (&frames) |*f| f.close() catch unreachable;

        for (&frames, 0..) |*f, i| {
            base.host.readZapMsg(f) catch |e| {
                // libzmq leaks frames already read here; a reply is written
                // atomically, so in practice this only happens at i == 0.
                if (e == error.Again) return false;
                return e;
            };
            if (f.hasMore() == (i == reply_frame_count - 1))
                return base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZAP_MALFORMED_REPLY);
        }

        if (frames[0].size() > 0)
            return base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZAP_UNSPECIFIED);
        if (!std.mem.eql(u8, frames[1].slice(), version))
            return base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZAP_BAD_VERSION);
        if (!std.mem.eql(u8, frames[2].slice(), request_id))
            return base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZAP_BAD_REQUEST_ID);

        const code = frames[3].slice();
        if (code.len != 3 or code[0] < '2' or code[0] > '5' or code[1] != '0' or code[2] != '0')
            return base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZAP_INVALID_STATUS_CODE);
        self.status_code = code[0..3].*;

        try base.setUserId(frames[5].slice());
        base.parseMetadata(frames[6].slice(), true) catch |e| switch (e) {
            error.NoMem => return e,
            else => return base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZAP_INVALID_METADATA),
        };

        self.handleZapStatusCode(base);
        return true;
    }

    /// Any status but 200 is reported to the monitor as an auth failure.
    fn handleZapStatusCode(self: *const ZapClient, base: *const Base) void {
        if (self.status_code[0] == '2') return;
        base.host.eventHandshakeFailedAuth(@as(c_int, self.status_code[0] - '0') * 100);
    }
};

/// Server states of the PLAIN and CURVE handshakes.
pub const ServerState = enum {
    waiting_for_hello,
    sending_welcome,
    waiting_for_initiate,
    waiting_for_zap_reply,
    sending_ready,
    sending_error,
    error_sent,
    ready,
};

/// The ZAP part of a PLAIN or CURVE server handshake: after the peer's
/// credentials go to ZAP, a 200 reply moves on to `zap_reply_ok_state`, a
/// 300 drops the peer silently and 400/500 send an ERROR command.
pub const CommonHandshake = struct {
    state: ServerState = .waiting_for_hello,
    zap_reply_ok_state: ServerState,
    zap: ZapClient = .{},

    pub const error_command_name = "\x05ERROR";

    pub fn status(self: *const CommonHandshake) Status {
        return switch (self.state) {
            .ready => .ready,
            .error_sent => .@"error",
            else => .handshaking,
        };
    }

    pub fn zapMsgAvailable(self: *CommonHandshake, base: *Base) err.Error!void {
        if (self.state != .waiting_for_zap_reply) return error.Fsm;
        try self.receiveAndProcessZapReply(base);
    }

    /// Reads the ZAP reply if it is there and picks the next state.
    pub fn receiveAndProcessZapReply(self: *CommonHandshake, base: *Base) err.Error!void {
        std.debug.assert(self.state == .waiting_for_zap_reply);
        if (!try self.zap.receiveAndProcessZapReply(base)) return;
        self.state = switch (self.zap.statusCode()[0]) {
            '2' => self.zap_reply_ok_state,
            // Temporary failure: disconnect without an ERROR (CurveZMQ RFC).
            '3' => .error_sent,
            else => .sending_error,
        };
    }

    /// ERROR command carrying the ZAP status code.
    pub fn produceError(self: *const CommonHandshake, m: *Msg) err.Error!void {
        const code = self.zap.statusCode();
        try m.initSize(error_command_name.len + 1 + code.len);
        const buf = m.slice();
        @memcpy(buf[0..error_command_name.len], error_command_name);
        buf[error_command_name.len] = @intCast(code.len);
        @memcpy(buf[error_command_name.len + 1 ..], code);
    }
};

const testing = std.testing;
const MockHost = @import("testing.zig").MockHost;

test "request frame layout" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    host.peer_address = "10.0.0.1";
    var b: Base = try .init(testing.allocator, .{ .socket_type = c.ZMQ_REP, .routing_id = "me", .zap_domain = "dom" }, host.host());
    defer b.deinit();

    try ZapClient.sendZapRequest(&b, "PLAIN", &.{ "user", "pass" });
    const expected = [_][]const u8{ "", "1.0", "1", "dom", "10.0.0.1", "me", "PLAIN", "user", "pass" };
    try testing.expectEqual(expected.len, host.written.items.len);
    for (expected, host.written.items, 0..) |e, w, i| {
        try testing.expectEqualStrings(e, w.data);
        try testing.expectEqual(i + 1 < expected.len, w.more);
    }
}

test "reply metadata and user id" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var b: Base = try .init(testing.allocator, .{ .socket_type = c.ZMQ_REP, .zap_domain = "dom" }, host.host());
    defer b.deinit();
    var zap: ZapClient = .{};

    try testing.expect(!try zap.receiveAndProcessZapReply(&b));
    try host.queueReply(&.{ "", "1.0", "1", "200", "OK", "anna", "\x05Hello\x00\x00\x00\x05World" });
    try testing.expect(try zap.receiveAndProcessZapReply(&b));
    try testing.expectEqualStrings("200", zap.statusCode());
    try testing.expectEqualStrings("anna", b.user_id);
    try testing.expectEqual(@as(usize, 2), b.zap_properties.items.len);
    try testing.expectEqualStrings("World", b.zap_properties.items[1].value);
    try testing.expectEqual(@as(usize, 0), host.auth_events.items.len + host.protocol_events.items.len);
}

test "reply status codes" {
    for ([_][]const u8{ "300", "400", "500" }, [_]c_int{ 300, 400, 500 }) |code, numeric| {
        var host: MockHost = .init(testing.allocator);
        defer host.deinit();
        var b: Base = try .init(testing.allocator, .{ .socket_type = c.ZMQ_REP, .zap_domain = "dom" }, host.host());
        defer b.deinit();
        var zap: ZapClient = .{};
        try host.queueReply(&.{ "", "1.0", "1", code, "", "", "" });
        try testing.expect(try zap.receiveAndProcessZapReply(&b));
        try testing.expectEqualStrings(code, zap.statusCode());
        try testing.expectEqualSlices(c_int, &.{numeric}, host.auth_events.items);
    }
}

test "malformed replies" {
    const Case = struct { frames: []const []const u8, code: c_int };
    const cases = [_]Case{
        .{ .frames = &.{ "x", "1.0", "1", "200", "", "", "" }, .code = c.ZMQ_PROTOCOL_ERROR_ZAP_UNSPECIFIED },
        .{ .frames = &.{ "", "2.0", "1", "200", "", "", "" }, .code = c.ZMQ_PROTOCOL_ERROR_ZAP_BAD_VERSION },
        .{ .frames = &.{ "", "1.0", "2", "200", "", "", "" }, .code = c.ZMQ_PROTOCOL_ERROR_ZAP_BAD_REQUEST_ID },
        .{ .frames = &.{ "", "1.0", "1", "201", "", "", "" }, .code = c.ZMQ_PROTOCOL_ERROR_ZAP_INVALID_STATUS_CODE },
        .{ .frames = &.{ "", "1.0", "1", "600", "", "", "" }, .code = c.ZMQ_PROTOCOL_ERROR_ZAP_INVALID_STATUS_CODE },
        .{ .frames = &.{ "", "1.0", "1", "20", "", "", "" }, .code = c.ZMQ_PROTOCOL_ERROR_ZAP_INVALID_STATUS_CODE },
        .{ .frames = &.{ "", "1.0", "1", "200", "", "", "\x05Hello\x00" }, .code = c.ZMQ_PROTOCOL_ERROR_ZAP_INVALID_METADATA },
        // Too few frames: the last one read still has no MORE flag.
        .{ .frames = &.{ "", "1.0", "1", "200" }, .code = c.ZMQ_PROTOCOL_ERROR_ZAP_MALFORMED_REPLY },
    };
    for (cases) |case| {
        var host: MockHost = .init(testing.allocator);
        defer host.deinit();
        var b: Base = try .init(testing.allocator, .{ .socket_type = c.ZMQ_REP, .zap_domain = "dom" }, host.host());
        defer b.deinit();
        var zap: ZapClient = .{};
        try host.queueReply(case.frames);
        try testing.expectError(error.Proto, zap.receiveAndProcessZapReply(&b));
        try testing.expectEqualSlices(c_int, &.{case.code}, host.protocol_events.items);
    }

    // Too many frames: the seventh still has MORE set.
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var b: Base = try .init(testing.allocator, .{ .socket_type = c.ZMQ_REP, .zap_domain = "dom" }, host.host());
    defer b.deinit();
    var zap: ZapClient = .{};
    try host.queueReply(&.{ "", "1.0", "1", "200", "", "", "", "extra" });
    try testing.expectError(error.Proto, zap.receiveAndProcessZapReply(&b));
    try testing.expectEqualSlices(c_int, &.{c.ZMQ_PROTOCOL_ERROR_ZAP_MALFORMED_REPLY}, host.protocol_events.items);
}
