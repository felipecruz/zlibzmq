// SPDX-License-Identifier: MPL-2.0
//! The NULL security mechanism (RFC 23, libzmq's null_mechanism_t).
//!
//! Each side sends one READY command carrying its properties and expects
//! one READY (or ERROR) back. With a ZAP domain set, the side first asks
//! the ZAP handler; a non-200 reply turns its READY into an ERROR command
//! carrying the status code (300 sends nothing: the peer is just dropped).

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const mechanism = @import("mechanism.zig");
const Base = mechanism.Base;
const Config = mechanism.Config;
const Host = mechanism.Host;
const Status = mechanism.Status;
const ZapClient = @import("zap_client.zig").ZapClient;

pub const NullMechanism = struct {
    base: Base,
    zap: ZapClient = .{},
    ready_command_sent: bool = false,
    error_command_sent: bool = false,
    ready_command_received: bool = false,
    error_command_received: bool = false,
    zap_request_sent: bool = false,
    zap_reply_received: bool = false,

    pub const ready_command_name = "\x05READY";
    pub const error_command_name = "\x05ERROR";
    const error_reason_len_size = 1;

    pub fn init(allocator: std.mem.Allocator, config: Config, host: Host) err.Error!NullMechanism {
        return .{ .base = try .init(allocator, config, host) };
    }

    pub fn deinit(self: *NullMechanism) void {
        self.base.deinit();
    }

    pub fn nextHandshakeCommand(self: *NullMechanism, m: *Msg) err.Error!void {
        if (self.ready_command_sent or self.error_command_sent) return error.Again;

        if (self.base.zapRequired() and !self.zap_reply_received) {
            if (self.zap_request_sent) return error.Again;
            if (self.base.host.zapConnect()) |_| {
                try ZapClient.sendZapRequest(&self.base, "NULL", &.{});
                self.zap_request_sent = true;
                // The reply is rarely here yet, but libzmq tries anyway: the
                // read also arms the pipe so zapMsgAvailable gets called.
                if (!try self.zap.receiveAndProcessZapReply(&self.base)) return error.Again;
                self.zap_reply_received = true;
            } else |e| {
                // Without a ZAP handler the peer is let in, unless
                // ZMQ_ZAP_ENFORCE_DOMAIN (off by default for compatibility).
                if (self.base.config.zap_enforce_domain) {
                    self.base.host.eventHandshakeFailedNoDetail(c.EFAULT);
                    return e;
                }
            }
        }

        if (self.zap_reply_received and !std.mem.eql(u8, self.zap.statusCode(), "200")) {
            self.error_command_sent = true;
            // 300 (temporary failure) closes silently, without ERROR.
            if (std.mem.eql(u8, self.zap.statusCode(), "300")) return error.Again;
            const code = self.zap.statusCode();
            try m.initSize(error_command_name.len + error_reason_len_size + code.len);
            const buf = m.slice();
            @memcpy(buf[0..error_command_name.len], error_command_name);
            buf[error_command_name.len] = @intCast(code.len);
            @memcpy(buf[error_command_name.len + error_reason_len_size ..], code);
            return;
        }

        try self.base.makeCommandWithBasicProperties(m, ready_command_name);
        self.ready_command_sent = true;
    }

    pub fn processHandshakeCommand(self: *NullMechanism, m: *Msg) err.Error!void {
        if (self.ready_command_received or self.error_command_received)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);

        const data = m.slice();
        if (std.mem.startsWith(u8, data, ready_command_name)) {
            try self.processReadyCommand(data);
        } else if (std.mem.startsWith(u8, data, error_command_name)) {
            try self.processErrorCommand(data);
        } else {
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        }
        try m.close();
        m.init();
    }

    /// Malformed metadata fails without a monitor event, as in libzmq.
    fn processReadyCommand(self: *NullMechanism, data: []const u8) err.Error!void {
        self.ready_command_received = true;
        return self.base.parseMetadata(data[ready_command_name.len..], false);
    }

    fn processErrorCommand(self: *NullMechanism, data: []const u8) err.Error!void {
        const fixed_prefix_size = error_command_name.len + error_reason_len_size;
        if (data.len < fixed_prefix_size)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR);
        const reason_len: usize = data[error_command_name.len];
        if (reason_len > data.len - fixed_prefix_size)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR);
        self.base.handleErrorReason(data[fixed_prefix_size..][0..reason_len]);
        self.error_command_received = true;
    }

    pub fn zapMsgAvailable(self: *NullMechanism) err.Error!void {
        if (self.zap_reply_received) return error.Fsm;
        if (try self.zap.receiveAndProcessZapReply(&self.base)) self.zap_reply_received = true;
    }

    pub fn encode(self: *NullMechanism, m: *Msg) err.Error!void {
        _ = .{ self, m };
    }

    pub fn decode(self: *NullMechanism, m: *Msg) err.Error!void {
        _ = .{ self, m };
    }

    pub fn status(self: *const NullMechanism) Status {
        if (self.ready_command_sent and self.ready_command_received) return .ready;
        const command_sent = self.ready_command_sent or self.error_command_sent;
        const command_received = self.ready_command_received or self.error_command_received;
        return if (command_sent and command_received) .@"error" else .handshaking;
    }
};

const testing = std.testing;
const MockHost = @import("testing.zig").MockHost;
const Mechanism = mechanism.Mechanism;

/// Sends `from`'s next command to `to`.
fn deliver(from: *Mechanism, to: *Mechanism) err.Error!void {
    var m: Msg = undefined;
    try from.nextHandshakeCommand(&m);
    defer m.close() catch unreachable;
    try to.processHandshakeCommand(&m);
}

fn command(bytes: []const u8) !Msg {
    var m: Msg = undefined;
    try m.initBuffer(bytes);
    return m;
}

test "client and server reach ready" {
    var client_host: MockHost = .init(testing.allocator);
    defer client_host.deinit();
    var server_host: MockHost = .init(testing.allocator);
    defer server_host.deinit();

    var client: Mechanism = try .init(testing.allocator, .null, .{
        .socket_type = c.ZMQ_DEALER,
        .routing_id = "client-1",
        .app_metadata = &.{.{ .name = "X-Hello", .value = "World" }},
    }, client_host.host());
    defer client.deinit();
    var server: Mechanism = try .init(testing.allocator, .null, .{
        .socket_type = c.ZMQ_ROUTER,
        .routing_id = "ignored-by-peer",
        .recv_routing_id = true,
    }, server_host.host());
    defer server.deinit();

    try testing.expectEqual(Status.handshaking, client.status());
    try deliver(&client, &server);
    try testing.expectEqual(Status.handshaking, server.status());
    try deliver(&server, &client);
    try testing.expectEqual(Status.ready, client.status());
    try testing.expectEqual(Status.ready, server.status());

    var m: Msg = undefined;
    try testing.expectError(error.Again, client.nextHandshakeCommand(&m));
    try testing.expectError(error.Again, server.nextHandshakeCommand(&m));
    try client.encode(&m);
    try client.decode(&m);

    // ROUTER takes the peer's Identity as its routing id.
    var rid: Msg = undefined;
    try server.peerRoutingId(&rid);
    defer rid.close() catch unreachable;
    try testing.expectEqualStrings("client-1", rid.slice());
    try testing.expect(rid.isRoutingId());

    const server_md = (try server.buildMetadata(&.{.{ .name = "Peer-Address", .value = "127.0.0.1" }})).?;
    defer server_md.release();
    try testing.expectEqualStrings("DEALER", server_md.get("Socket-Type").?);
    try testing.expectEqualStrings("client-1", server_md.get("Identity").?);
    try testing.expectEqualStrings("World", server_md.get("X-Hello").?);
    try testing.expectEqualStrings("127.0.0.1", server_md.get("Peer-Address").?);

    const client_md = (try client.buildMetadata(&.{})).?;
    defer client_md.release();
    try testing.expectEqualStrings("ROUTER", client_md.get("Socket-Type").?);
    try testing.expectEqualStrings("ignored-by-peer", client_md.get("Identity").?);
    // The DEALER doesn't want routing ids, so it keeps none.
    try testing.expectEqualStrings("", client.baseConst().peer_routing_id);
    try testing.expectEqualStrings("", client.getUserId());
    try testing.expectEqual(@as(usize, 0), client_host.protocol_events.items.len + server_host.protocol_events.items.len);
}

test "incompatible socket types" {
    var pub_host: MockHost = .init(testing.allocator);
    defer pub_host.deinit();
    var req_host: MockHost = .init(testing.allocator);
    defer req_host.deinit();
    var pub_m: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_PUB }, pub_host.host());
    defer pub_m.deinit();
    var req_m: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_REQ }, req_host.host());
    defer req_m.deinit();

    // libzmq fails with EINVAL here and leaves the monitor event to the
    // engine (ZMQ_EVENT_DISCONNECTED), so no handshake event is emitted.
    try testing.expectError(error.Inval, deliver(&pub_m, &req_m));
    try testing.expectError(error.Inval, deliver(&req_m, &pub_m));
    try testing.expectEqual(@as(usize, 0), pub_host.protocol_events.items.len + req_host.protocol_events.items.len);
}

test "malformed and unexpected commands" {
    const Case = struct { bytes: []const u8, err: err.Error, event: ?c_int };
    const cases = [_]Case{
        // Truncated property value / name; lone trailing byte.
        .{ .bytes = "\x05READY\x0bSocket-Type\x00\x00\x00\x06DEA", .err = error.Proto, .event = null },
        .{ .bytes = "\x05READY\x0bSock", .err = error.Proto, .event = null },
        .{ .bytes = "\x05READY\x0bSocket-Type\x00\x00\x00\x03REP\xff", .err = error.Proto, .event = null },
        .{ .bytes = "\x05HELLO", .err = error.Proto, .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND },
        .{ .bytes = "\x05READ", .err = error.Proto, .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND },
        .{ .bytes = "\x05ERROR", .err = error.Proto, .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR },
        .{ .bytes = "\x05ERROR\x05abc", .err = error.Proto, .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR },
    };
    for (cases) |case| {
        var host: MockHost = .init(testing.allocator);
        defer host.deinit();
        var mech: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_REQ }, host.host());
        defer mech.deinit();
        var m = try command(case.bytes);
        defer m.close() catch unreachable;
        try testing.expectError(case.err, mech.processHandshakeCommand(&m));
        if (case.event) |code| {
            try testing.expectEqualSlices(c_int, &.{code}, host.protocol_events.items);
        } else {
            try testing.expectEqual(@as(usize, 0), host.protocol_events.items.len);
        }
    }
}

test "second command is unexpected" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var mech: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_PAIR }, host.host());
    defer mech.deinit();
    var m = try command("\x05READY\x0bSocket-Type\x00\x00\x00\x04PAIR");
    try mech.processHandshakeCommand(&m);
    try testing.expectEqual(@as(usize, 0), m.size());
    try m.close();
    m = try command("\x05READY");
    defer m.close() catch unreachable;
    try testing.expectError(error.Proto, mech.processHandshakeCommand(&m));
    try testing.expectEqualSlices(c_int, &.{c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND}, host.protocol_events.items);
}

test "error command" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var mech: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_REQ }, host.host());
    defer mech.deinit();

    var ready: Msg = undefined;
    try mech.nextHandshakeCommand(&ready);
    try ready.close();
    var m = try command("\x05ERROR\x03400trailing");
    defer m.close() catch unreachable;
    try mech.processHandshakeCommand(&m);
    try testing.expectEqual(Status.@"error", mech.status());
    try testing.expectEqualSlices(c_int, &.{400}, host.auth_events.items);

    // A non-ZAP reason is accepted but reports nothing.
    var host2: MockHost = .init(testing.allocator);
    defer host2.deinit();
    var mech2: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_REQ }, host2.host());
    defer mech2.deinit();
    var m2 = try command("\x05ERROR\x04oops");
    defer m2.close() catch unreachable;
    try mech2.processHandshakeCommand(&m2);
    try testing.expectEqual(Status.handshaking, mech2.status());
    try testing.expectEqual(@as(usize, 0), host2.auth_events.items.len);
}

test "zap request and 200 reply" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    host.peer_address = "192.168.1.2";
    var mech: Mechanism = try .init(testing.allocator, .null, .{
        .socket_type = c.ZMQ_REP,
        .routing_id = "srv",
        .zap_domain = "global",
    }, host.host());
    defer mech.deinit();

    var m: Msg = undefined;
    try testing.expectError(error.Again, mech.nextHandshakeCommand(&m));
    try testing.expectEqual(@as(usize, 1), host.zap_connects);
    const expected = [_][]const u8{ "", "1.0", "1", "global", "192.168.1.2", "srv", "NULL" };
    try testing.expectEqual(expected.len, host.written.items.len);
    for (expected, host.written.items, 0..) |e, w, i| {
        try testing.expectEqualStrings(e, w.data);
        try testing.expectEqual(i + 1 < expected.len, w.more);
    }
    // Waiting for the reply: no new request.
    try testing.expectError(error.Again, mech.nextHandshakeCommand(&m));
    try testing.expectEqual(expected.len, host.written.items.len);

    try host.queueReply(&.{ "", "1.0", "1", "200", "OK", "joe", "\x05X-Zap\x00\x00\x00\x01z" });
    try mech.zapMsgAvailable();
    try testing.expectError(error.Fsm, mech.zapMsgAvailable());
    try testing.expectEqualStrings("joe", mech.getUserId());

    try mech.nextHandshakeCommand(&m);
    defer m.close() catch unreachable;
    try testing.expect(std.mem.startsWith(u8, m.slice(), NullMechanism.ready_command_name));

    var peer = try command("\x05READY\x0bSocket-Type\x00\x00\x00\x03REQ");
    defer peer.close() catch unreachable;
    try mech.processHandshakeCommand(&peer);
    try testing.expectEqual(Status.ready, mech.status());
    const md = (try mech.buildMetadata(&.{})).?;
    defer md.release();
    try testing.expectEqualStrings("joe", md.get("User-Id").?);
    try testing.expectEqualStrings("z", md.get("X-Zap").?);
    try testing.expectEqualStrings("REQ", md.get("Socket-Type").?);
}

test "zap reply already available" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    try host.queueReply(&.{ "", "1.0", "1", "200", "", "", "" });
    var mech: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_REP, .zap_domain = "d" }, host.host());
    defer mech.deinit();
    var m: Msg = undefined;
    try mech.nextHandshakeCommand(&m);
    defer m.close() catch unreachable;
    try testing.expect(std.mem.startsWith(u8, m.slice(), NullMechanism.ready_command_name));
}

test "zap denial sends error command" {
    inline for (.{ "400", "500" }, .{ 400, 500 }) |code, numeric| {
        var host: MockHost = .init(testing.allocator);
        defer host.deinit();
        var mech: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_REP, .zap_domain = "d" }, host.host());
        defer mech.deinit();
        var m: Msg = undefined;
        try testing.expectError(error.Again, mech.nextHandshakeCommand(&m));
        try host.queueReply(&.{ "", "1.0", "1", code, "denied", "", "" });
        try mech.zapMsgAvailable();
        try testing.expectEqualSlices(c_int, &.{numeric}, host.auth_events.items);

        try mech.nextHandshakeCommand(&m);
        defer m.close() catch unreachable;
        try testing.expectEqualStrings("\x05ERROR\x03" ++ code, m.slice());
        var again: Msg = undefined;
        try testing.expectError(error.Again, mech.nextHandshakeCommand(&again));

        var peer = try command("\x05READY\x0bSocket-Type\x00\x00\x00\x03REQ");
        defer peer.close() catch unreachable;
        try mech.processHandshakeCommand(&peer);
        try testing.expectEqual(Status.@"error", mech.status());
    }
}

test "zap 300 closes silently" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    try host.queueReply(&.{ "", "1.0", "1", "300", "later", "", "" });
    var mech: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_REP, .zap_domain = "d" }, host.host());
    defer mech.deinit();
    var m: Msg = undefined;
    try testing.expectError(error.Again, mech.nextHandshakeCommand(&m));
    try testing.expectError(error.Again, mech.nextHandshakeCommand(&m));
    try testing.expectEqualSlices(c_int, &.{300}, host.auth_events.items);
    var peer = try command("\x05READY\x0bSocket-Type\x00\x00\x00\x03REQ");
    defer peer.close() catch unreachable;
    try mech.processHandshakeCommand(&peer);
    try testing.expectEqual(Status.@"error", mech.status());
}

test "malformed zap reply fails the handshake" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    try host.queueReply(&.{ "", "1.1", "1", "200", "", "", "" });
    var mech: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_REP, .zap_domain = "d" }, host.host());
    defer mech.deinit();
    var m: Msg = undefined;
    try testing.expectError(error.Proto, mech.nextHandshakeCommand(&m));
    try testing.expectEqualSlices(c_int, &.{c.ZMQ_PROTOCOL_ERROR_ZAP_BAD_VERSION}, host.protocol_events.items);
}

test "no zap handler" {
    // Not enforced: the handshake goes on without ZAP.
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    host.zap_connect_result = error.ConnRefused;
    var mech: Mechanism = try .init(testing.allocator, .null, .{ .socket_type = c.ZMQ_REP, .zap_domain = "d" }, host.host());
    defer mech.deinit();
    var m: Msg = undefined;
    try mech.nextHandshakeCommand(&m);
    defer m.close() catch unreachable;
    try testing.expect(std.mem.startsWith(u8, m.slice(), NullMechanism.ready_command_name));
    try testing.expectEqual(@as(usize, 0), host.written.items.len);

    // Enforced: the handshake fails.
    var host2: MockHost = .init(testing.allocator);
    defer host2.deinit();
    host2.zap_connect_result = error.ConnRefused;
    var mech2: Mechanism = try .init(testing.allocator, .null, .{
        .socket_type = c.ZMQ_REP,
        .zap_domain = "d",
        .zap_enforce_domain = true,
    }, host2.host());
    defer mech2.deinit();
    var m2: Msg = undefined;
    try testing.expectError(error.ConnRefused, mech2.nextHandshakeCommand(&m2));
    try testing.expectEqualSlices(c_int, &.{c.EFAULT}, host2.no_detail_events.items);
}
