// SPDX-License-Identifier: MPL-2.0
//! The PLAIN security mechanism (RFC 24, libzmq's plain_client_t and
//! plain_server_t): clear-text username and password, checked by the
//! server's ZAP handler. It authenticates but does not encrypt.
//!
//!   client                         server
//!   HELLO username password  --->
//!                                  (ZAP request; 200 goes on)
//!                          <---    WELCOME
//!   INITIATE metadata        --->
//!                          <---    READY metadata
//!
//! A 400/500 ZAP reply makes the server send ERROR instead of WELCOME; a 300
//! drops the client without a word. Unlike NULL, a PLAIN server needs a ZAP
//! handler: without one the handshake fails.
//!
//! libzmq's PLAIN ERROR is not the RFC's: plain_common.hpp spells the name
//! "\x05ERROR" in C, where a hex escape swallows every hex digit after it,
//! so "\x05E" is one byte (0x5E) and the command goes out as "^RROR" plus
//! the reason. libzmq's PLAIN client only accepts that form. To interoperate
//! the server sends libzmq's bytes and the client accepts both.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const mechanism = @import("mechanism.zig");
const Base = mechanism.Base;
const Config = mechanism.Config;
const Host = mechanism.Host;
const Status = mechanism.Status;
const zap_client = @import("zap_client.zig");
const CommonHandshake = zap_client.CommonHandshake;
const ZapClient = zap_client.ZapClient;

pub const hello_prefix = "\x05HELLO";
pub const welcome_prefix = "\x07WELCOME";
pub const initiate_prefix = "\x08INITIATE";
pub const ready_prefix = "\x05READY";
pub const error_prefix = mechanism.error_command_name;
/// What libzmq's PLAIN actually sends and expects (see above).
pub const libzmq_error_prefix = "^RROR";

pub const PlainClient = struct {
    base: Base,
    state: State = .sending_hello,

    const State = enum {
        sending_hello,
        waiting_for_welcome,
        sending_initiate,
        waiting_for_ready,
        error_command_received,
        ready,
    };

    pub fn init(allocator: std.mem.Allocator, config: Config, host: Host) err.Error!PlainClient {
        std.debug.assert(config.plain_username.len <= std.math.maxInt(u8));
        std.debug.assert(config.plain_password.len <= std.math.maxInt(u8));
        return .{ .base = try .init(allocator, config, host) };
    }

    pub fn deinit(self: *PlainClient) void {
        self.base.deinit();
    }

    pub fn nextHandshakeCommand(self: *PlainClient, m: *Msg) err.Error!void {
        switch (self.state) {
            .sending_hello => {
                try self.produceHello(m);
                self.state = .waiting_for_welcome;
            },
            .sending_initiate => {
                try self.base.makeCommandWithBasicProperties(m, initiate_prefix);
                self.state = .waiting_for_ready;
            },
            else => return error.Again,
        }
    }

    pub fn processHandshakeCommand(self: *PlainClient, m: *Msg) err.Error!void {
        const data = m.slice();
        if (std.mem.startsWith(u8, data, welcome_prefix)) {
            try self.processWelcome(data);
        } else if (std.mem.startsWith(u8, data, ready_prefix)) {
            try self.processReady(data);
        } else if (std.mem.startsWith(u8, data, error_prefix)) {
            try self.processError(data, error_prefix.len);
        } else if (std.mem.startsWith(u8, data, libzmq_error_prefix)) {
            try self.processError(data, libzmq_error_prefix.len);
        } else {
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        }
        try m.close();
        m.init();
    }

    fn produceHello(self: *const PlainClient, m: *Msg) err.Error!void {
        const username = self.base.config.plain_username;
        const password = self.base.config.plain_password;
        try m.initSize(hello_prefix.len + 1 + username.len + 1 + password.len);
        const buf = m.slice();
        @memcpy(buf[0..hello_prefix.len], hello_prefix);
        var i: usize = hello_prefix.len;
        buf[i] = @intCast(username.len);
        i += 1;
        @memcpy(buf[i..][0..username.len], username);
        i += username.len;
        buf[i] = @intCast(password.len);
        i += 1;
        @memcpy(buf[i..][0..password.len], password);
    }

    fn processWelcome(self: *PlainClient, data: []const u8) err.Error!void {
        if (self.state != .waiting_for_welcome)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        if (data.len != welcome_prefix.len)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_WELCOME);
        self.state = .sending_initiate;
    }

    fn processReady(self: *PlainClient, data: []const u8) err.Error!void {
        if (self.state != .waiting_for_ready)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        self.base.parseMetadata(data[ready_prefix.len..], false) catch |e| {
            if (e != error.NoMem) self.base.host.eventHandshakeFailedProtocol(c.ZMQ_PROTOCOL_ERROR_ZMTP_INVALID_METADATA);
            return e;
        };
        self.state = .ready;
    }

    fn processError(self: *PlainClient, data: []const u8, prefix_len: usize) err.Error!void {
        if (self.state != .waiting_for_welcome and self.state != .waiting_for_ready)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        try self.base.processErrorCommand(data, prefix_len);
        self.state = .error_command_received;
    }

    pub fn zapMsgAvailable(_: *PlainClient) err.Error!void {
        return error.Fsm;
    }

    pub fn encode(_: *PlainClient, _: *Msg) err.Error!void {}

    pub fn decode(_: *PlainClient, _: *Msg) err.Error!void {}

    pub fn status(self: *const PlainClient) Status {
        return switch (self.state) {
            .ready => .ready,
            .error_command_received => .@"error",
            else => .handshaking,
        };
    }
};

pub const PlainServer = struct {
    base: Base,
    handshake: CommonHandshake = .{ .zap_reply_ok_state = .sending_welcome },

    pub fn init(allocator: std.mem.Allocator, config: Config, host: Host) err.Error!PlainServer {
        return .{ .base = try .init(allocator, config, host) };
    }

    pub fn deinit(self: *PlainServer) void {
        self.base.deinit();
    }

    pub fn nextHandshakeCommand(self: *PlainServer, m: *Msg) err.Error!void {
        switch (self.handshake.state) {
            .sending_welcome => {
                try m.initBuffer(welcome_prefix);
                self.handshake.state = .waiting_for_initiate;
            },
            .sending_ready => {
                try self.base.makeCommandWithBasicProperties(m, ready_prefix);
                self.handshake.state = .ready;
            },
            .sending_error => {
                try self.produceError(m);
                self.handshake.state = .error_sent;
            },
            else => return error.Again,
        }
    }

    pub fn processHandshakeCommand(self: *PlainServer, m: *Msg) err.Error!void {
        switch (self.handshake.state) {
            .waiting_for_hello => try self.processHello(m),
            .waiting_for_initiate => try self.processInitiate(m.slice()),
            else => return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNSPECIFIED),
        }
        try m.close();
        m.init();
    }

    fn processHello(self: *PlainServer, m: *Msg) err.Error!void {
        try self.base.checkBasicCommandStructure(m);
        const data = m.slice();
        if (!std.mem.startsWith(u8, data, hello_prefix))
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);

        // username-length, username, password-length, password, nothing else.
        var rest = data[hello_prefix.len..];
        if (rest.len < 1) return self.malformedHello();
        const username_len: usize = rest[0];
        rest = rest[1..];
        if (rest.len < username_len) return self.malformedHello();
        const username = rest[0..username_len];
        rest = rest[username_len..];
        if (rest.len < 1) return self.malformedHello();
        const password_len: usize = rest[0];
        rest = rest[1..];
        if (rest.len != password_len) return self.malformedHello();
        const password = rest;

        self.base.host.zapConnect() catch |e| {
            self.base.host.eventHandshakeFailedNoDetail(c.EFAULT);
            return e;
        };
        try ZapClient.sendZapRequest(&self.base, "PLAIN", &.{ username, password });
        self.handshake.state = .waiting_for_zap_reply;
        // The reply is rarely here yet, but reading arms the ZAP pipe.
        try self.handshake.receiveAndProcessZapReply(&self.base);
    }

    /// libzmq's PLAIN ERROR: "^RROR", reason length, ZAP status code.
    fn produceError(self: *const PlainServer, m: *Msg) err.Error!void {
        const code = self.handshake.zap.statusCode();
        try m.initSize(libzmq_error_prefix.len + 1 + code.len);
        const buf = m.slice();
        @memcpy(buf[0..libzmq_error_prefix.len], libzmq_error_prefix);
        buf[libzmq_error_prefix.len] = @intCast(code.len);
        @memcpy(buf[libzmq_error_prefix.len + 1 ..], code);
    }

    fn malformedHello(self: *const PlainServer) err.Error {
        return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO);
    }

    /// Malformed metadata fails without a monitor event, as in libzmq.
    fn processInitiate(self: *PlainServer, data: []const u8) err.Error!void {
        if (!std.mem.startsWith(u8, data, initiate_prefix))
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        try self.base.parseMetadata(data[initiate_prefix.len..], false);
        self.handshake.state = .sending_ready;
    }

    pub fn zapMsgAvailable(self: *PlainServer) err.Error!void {
        return self.handshake.zapMsgAvailable(&self.base);
    }

    pub fn encode(_: *PlainServer, _: *Msg) err.Error!void {}

    pub fn decode(_: *PlainServer, _: *Msg) err.Error!void {}

    pub fn status(self: *const PlainServer) Status {
        return self.handshake.status();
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

const client_config: Config = .{
    .socket_type = c.ZMQ_DEALER,
    .routing_id = "cli",
    .plain_username = "admin",
    .plain_password = "secret",
};
const server_config: Config = .{
    .socket_type = c.ZMQ_ROUTER,
    .routing_id = "srv",
    .recv_routing_id = true,
    .zap_domain = "test",
    .as_server = true,
};

test "handshake with ZAP approval" {
    var client_host: MockHost = .init(testing.allocator);
    defer client_host.deinit();
    var server_host: MockHost = .init(testing.allocator);
    defer server_host.deinit();
    server_host.peer_address = "127.0.0.1";

    var client: Mechanism = try .init(testing.allocator, .plain_client, client_config, client_host.host());
    defer client.deinit();
    var server: Mechanism = try .init(testing.allocator, .plain_server, server_config, server_host.host());
    defer server.deinit();

    var m: Msg = undefined;
    try testing.expectError(error.Again, server.nextHandshakeCommand(&m));

    // HELLO goes to ZAP with the credentials.
    try deliver(&client, &server);
    const expected = [_][]const u8{ "", "1.0", "1", "test", "127.0.0.1", "srv", "PLAIN", "admin", "secret" };
    try testing.expectEqual(expected.len, server_host.written.items.len);
    for (expected, server_host.written.items, 0..) |e, w, i| {
        try testing.expectEqualStrings(e, w.data);
        try testing.expectEqual(i + 1 < expected.len, w.more);
    }
    try testing.expectError(error.Again, server.nextHandshakeCommand(&m));
    try testing.expectError(error.Again, client.nextHandshakeCommand(&m));

    try server_host.queueReply(&.{ "", "1.0", "1", "200", "OK", "admin-id", "" });
    try server.zapMsgAvailable();
    try testing.expectError(error.Fsm, server.zapMsgAvailable());

    try deliver(&server, &client); // WELCOME
    try deliver(&client, &server); // INITIATE
    try testing.expectEqual(Status.handshaking, server.status());
    try deliver(&server, &client); // READY
    try testing.expectEqual(Status.ready, client.status());
    try testing.expectEqual(Status.ready, server.status());
    try testing.expectError(error.Again, client.nextHandshakeCommand(&m));
    try testing.expectError(error.Again, server.nextHandshakeCommand(&m));

    try testing.expectEqualStrings("admin-id", server.getUserId());
    var rid: Msg = undefined;
    try server.peerRoutingId(&rid);
    defer rid.close() catch unreachable;
    try testing.expectEqualStrings("cli", rid.slice());
    const md = (try client.buildMetadata(&.{})).?;
    defer md.release();
    try testing.expectEqualStrings("ROUTER", md.get("Socket-Type").?);
    try testing.expectEqual(@as(usize, 0), client_host.protocol_events.items.len + server_host.protocol_events.items.len);
}

test "hello layout" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var client: Mechanism = try .init(testing.allocator, .plain_client, .{
        .socket_type = c.ZMQ_REQ,
        .plain_username = "u",
        .plain_password = "",
    }, host.host());
    defer client.deinit();
    var m: Msg = undefined;
    try client.nextHandshakeCommand(&m);
    defer m.close() catch unreachable;
    try testing.expectEqualStrings("\x05HELLO\x01u\x00", m.slice());
}

test "ZAP denial and temporary failure" {
    inline for (.{ "400", "500", "300" }) |code| {
        var client_host: MockHost = .init(testing.allocator);
        defer client_host.deinit();
        var server_host: MockHost = .init(testing.allocator);
        defer server_host.deinit();
        var client: Mechanism = try .init(testing.allocator, .plain_client, client_config, client_host.host());
        defer client.deinit();
        var server: Mechanism = try .init(testing.allocator, .plain_server, server_config, server_host.host());
        defer server.deinit();

        // The reply is already queued: processing HELLO reads it.
        try server_host.queueReply(&.{ "", "1.0", "1", code, "no", "", "" });
        try deliver(&client, &server);
        try testing.expectEqualSlices(c_int, &.{std.fmt.parseInt(c_int, code, 10) catch unreachable}, server_host.auth_events.items);

        var m: Msg = undefined;
        if (comptime std.mem.eql(u8, code, "300")) {
            try testing.expectEqual(Status.@"error", server.status());
            try testing.expectError(error.Again, server.nextHandshakeCommand(&m));
        } else {
            try deliver(&server, &client); // ERROR
            try testing.expectEqual(Status.@"error", server.status());
            try testing.expectEqual(Status.@"error", client.status());
            try testing.expectEqualSlices(c_int, &.{std.fmt.parseInt(c_int, code, 10) catch unreachable}, client_host.auth_events.items);
        }
    }
}

test "error command wire format" {
    // The server sends libzmq's "^RROR" form; the client takes both.
    var server_host: MockHost = .init(testing.allocator);
    defer server_host.deinit();
    var server: Mechanism = try .init(testing.allocator, .plain_server, server_config, server_host.host());
    defer server.deinit();
    try server_host.queueReply(&.{ "", "1.0", "1", "400", "", "", "" });
    var hello = try command("\x05HELLO\x01u\x01p");
    defer hello.close() catch unreachable;
    try server.processHandshakeCommand(&hello);
    var m: Msg = undefined;
    try server.nextHandshakeCommand(&m);
    defer m.close() catch unreachable;
    try testing.expectEqualStrings("^RROR\x03400", m.slice());

    for ([_][]const u8{ "^RROR\x03500", "\x05ERROR\x03500" }) |bytes| {
        var host: MockHost = .init(testing.allocator);
        defer host.deinit();
        var client: Mechanism = try .init(testing.allocator, .plain_client, client_config, host.host());
        defer client.deinit();
        var h: Msg = undefined;
        try client.nextHandshakeCommand(&h);
        try h.close();
        var e = try command(bytes);
        defer e.close() catch unreachable;
        try client.processHandshakeCommand(&e);
        try testing.expectEqual(Status.@"error", client.status());
        try testing.expectEqualSlices(c_int, &.{500}, host.auth_events.items);
    }
}

test "no ZAP handler fails the handshake" {
    var client_host: MockHost = .init(testing.allocator);
    defer client_host.deinit();
    var server_host: MockHost = .init(testing.allocator);
    defer server_host.deinit();
    server_host.zap_connect_result = error.ConnRefused;
    var client: Mechanism = try .init(testing.allocator, .plain_client, client_config, client_host.host());
    defer client.deinit();
    var server: Mechanism = try .init(testing.allocator, .plain_server, server_config, server_host.host());
    defer server.deinit();
    try testing.expectError(error.ConnRefused, deliver(&client, &server));
    try testing.expectEqualSlices(c_int, &.{c.EFAULT}, server_host.no_detail_events.items);
}

test "malformed hello" {
    const cases = [_]struct { bytes: []const u8, event: c_int }{
        .{ .bytes = "\x05HELL", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_UNSPECIFIED },
        .{ .bytes = "\x05HELLO", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO },
        .{ .bytes = "\x05HELLO\x05ab", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO },
        .{ .bytes = "\x05HELLO\x01a", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO },
        .{ .bytes = "\x05HELLO\x01a\x03pw", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO },
        .{ .bytes = "\x05HELLO\x01a\x01pw", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO },
        .{ .bytes = "\x08INITIATE", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND },
    };
    for (cases) |case| {
        var host: MockHost = .init(testing.allocator);
        defer host.deinit();
        var server: Mechanism = try .init(testing.allocator, .plain_server, server_config, host.host());
        defer server.deinit();
        var m = try command(case.bytes);
        defer m.close() catch unreachable;
        try testing.expectError(error.Proto, server.processHandshakeCommand(&m));
        try testing.expectEqualSlices(c_int, &.{case.event}, host.protocol_events.items);
        try testing.expectEqual(@as(usize, 0), host.written.items.len);
    }
}

test "client rejects commands out of order" {
    const cases = [_]struct { bytes: []const u8, event: c_int }{
        .{ .bytes = "\x05READY", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND },
        .{ .bytes = "\x05HELLO\x00\x00", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND },
        .{ .bytes = "\x07WELCOMEx", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_WELCOME },
        .{ .bytes = "\x05ERROR", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR },
    };
    for (cases) |case| {
        var host: MockHost = .init(testing.allocator);
        defer host.deinit();
        var client: Mechanism = try .init(testing.allocator, .plain_client, client_config, host.host());
        defer client.deinit();
        var hello: Msg = undefined;
        try client.nextHandshakeCommand(&hello);
        try hello.close();
        var m = try command(case.bytes);
        defer m.close() catch unreachable;
        try testing.expectError(error.Proto, client.processHandshakeCommand(&m));
        try testing.expectEqualSlices(c_int, &.{case.event}, host.protocol_events.items);
    }

    // Before HELLO is sent, even a well-formed WELCOME is unexpected.
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var client: Mechanism = try .init(testing.allocator, .plain_client, client_config, host.host());
    defer client.deinit();
    var m = try command(welcome_prefix);
    defer m.close() catch unreachable;
    try testing.expectError(error.Proto, client.processHandshakeCommand(&m));
}

test "ready with an incompatible socket type" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var client: Mechanism = try .init(testing.allocator, .plain_client, client_config, host.host());
    defer client.deinit();
    for ([_][]const u8{ "", welcome_prefix }) |bytes| {
        if (bytes.len == 0) {
            var hello: Msg = undefined;
            try client.nextHandshakeCommand(&hello);
            try hello.close();
            continue;
        }
        var w = try command(bytes);
        try client.processHandshakeCommand(&w);
        try w.close();
    }
    var initiate: Msg = undefined;
    try client.nextHandshakeCommand(&initiate);
    try initiate.close();
    var m = try command("\x05READY\x0bSocket-Type\x00\x00\x00\x03PUB");
    defer m.close() catch unreachable;
    try testing.expectError(error.Inval, client.processHandshakeCommand(&m));
    try testing.expectEqualSlices(c_int, &.{c.ZMQ_PROTOCOL_ERROR_ZMTP_INVALID_METADATA}, host.protocol_events.items);
}
