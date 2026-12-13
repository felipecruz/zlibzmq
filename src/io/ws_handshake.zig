// SPDX-License-Identifier: MPL-2.0
//! The HTTP side of a ws:// connection (RFC 6455 opening handshake, the
//! parsing part of libzmq's ws_engine_t): the client's upgrade request,
//! the server's 101 response, and the ZWS 2.0 subprotocol names that
//! select the security mechanism.
//!
//! libzmq parses byte by byte as data arrives; here the engine collects the
//! whole header block (up to `max_head`) and parses it at once.

const std = @import("std");

/// Request or response headers larger than this fail the handshake
/// (libzmq: WS_BUFFER_SIZE).
pub const max_head = 8192;

/// Appended to the client's key for Sec-WebSocket-Accept.
const accept_guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// Base64 of a 16-byte nonce.
pub const key_len = 24;
/// Base64 of a SHA-1 digest.
pub const accept_len = 28;

/// ZWS 2.0 subprotocols: with a mechanism, or (NULL only) "ZWS2.0" alone,
/// where peers just exchange routing ids.
pub const Protocol = enum {
    zws,
    zws_null,
    zws_plain,
    zws_curve,

    pub fn name(self: Protocol) []const u8 {
        return switch (self) {
            .zws => "ZWS2.0",
            .zws_null => "ZWS2.0/NULL",
            .zws_plain => "ZWS2.0/PLAIN",
            .zws_curve => "ZWS2.0/CURVE",
        };
    }

    /// What a socket with `mechanism` (ZMQ_NULL/PLAIN/CURVE) accepts.
    pub fn accepts(self: Protocol, mechanism: Mechanism) bool {
        return switch (self) {
            .zws, .zws_null => mechanism == .null,
            .zws_plain => mechanism == .plain,
            .zws_curve => mechanism == .curve,
        };
    }

    pub fn parse(text: []const u8) ?Protocol {
        for (std.enums.values(Protocol)) |p| {
            if (std.mem.eql(u8, text, p.name())) return p;
        }
        return null;
    }
};

pub const Mechanism = enum { null, plain, curve };

/// What a client offers, in order of preference.
pub fn offered(mechanism: Mechanism) []const u8 {
    return switch (mechanism) {
        .null => "ZWS2.0/NULL,ZWS2.0",
        .plain => "ZWS2.0/PLAIN",
        .curve => "ZWS2.0/CURVE",
    };
}

/// The length of the header block in `bytes` (through the empty line), or
/// null if it isn't complete yet.
pub fn headEnd(bytes: []const u8) ?usize {
    const i = std.mem.indexOf(u8, bytes, "\r\n\r\n") orelse return null;
    return i + 4;
}

/// Sec-WebSocket-Accept for `key`.
pub fn acceptKey(key: []const u8) [accept_len]u8 {
    var sha = std.crypto.hash.Sha1.init(.{});
    sha.update(key);
    sha.update(accept_guid);
    var digest: [std.crypto.hash.Sha1.digest_length]u8 = undefined;
    sha.final(&digest);
    var out: [accept_len]u8 = undefined;
    _ = std.base64.standard.Encoder.encode(&out, &digest);
    return out;
}

/// A random Sec-WebSocket-Key.
pub fn newKey(nonce: [16]u8) [key_len]u8 {
    var out: [key_len]u8 = undefined;
    _ = std.base64.standard.Encoder.encode(&out, &nonce);
    return out;
}

pub fn writeRequest(buf: []u8, path: []const u8, host: []const u8, key: []const u8, protocols: []const u8) error{NoSpaceLeft}![]u8 {
    return std.fmt.bufPrint(buf, "GET {s} HTTP/1.1\r\n" ++
        "Host: {s}\r\n" ++
        "Upgrade: websocket\r\n" ++
        "Connection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: {s}\r\n" ++
        "Sec-WebSocket-Protocol: {s}\r\n" ++
        "Sec-WebSocket-Version: 13\r\n\r\n", .{ path, host, key, protocols });
}

pub fn writeResponse(buf: []u8, accept: []const u8, protocol: Protocol) error{NoSpaceLeft}![]u8 {
    return std.fmt.bufPrint(buf, "HTTP/1.1 101 Switching Protocols\r\n" ++
        "Upgrade: websocket\r\n" ++
        "Connection: Upgrade\r\n" ++
        "Sec-WebSocket-Accept: {s}\r\n" ++
        "Sec-WebSocket-Protocol: {s}\r\n\r\n", .{ accept, protocol.name() });
}

pub const Error = error{BadHandshake};

/// What the server needs from a valid upgrade request.
pub const Request = struct {
    /// Sec-WebSocket-Key.
    key: []const u8,
    /// The first offered subprotocol this socket accepts.
    protocol: Protocol,
};

/// Parses the client's request head (as delimited by `headEnd`).
pub fn parseRequest(head: []const u8, mechanism: Mechanism) Error!Request {
    var lines = std.mem.splitSequence(u8, head, "\r\n");
    const request_line = lines.first();
    if (!std.mem.startsWith(u8, request_line, "GET ") or !std.mem.endsWith(u8, request_line, " HTTP/1.1"))
        return error.BadHandshake;

    var upgrade = false;
    var connection = false;
    var key: ?[]const u8 = null;
    var protocol: ?Protocol = null;
    while (lines.next()) |line| {
        const h = header(line) orelse continue;
        if (std.ascii.eqlIgnoreCase(h.name, "Upgrade")) {
            upgrade = std.ascii.eqlIgnoreCase(h.value, "websocket");
        } else if (std.ascii.eqlIgnoreCase(h.name, "Connection")) {
            connection = hasToken(h.value, "upgrade");
        } else if (std.ascii.eqlIgnoreCase(h.name, "Sec-WebSocket-Key")) {
            key = h.value;
        } else if (std.ascii.eqlIgnoreCase(h.name, "Sec-WebSocket-Protocol")) {
            // May be repeated, and each may be a list: the first one we
            // accept wins.
            if (protocol == null) {
                var it = std.mem.tokenizeScalar(u8, h.value, ',');
                while (it.next()) |item| {
                    const p = Protocol.parse(std.mem.trim(u8, item, " \t")) orelse continue;
                    if (p.accepts(mechanism)) {
                        protocol = p;
                        break;
                    }
                }
            }
        }
    }
    if (!upgrade or !connection) return error.BadHandshake;
    return .{ .key = key orelse return error.BadHandshake, .protocol = protocol orelse return error.BadHandshake };
}

/// Parses the server's response head: a 101 that accepts `key` with a
/// subprotocol this socket accepts.
pub fn parseResponse(head: []const u8, key: []const u8, mechanism: Mechanism) Error!Protocol {
    var lines = std.mem.splitSequence(u8, head, "\r\n");
    const status_line = lines.first();
    if (!std.mem.startsWith(u8, status_line, "HTTP/1.1 101 ")) return error.BadHandshake;

    var upgrade = false;
    var connection = false;
    var accepted = false;
    var protocol: ?Protocol = null;
    while (lines.next()) |line| {
        const h = header(line) orelse continue;
        if (std.ascii.eqlIgnoreCase(h.name, "Upgrade")) {
            upgrade = std.ascii.eqlIgnoreCase(h.value, "websocket");
        } else if (std.ascii.eqlIgnoreCase(h.name, "Connection")) {
            connection = hasToken(h.value, "upgrade");
        } else if (std.ascii.eqlIgnoreCase(h.name, "Sec-WebSocket-Accept")) {
            // libzmq doesn't check this (a TODO there); RFC 6455 requires it.
            accepted = std.mem.eql(u8, h.value, &acceptKey(key));
        } else if (std.ascii.eqlIgnoreCase(h.name, "Sec-WebSocket-Protocol")) {
            // The server picks exactly one.
            if (protocol != null) return error.BadHandshake;
            const p = Protocol.parse(h.value) orelse return error.BadHandshake;
            if (!p.accepts(mechanism)) return error.BadHandshake;
            protocol = p;
        }
    }
    if (!upgrade or !connection or !accepted) return error.BadHandshake;
    return protocol orelse error.BadHandshake;
}

const Header = struct { name: []const u8, value: []const u8 };

fn header(line: []const u8) ?Header {
    const colon = std.mem.indexOfScalar(u8, line, ':') orelse return null;
    return .{ .name = line[0..colon], .value = std.mem.trim(u8, line[colon + 1 ..], " \t") };
}

/// `value` is a comma-separated list containing `token` (any case).
fn hasToken(value: []const u8, token: []const u8) bool {
    var it = std.mem.tokenizeScalar(u8, value, ',');
    while (it.next()) |item| {
        if (std.ascii.eqlIgnoreCase(std.mem.trim(u8, item, " \t"), token)) return true;
    }
    return false;
}

const testing = std.testing;

test "RFC 6455 accept key example" {
    try testing.expectEqualStrings("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", &acceptKey("dGhlIHNhbXBsZSBub25jZQ=="));
}

test "request and response round trip" {
    var buf: [max_head]u8 = undefined;
    const key = newKey(@splat(7));
    const request = try writeRequest(&buf, "/path", "127.0.0.1", &key, offered(.null));
    const req = try parseRequest(request[0..headEnd(request).?], .null);
    try testing.expectEqualStrings(&key, req.key);
    try testing.expectEqual(Protocol.zws_null, req.protocol);

    var out: [max_head]u8 = undefined;
    const response = try writeResponse(&out, &acceptKey(req.key), req.protocol);
    try testing.expectEqual(Protocol.zws_null, try parseResponse(response[0..headEnd(response).?], &key, .null));
    // Wrong key, or a protocol the client can't use.
    try testing.expectError(error.BadHandshake, parseResponse(response, "other", .null));
    try testing.expectError(error.BadHandshake, parseResponse(response, &key, .curve));
}

test "request headers in any case, repeated and listed" {
    const head = "GET / HTTP/1.1\r\nhost: x\r\nupgrade: WebSocket\r\nconnection: keep-alive, Upgrade\r\n" ++
        "sec-websocket-key: abc\r\nSec-WebSocket-Protocol: chat\r\nSec-WebSocket-Protocol: chat2, ZWS2.0 \r\n\r\n";
    const req = try parseRequest(head, .null);
    try testing.expectEqual(Protocol.zws, req.protocol);
    // No protocol for PLAIN; a missing key or upgrade.
    try testing.expectError(error.BadHandshake, parseRequest(head, .plain));
    try testing.expectError(error.BadHandshake, parseRequest("GET / HTTP/1.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Protocol: ZWS2.0\r\n\r\n", .null));
    try testing.expectError(error.BadHandshake, parseRequest("POST / HTTP/1.1\r\n\r\n", .null));
    try testing.expect(headEnd("GET / HTTP/1.1\r\nHost: x\r\n") == null);
}
