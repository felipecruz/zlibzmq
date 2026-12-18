// SPDX-License-Identifier: MPL-2.0
//! Coverage-guided fuzz targets for the code that parses what a peer sends:
//! ZMTP and ZWS frames, the NULL/PLAIN/CURVE handshakes (alone, and between
//! a real client and server with the fuzzer in the middle), ZAP replies,
//! metadata, the WebSocket upgrade and Z85.
//!
//! `zig build test` runs each target once over its seed corpus;
//! `zig build test --fuzz` keeps mutating inputs. Errors are expected; a
//! bug is a crash, a safety check, a leak (the testing allocator) or a
//! broken invariant (`expect`).

const std = @import("std");
const testing = std.testing;
const Smith = testing.Smith;
const c = @import("zmq_h");
const msg_mod = @import("core/msg.zig");
const Msg = msg_mod.Msg;
const Flags = msg_mod.Flags;
const z85 = @import("core/z85.zig");
const Decoder = @import("zmtp/decoder.zig").Decoder;
const Encoder = @import("zmtp/encoder.zig").Encoder;
const mechanism = @import("zmtp/mechanism.zig");
const Mechanism = mechanism.Mechanism;
const MockHost = @import("zmtp/testing.zig").MockHost;
const zap_client = @import("zmtp/zap_client.zig");
const curve = @import("zmtp/curve_mechanism.zig");
const ws_handshake = @import("io/ws_handshake.zig");

/// Message contents go through the leak-checking allocator while a target
/// runs.
fn useTestAllocator() std.mem.Allocator {
    const prev = msg_mod.allocator;
    msg_mod.allocator = testing.allocator;
    return prev;
}

// --- frame decoders ---------------------------------------------------------

test "fuzz: frame decoders" {
    try testing.fuzz({}, fuzzDecoder, .{
        .corpus = &.{
            // v2: short and long frames, a command, MORE.
            "\x01\x05hello" ++ "\x00\x03abc" ++ "\x02\x00\x00\x00\x00\x00\x00\x00\x02hi" ++ "\x04\x05\x04PING",
            // v1: a short frame and the 0xff long form.
            "\x06\x00hello" ++ "\xff\x00\x00\x00\x00\x00\x00\x00\x03\x00ab",
            // ZWS: masked binary frame with a ZMTP flags byte, then a ping.
            "\x82\x86\x01\x02\x03\x04" ++ "\x01\x6a\x6f\x6b\x6d\x6b" ++ "\x89\x80\x00\x00\x00\x00",
        },
    });
}

fn fuzzDecoder(_: void, smith: *Smith) anyerror!void {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    const kind = smith.value(Decoder.Kind);
    const max_msg_size: i64 = if (smith.boolWeighted(1, 1)) -1 else smith.valueRangeAtMost(i64, 0, 300);
    const zero_copy = kind == .v2 and smith.boolWeighted(1, 1);
    const bufsize = @as(usize, smith.valueRangeAtMost(u16, 1, 64));

    var wire_buf: [4096]u8 = undefined;
    const wire = wire_buf[0..smith.slice(&wire_buf)];

    var dec = try Decoder.init(testing.allocator, kind, bufsize, max_msg_size, zero_copy);
    defer dec.deinit();

    var off: usize = 0;
    while (off < wire.len) {
        const buf = dec.getBuffer();
        if (buf.len == 0) return error.EmptyBuffer;
        const chunk = @as(usize, smith.valueRangeAtMost(u16, 1, 97));
        const n = @min(buf.len, chunk, wire.len - off);
        @memcpy(buf[0..n], wire[off..][0..n]);
        off += n;
        dec.resizeBuffer(n);
        var in = buf[0..n];
        while (in.len > 0) {
            var used: usize = 0;
            const ready = dec.decode(in, &used) catch return; // malformed: fine
            try testing.expect(used <= in.len);
            in = in[used..];
            if (!ready) {
                // The decoder wants more bytes only once it has used these.
                try testing.expectEqual(@as(usize, 0), in.len);
                break;
            }
            var m: Msg = .empty();
            try m.move(dec.msg());
            defer m.close() catch unreachable;
            if (kind != .raw and max_msg_size >= 0)
                try testing.expect(m.size() <= @as(u64, @intCast(max_msg_size)));
        }
    }
}

test "fuzz: frame encode/decode round trip" {
    try testing.fuzz({}, fuzzCodecRoundTrip, .{});
}

/// Whatever message is encoded, the matching decoder gives it back whole,
/// however the wire bytes are split.
fn fuzzCodecRoundTrip(_: void, smith: *Smith) anyerror!void {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    const pairs = [_]struct { Encoder.Kind, Decoder.Kind }{ .{ .v1, .v1 }, .{ .v2, .v2 }, .{ .ws_masked, .ws_masked }, .{ .ws, .ws } };
    const pair = pairs[smith.index(pairs.len)];

    var body_buf: [700]u8 = undefined;
    const body = body_buf[0..smith.slice(&body_buf)];
    const more = smith.boolWeighted(1, 1);

    var enc = try Encoder.init(testing.allocator, pair[0], @as(usize, smith.valueRangeAtMost(u16, 1, 64)));
    defer enc.deinit();
    var m: Msg = undefined;
    try m.initBuffer(body);
    if (more) m.setFlags(Flags.more);
    enc.loadMsg(&m);
    var wire: std.ArrayList(u8) = .empty;
    defer wire.deinit(testing.allocator);
    while (true) {
        var p: ?[*]u8 = null;
        const n = enc.encode(&p, 0);
        if (n == 0) break;
        try wire.appendSlice(testing.allocator, p.?[0..n]);
    }
    m.close() catch unreachable;

    var dec = try Decoder.init(testing.allocator, pair[1], @as(usize, smith.valueRangeAtMost(u16, 1, 64)), -1, false);
    defer dec.deinit();
    var off: usize = 0;
    var got = false;
    while (off < wire.items.len) {
        const buf = dec.getBuffer();
        const n = @min(buf.len, @as(usize, smith.valueRangeAtMost(u16, 1, 97)), wire.items.len - off);
        @memcpy(buf[0..n], wire.items[off..][0..n]);
        off += n;
        dec.resizeBuffer(n);
        var used: usize = 0;
        const ready = try dec.decode(buf[0..n], &used);
        try testing.expectEqual(n, used);
        if (ready) {
            try testing.expect(!got);
            got = true;
            try testing.expectEqualSlices(u8, body, dec.msg().slice());
            try testing.expectEqual(more, dec.msg().hasMore());
        }
    }
    try testing.expect(got);
}

// --- mechanisms -------------------------------------------------------------

const command_names = [_][]const u8{
    "\x05HELLO", "\x07WELCOME", "\x08INITIATE", "\x05READY", "\x05ERROR", "\x05^RROR", "\x04PING", "\x07MESSAGE",
};

fn configFor(kind: mechanism.Kind, smith: *Smith) mechanism.Config {
    const server_secret: [32]u8 = @splat(1);
    const client_secret: [32]u8 = @splat(2);
    return .{
        .socket_type = if (smith.boolWeighted(1, 1)) c.ZMQ_DEALER else c.ZMQ_ROUTER,
        .routing_id = if (smith.boolWeighted(1, 1)) "id" else "",
        .recv_routing_id = smith.boolWeighted(1, 1),
        .zap_domain = if (smith.boolWeighted(1, 1)) "domain" else "",
        .zap_enforce_domain = smith.boolWeighted(3, 1),
        .as_server = kind == .plain_server or kind == .curve_server,
        .plain_username = "admin",
        .plain_password = "secret",
        .curve_public_key = curve.publicKey(client_secret),
        .curve_secret_key = if (kind == .curve_server) server_secret else client_secret,
        .curve_server_key = curve.publicKey(server_secret),
        .downgrade_sub = smith.boolWeighted(3, 1),
    };
}

/// A reply in the ZAP framing with fuzzed fields; sometimes well formed.
fn queueZapReply(host: *MockHost, smith: *Smith) !void {
    var fields: [zap_client.ZapClient.reply_frame_count][]const u8 = .{ "", zap_client.ZapClient.version, zap_client.ZapClient.request_id, "200", "OK", "user", "" };
    var storage: [zap_client.ZapClient.reply_frame_count][40]u8 = undefined;
    for (&fields, 0..) |*f, i| {
        if (smith.boolWeighted(3, 1)) f.* = storage[i][0..smith.slice(&storage[i])];
    }
    const count = if (smith.boolWeighted(5, 1)) @as(usize, smith.valueRangeAtMost(u16, 1, fields.len)) else fields.len;
    try host.queueReply(fields[0..count]);
}

test "fuzz: one mechanism against arbitrary commands" {
    try testing.fuzz({}, fuzzMechanism, .{});
}

fn fuzzMechanism(_: void, smith: *Smith) anyerror!void {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    const kind = smith.value(mechanism.Kind);
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    if (smith.boolWeighted(1, 1)) host.zap_connect_result = error.ConnRefused;
    var mech = try Mechanism.init(testing.allocator, kind, configFor(kind, smith), host.host());
    defer mech.deinit();

    var steps: usize = @as(usize, smith.valueRangeAtMost(u16, 1, 12));
    while (steps > 0) : (steps -= 1) {
        switch (smith.valueRangeAtMost(u8, 0, 4)) {
            0 => {
                var m: Msg = undefined;
                mech.nextHandshakeCommand(&m) catch continue;
                m.close() catch unreachable;
            },
            1, 2 => {
                var body: [600]u8 = undefined;
                var len: usize = 0;
                if (smith.boolWeighted(1, 3)) {
                    const name = command_names[smith.index(command_names.len)];
                    @memcpy(body[0..name.len], name);
                    len = name.len;
                }
                len += smith.slice(body[len..]);
                var m: Msg = undefined;
                try m.initBuffer(body[0..len]);
                defer m.close() catch unreachable;
                mech.processHandshakeCommand(&m) catch {};
            },
            3 => {
                try queueZapReply(&host, smith);
                mech.zapMsgAvailable() catch {};
            },
            else => if (mech.status() == .ready) {
                var body: [200]u8 = undefined;
                var m: Msg = undefined;
                try m.initBuffer(body[0..smith.slice(&body)]);
                m.setFlags(smith.value(u8) & (Flags.more | Flags.command));
                defer m.close() catch unreachable;
                if (smith.boolWeighted(1, 1)) mech.encode(&m) catch {} else mech.decode(&m) catch {};
            },
        }
    }
}

test "fuzz: handshake with the fuzzer in the middle" {
    try testing.fuzz({}, fuzzHandshakeMitm, .{});
}

/// A real client and server of one mechanism exchange their commands, and
/// the fuzzer may flip, cut or extend each one on the way. Untouched, the
/// handshake must complete and messages must cross intact.
fn fuzzHandshakeMitm(_: void, smith: *Smith) anyerror!void {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    const Pairing = struct { client: mechanism.Kind, server: mechanism.Kind };
    const pairings = [_]Pairing{ .{ .client = .null, .server = .null }, .{ .client = .plain_client, .server = .plain_server }, .{ .client = .curve_client, .server = .curve_server } };
    const p = pairings[smith.index(pairings.len)];
    // A PLAIN server needs a ZAP handler (as libzmq's: EFAULT without one).
    const zap = p.server == .plain_server or smith.boolWeighted(1, 1);

    var client_host: MockHost = .init(testing.allocator);
    defer client_host.deinit();
    var server_host: MockHost = .init(testing.allocator);
    defer server_host.deinit();
    client_host.zap_connect_result = error.ConnRefused;
    if (zap) try server_host.queueReply(&.{ "", zap_client.ZapClient.version, zap_client.ZapClient.request_id, "200", "OK", "user", "" }) else server_host.zap_connect_result = error.ConnRefused;

    var cfg = configFor(p.client, smith);
    cfg.zap_domain = "";
    cfg.as_server = false;
    var client = try Mechanism.init(testing.allocator, p.client, cfg, client_host.host());
    defer client.deinit();
    var scfg = configFor(p.server, smith);
    scfg.zap_domain = if (zap) "domain" else "";
    scfg.zap_enforce_domain = false;
    scfg.as_server = p.server != .null;
    var server = try Mechanism.init(testing.allocator, p.server, scfg, server_host.host());
    defer server.deinit();

    var tampered = false;
    var rounds: usize = 0;
    while (rounds < 8) : (rounds += 1) {
        var progressed = false;
        for ([_]struct { *Mechanism, *Mechanism }{ .{ &client, &server }, .{ &server, &client } }) |dir| {
            var m: Msg = undefined;
            dir[0].nextHandshakeCommand(&m) catch continue;
            defer m.close() catch unreachable;
            progressed = true;
            if (try tamper(&m, smith)) tampered = true;
            dir[1].processHandshakeCommand(&m) catch {
                if (!tampered) return error.HandshakeFailedUntampered;
                return;
            };
            if (zap) server.zapMsgAvailable() catch {};
        }
        if (!progressed) break;
    }
    if (tampered) return;
    try testing.expectEqual(mechanism.Status.ready, client.status());
    try testing.expectEqual(mechanism.Status.ready, server.status());

    // Application messages both ways, possibly tampered.
    var n: usize = @as(usize, smith.valueRangeAtMost(u16, 0, 4));
    while (n > 0) : (n -= 1) {
        const from, const to = if (smith.boolWeighted(1, 1)) .{ &client, &server } else .{ &server, &client };
        var body: [300]u8 = undefined;
        const len = smith.slice(&body);
        var m: Msg = undefined;
        try m.initBuffer(body[0..len]);
        defer m.close() catch unreachable;
        try from.encode(&m);
        const t = try tamper(&m, smith);
        to.decode(&m) catch {
            if (!t) return error.DecodeFailedUntampered;
            return;
        };
        if (!t) try testing.expectEqualSlices(u8, body[0..len], m.slice());
    }
}

/// Maybe changes `m`'s bytes: flips one, truncates or appends. Returns
/// whether it did.
fn tamper(m: *Msg, smith: *Smith) !bool {
    switch (smith.valueWeighted(u8, &.{ .value(u8, 0, 12), .rangeAtMost(u8, 1, 3, 1) })) {
        1 => if (m.size() > 0) {
            const s = m.slice();
            s[smith.index(s.len)] ^= smith.valueRangeAtMost(u8, 1, 255);
        } else return false,
        2 => {
            const keep = smith.index(m.size() + 1);
            if (keep == m.size()) return false;
            m.shrink(keep);
        },
        3 => {
            var extra: [16]u8 = undefined;
            const n = @as(usize, smith.valueRangeAtMost(u16, 1, extra.len));
            smith.bytes(extra[0..n]);
            var bigger: Msg = undefined;
            try bigger.initSize(m.size() + n);
            @memcpy(bigger.slice()[0..m.size()], m.slice());
            @memcpy(bigger.slice()[m.size()..], extra[0..n]);
            bigger.setFlags(m.flags);
            m.close() catch unreachable;
            m.* = bigger;
        },
        else => return false,
    }
    return true;
}

test "fuzz: metadata" {
    try testing.fuzz({}, fuzzMetadata, .{ .corpus = &.{
        "\x0bSocket-Type\x00\x00\x00\x06DEALER" ++ "\x08Identity\x00\x00\x00\x02id",
    } });
}

fn fuzzMetadata(_: void, smith: *Smith) anyerror!void {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var base = try mechanism.Base.init(testing.allocator, .{ .socket_type = c.ZMQ_ROUTER, .recv_routing_id = true }, host.host());
    defer base.deinit();
    var bytes: [1024]u8 = undefined;
    base.parseMetadata(bytes[0..smith.slice(&bytes)], smith.boolWeighted(1, 1)) catch {};
}

// --- WebSocket upgrade, Z85 ------------------------------------------------

test "fuzz: WebSocket upgrade" {
    try testing.fuzz({}, fuzzWsHandshake, .{ .corpus = &.{
        "GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: ZWS2.0/NULL, ZWS2.0\r\n\r\n",
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Protocol: ZWS2.0/NULL\r\n\r\n",
    } });
}

fn fuzzWsHandshake(_: void, smith: *Smith) anyerror!void {
    var text: [2048]u8 = undefined;
    const head = text[0..smith.slice(&text)];
    const mech = smith.value(ws_handshake.Mechanism);
    if (ws_handshake.headEnd(head)) |end| try testing.expect(end <= head.len);
    if (ws_handshake.parseRequest(head, mech)) |req| {
        try testing.expect(req.protocol.accepts(mech));
        // The key is a slice of the request.
        try testing.expect(@intFromPtr(req.key.ptr) >= @intFromPtr(head.ptr) and
            @intFromPtr(req.key.ptr) + req.key.len <= @intFromPtr(head.ptr) + head.len);
    } else |_| {}
    if (ws_handshake.parseResponse(head, "dGhlIHNhbXBsZSBub25jZQ==", mech)) |proto| {
        try testing.expect(proto.accepts(mech));
    } else |_| {}
}

test "fuzz: Z85" {
    try testing.fuzz({}, fuzzZ85, .{ .corpus = &.{"HelloWorld"} });
}

fn fuzzZ85(_: void, smith: *Smith) anyerror!void {
    var in: [200]u8 = undefined;
    const s = in[0..smith.slice(&in)];
    var out: [200]u8 = undefined;
    if (z85.decode(&out, s)) |data| {
        try testing.expectEqual(s.len / 5 * 4, data.len);
    } else |_| {}

    // Any data of a multiple of 4 bytes survives encode then decode (empty
    // strings are rejected, as by libzmq).
    var data: [160]u8 = undefined;
    const n = @as(usize, smith.valueRangeAtMost(u16, 1, 40)) * 4;
    smith.bytes(data[0..n]);
    var text: [201]u8 = undefined;
    const encoded = try z85.encode(&text, data[0..n]);
    var back: [160]u8 = undefined;
    try testing.expectEqualSlices(u8, data[0..n], try z85.decode(&back, encoded));
}
