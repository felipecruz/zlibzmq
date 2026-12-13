// SPDX-License-Identifier: MPL-2.0
//! Encoder/decoder tests: wire bytes, round trips in every chunking, and
//! zero-copy buffer ownership. Message contents use the leak-checking
//! testing allocator too (`msg.allocator`).

const std = @import("std");
const testing = std.testing;
const msg_mod = @import("../core/msg.zig");
const Msg = msg_mod.Msg;
const Flags = msg_mod.Flags;
const Encoder = @import("encoder.zig").Encoder;
const Decoder = @import("decoder.zig").Decoder;
const SharedAllocator = @import("decoder_allocators.zig").SharedAllocator;

const gpa = testing.allocator;

fn useTestAllocator() std.mem.Allocator {
    const prev = msg_mod.allocator;
    msg_mod.allocator = testing.allocator;
    return prev;
}

const Spec = struct { body: []const u8, flags: u8 = 0 };

fn makeMsg(spec: Spec) !Msg {
    var m: Msg = undefined;
    try m.initBuffer(spec.body);
    m.setFlags(spec.flags);
    return m;
}

/// Encodes all messages, letting the encoder use its own buffer
/// (`step == 0`, zero-copy allowed) or a caller buffer of `step` bytes.
fn encodeAll(enc: *Encoder, specs: []const Spec, step: usize) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    var scratch: [64]u8 = undefined;
    for (specs) |spec| {
        var m = try makeMsg(spec);
        enc.loadMsg(&m);
        try testing.expectEqual(@as(usize, 0), m.size()); // taken over
        while (true) {
            var p: ?[*]u8 = if (step == 0) null else &scratch;
            const n = enc.encode(&p, step);
            if (n == 0) break;
            try out.appendSlice(gpa, p.?[0..n]);
        }
        try testing.expect(!enc.inProgress());
    }
    return out.toOwnedSlice(gpa);
}

fn encodeOne(kind: Encoder.Kind, spec: Spec) ![]u8 {
    var enc = try Encoder.init(gpa, kind, 64);
    defer enc.deinit();
    return encodeAll(&enc, &.{spec}, 0);
}

const Received = struct {
    msgs: std.ArrayList(Msg) = .empty,

    fn deinit(self: *Received) void {
        for (self.msgs.items) |*m| m.close() catch unreachable;
        self.msgs.deinit(gpa);
    }
};

/// Feeds `wire` the way the engine does: read at most `chunk` bytes into
/// getBuffer(), then decode until that read is consumed.
fn decodeAll(dec: *Decoder, wire: []const u8, chunk: usize) !Received {
    var got: Received = .{};
    errdefer got.deinit();
    var off: usize = 0;
    while (off < wire.len) {
        const buf = dec.getBuffer();
        const n = @min(buf.len, chunk, wire.len - off);
        @memcpy(buf[0..n], wire[off..][0..n]);
        off += n;
        var in = buf[0..n];
        while (in.len > 0) {
            var used: usize = 0;
            const ready = try dec.decode(in, &used);
            in = in[used..];
            if (!ready) {
                try testing.expectEqual(@as(usize, 0), in.len);
                break;
            }
            var m: Msg = .empty();
            try m.move(dec.msg());
            try got.msgs.append(gpa, m);
        }
    }
    return got;
}

fn expectMsgs(specs: []const Spec, got: *Received, flag_mask: u8) !void {
    try testing.expectEqual(specs.len, got.msgs.items.len);
    for (specs, got.msgs.items) |spec, *m| {
        try testing.expectEqualSlices(u8, spec.body, m.slice());
        try testing.expectEqual(spec.flags & flag_mask, m.flags & flag_mask);
    }
}

fn pattern(comptime n: usize) [n]u8 {
    @setEvalBranchQuota(n * 2 + 100);
    var buf: [n]u8 = undefined;
    for (&buf, 0..) |*b, i| b.* = @truncate(i *% 7 +% 3);
    return buf;
}

const p255 = pattern(255);
const p256 = pattern(256);
const p300 = pattern(300);
const p5000 = pattern(5000);

const sample = [_]Spec{
    .{ .body = "" },
    .{ .body = "hello", .flags = Flags.more },
    .{ .body = p255[0..33], .flags = Flags.more },
    .{ .body = p255[0..34] },
    .{ .body = &p255, .flags = Flags.more },
    .{ .body = &p256 },
    .{ .body = &p300, .flags = Flags.more },
    .{ .body = &p5000 },
    .{ .body = "end" },
};

const sample_cmd = [_]Spec{
    .{ .body = "\x04PING\x00\x10", .flags = Flags.command },
    .{ .body = &p300, .flags = Flags.command },
    .{ .body = "data", .flags = Flags.more },
    .{ .body = "tail" },
};

fn roundTrip(enc_kind: Encoder.Kind, dec_kind: Decoder.Kind, specs: []const Spec, flag_mask: u8) !void {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    // Encoder buffer sizes below and above the largest header; caller
    // buffers of 1 byte (byte-at-a-time) and of a few bytes.
    for ([_]usize{ 0, 1, 7 }) |step| {
        for ([_]usize{ 1, 16, 256 }) |enc_bufsize| {
            var enc = try Encoder.init(gpa, enc_kind, enc_bufsize);
            defer enc.deinit();
            const wire = try encodeAll(&enc, specs, step);
            defer gpa.free(wire);

            // Decoder fed byte-at-a-time, in small reads and in large ones,
            // with buffers smaller and larger than the large bodies.
            for ([_]usize{ 1, 13, 1 << 20 }) |chunk| {
                for ([_]usize{ 64, 8192 }) |dec_bufsize| {
                    for ([_]bool{ false, true }) |zc| {
                        var dec = try Decoder.init(gpa, dec_kind, dec_bufsize, -1, zc);
                        defer dec.deinit();
                        var got = try decodeAll(&dec, wire, chunk);
                        defer got.deinit();
                        try expectMsgs(specs, &got, flag_mask);
                    }
                }
            }
        }
    }
}

test "v1 round trip" {
    try roundTrip(.v1, .v1, &sample, Flags.more);
}

test "v2 round trip" {
    try roundTrip(.v2, .v2, &sample, Flags.more);
    try roundTrip(.v2, .v2, &sample_cmd, Flags.more | Flags.command);
}

test "v3.1 round trip" {
    try roundTrip(.v3_1, .v2, &sample, Flags.more);
    try roundTrip(.v3_1, .v2, &sample_cmd, Flags.more | Flags.command);
}

test "ZWS round trip, masked and not" {
    const control = [_]Spec{
        .{ .body = "", .flags = Flags.command | Flags.ping },
        .{ .body = "", .flags = Flags.command | Flags.pong },
        .{ .body = "bye", .flags = Flags.command | Flags.close_cmd },
    };
    const all = Flags.more | Flags.command | Flags.cmd_type_mask;
    for ([_][2]bool{ .{ false, false }, .{ true, true } }) |m| {
        const enc_kind: Encoder.Kind = if (m[0]) .ws_masked else .ws;
        const dec_kind: Decoder.Kind = if (m[1]) .ws_masked else .ws;
        try roundTrip(enc_kind, dec_kind, &sample, Flags.more);
        try roundTrip(enc_kind, dec_kind, &sample_cmd, Flags.more | Flags.command);
        try roundTrip(enc_kind, dec_kind, &control, all);
    }
}

test "ZWS wire format" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    // Final binary frame, unmasked, 3-byte payload: flags (MORE), body.
    const wire = try encodeOne(.ws, .{ .body = "hi", .flags = Flags.more });
    defer gpa.free(wire);
    try testing.expectEqualSlices(u8, "\x82\x03\x01hi", wire);

    // 16- and 64-bit payload sizes.
    const mid = try encodeOne(.ws, .{ .body = &p300 });
    defer gpa.free(mid);
    try testing.expectEqualSlices(u8, &.{ 0x82, 126, 0x01, 0x2d, 0 }, mid[0..5]);
    const big_body = try gpa.alloc(u8, 70000);
    defer gpa.free(big_body);
    @memset(big_body, 7);
    const big = try encodeOne(.ws, .{ .body = big_body });
    defer gpa.free(big);
    try testing.expectEqualSlices(u8, &.{ 0x82, 127, 0, 0, 0, 0, 0, 1, 0x11, 0x71, 0 }, big[0..11]);

    // A client's frames are masked; a server rejects unmasked ones and the
    // other way around.
    const masked = try encodeOne(.ws_masked, .{ .body = "hi" });
    defer gpa.free(masked);
    try testing.expectEqual(@as(u8, 0x83), masked[1]);
    for ([_]struct { Decoder.Kind, []const u8 }{ .{ .ws_masked, wire }, .{ .ws, masked } }) |case| {
        var dec = try Decoder.init(gpa, case[0], 64, -1, false);
        defer dec.deinit();
        var used: usize = 0;
        try testing.expectError(error.Proto, dec.decode(case[1], &used));
    }

    // Fragments, unknown opcodes and empty binary frames are refused.
    for ([_][]const u8{ "\x02\x01\x00", "\x83\x01\x00", "\x82\x00" }) |bad| {
        var dec = try Decoder.init(gpa, .ws, 64, -1, false);
        defer dec.deinit();
        var used: usize = 0;
        try testing.expectError(error.Proto, dec.decode(bad, &used));
    }
}

test "v1 wire format" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    const short = try encodeOne(.v1, .{ .body = "hello", .flags = Flags.more });
    defer gpa.free(short);
    try testing.expectEqualSlices(u8, "\x06\x01hello", short);

    // 254 + 1 (flags) = 255 no longer fits the one-byte form.
    const long = try encodeOne(.v1, .{ .body = p255[0..254] });
    defer gpa.free(long);
    try testing.expectEqualSlices(u8, "\xff\x00\x00\x00\x00\x00\x00\x00\xff\x00", long[0..10]);
    try testing.expectEqualSlices(u8, p255[0..254], long[10..]);
}

test "v2 wire format" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    const short = try encodeOne(.v2, .{ .body = "hi", .flags = Flags.more | Flags.command });
    defer gpa.free(short);
    try testing.expectEqualSlices(u8, "\x05\x02hi", short);

    const long = try encodeOne(.v2, .{ .body = &p256 });
    defer gpa.free(long);
    try testing.expectEqualSlices(u8, "\x02\x00\x00\x00\x00\x00\x00\x01\x00", long[0..9]);
    try testing.expectEqual(@as(usize, 9 + 256), long.len);
}

fn encodeSub(kind: Encoder.Kind, subscribe: bool, topic: []const u8) ![]u8 {
    var m: Msg = undefined;
    if (subscribe) try m.initSubscribe(topic) else try m.initCancel(topic);
    var enc = try Encoder.init(gpa, kind, 64);
    defer enc.deinit();
    enc.loadMsg(&m);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    while (true) {
        var p: ?[*]u8 = null;
        const n = enc.encode(&p, 0);
        if (n == 0) break;
        try out.appendSlice(gpa, p.?[0..n]);
    }
    return out.toOwnedSlice(gpa);
}

test "subscribe and cancel on the wire" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    const Case = struct { kind: Encoder.Kind, sub: bool, want: []const u8 };
    const cases = [_]Case{
        // ZMTP 3.1: command frames.
        .{ .kind = .v3_1, .sub = true, .want = "\x04\x0f\x09SUBSCRIBEtopic" },
        .{ .kind = .v3_1, .sub = false, .want = "\x04\x0c\x06CANCELtopic" },
        // ZMTP 3.0 / 2.0: message frames with a 1/0 prefix byte.
        .{ .kind = .v2, .sub = true, .want = "\x00\x06\x01topic" },
        .{ .kind = .v2, .sub = false, .want = "\x00\x06\x00topic" },
        // ZMTP 1.0: size counts flags + prefix.
        .{ .kind = .v1, .sub = true, .want = "\x07\x00\x01topic" },
        .{ .kind = .v1, .sub = false, .want = "\x07\x00\x00topic" },
    };
    for (cases) |case| {
        const wire = try encodeSub(case.kind, case.sub, "topic");
        defer gpa.free(wire);
        try testing.expectEqualSlices(u8, case.want, wire);
    }

    // A 3.1 subscription decodes as a command frame whose body is the
    // command name + topic; the engine maps it to Flags.subscribe.
    const wire = try encodeSub(.v3_1, true, "topic");
    defer gpa.free(wire);
    var dec = try Decoder.init(gpa, .v2, 256, -1, false);
    defer dec.deinit();
    var got = try decodeAll(&dec, wire, wire.len);
    defer got.deinit();
    try testing.expectEqual(@as(usize, 1), got.msgs.items.len);
    try testing.expectEqual(Flags.command, got.msgs.items[0].flags);
    try testing.expectEqualStrings("\x09SUBSCRIBEtopic", got.msgs.items[0].slice());

    // Long topic: the size counts the command name, which can make the
    // frame long even though the topic alone fits in a byte.
    const topic = p255[0..250];
    const long = try encodeSub(.v3_1, true, topic);
    defer gpa.free(long);
    try testing.expectEqualSlices(u8, "\x06\x00\x00\x00\x00\x00\x00\x01\x04\x09SUBSCRIBE", long[0..19]);
    const v2_long = try encodeSub(.v2, true, &p255);
    defer gpa.free(v2_long);
    try testing.expectEqualSlices(u8, "\x02\x00\x00\x00\x00\x00\x00\x01\x00\x01", v2_long[0..10]);
}

test "encoder returns large bodies in place" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    var enc = try Encoder.init(gpa, .v2, 64);
    defer enc.deinit();
    var m = try makeMsg(.{ .body = &p300 });
    const body = m.data();
    enc.loadMsg(&m);

    // The header and the start of the body fill the internal buffer...
    var p: ?[*]u8 = null;
    try testing.expectEqual(@as(usize, 64), enc.encode(&p, 0));
    // ...then the rest of the body is returned in place.
    p = null;
    try testing.expectEqual(@as(usize, 300 - 55), enc.encode(&p, 0));
    try testing.expectEqual(@as([*]u8, @ptrCast(body.?)) + 55, p.?);
    p = null;
    try testing.expectEqual(@as(usize, 0), enc.encode(&p, 0));
    try testing.expect(!enc.inProgress());
}

test "raw codec passes bytes through" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    var enc = try Encoder.init(gpa, .raw, 16);
    defer enc.deinit();
    const specs = [_]Spec{ .{ .body = "abc", .flags = Flags.more }, .{ .body = &p300 } };
    for ([_]usize{ 0, 1 }) |step| {
        const wire = try encodeAll(&enc, &specs, step);
        defer gpa.free(wire);
        try testing.expectEqualSlices(u8, "abc" ++ p300, wire);
    }

    var dec = try Decoder.init(gpa, .raw, 1024, -1, false);
    defer dec.deinit();
    // Every read is one message; large reads point into the block.
    var got = try decodeAll(&dec, "abc" ++ p300, 100);
    defer got.deinit();
    try testing.expectEqual(@as(usize, 4), got.msgs.items.len);
    try testing.expectEqualSlices(u8, "abc" ++ p300[0..97], got.msgs.items[0].slice());
    try testing.expect(got.msgs.items[0].isZcmsg());
    try testing.expectEqualSlices(u8, p300[297..], got.msgs.items[3].slice());
    try testing.expect(got.msgs.items[3].isVsm());

    // Input that is not the decoder's buffer is copied.
    var used: usize = 0;
    try testing.expect(try dec.decode(&p300, &used));
    try testing.expectEqual(@as(usize, 300), used);
    try testing.expect(dec.msg().isLmsg());
    try testing.expectEqualSlices(u8, &p300, dec.msg().slice());
}

test "zero-copy messages share the receive block" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    const specs = [_]Spec{ .{ .body = &p300, .flags = Flags.more }, .{ .body = "small" }, .{ .body = &p256 } };
    var enc = try Encoder.init(gpa, .v2, 64);
    defer enc.deinit();
    const wire = try encodeAll(&enc, &specs, 0);
    defer gpa.free(wire);

    var dec = try Decoder.init(gpa, .v2, 4096, -1, true);
    defer dec.deinit();
    const block = dec.bufs.shared.buffer();
    var got = try decodeAll(&dec, wire, wire.len);
    try expectMsgs(&specs, &got, Flags.more);

    const ms = got.msgs.items;
    try testing.expect(ms[0].isZcmsg() and ms[1].isVsm() and ms[2].isZcmsg());
    const start = @intFromPtr(dec.bufs.shared.data().?);
    try testing.expect(@intFromPtr(ms[0].data()) > start and @intFromPtr(ms[0].data()) < start + 4096);

    // Two messages + the decoder hold the block.
    const refs = SharedAllocator.blockRefCount;
    try testing.expectEqual(@as(u32, 3), refs(block.?));

    // Copies share the content refcount, not the block refcount.
    var copy: Msg = .empty();
    try copy.copy(&ms[0]);

    // The next read cannot reuse a referenced block: the decoder moves on
    // and leaves the old one to the messages (testing.allocator reports a
    // leak if the last close does not free it).
    _ = dec.getBuffer();
    try testing.expect(dec.bufs.shared.buffer() != block);
    try testing.expectEqual(@as(u32, 2), refs(block.?));
    try ms[0].close();
    ms[0].init();
    try testing.expectEqual(@as(u32, 2), refs(block.?));
    try copy.close();
    try testing.expectEqual(@as(u32, 1), refs(block.?));
    got.deinit(); // closes the last one: block freed

    // Without outstanding messages the block is reused.
    const current = dec.bufs.shared.buffer();
    _ = dec.getBuffer();
    try testing.expectEqual(current, dec.bufs.shared.buffer());
}

test "zero-copy body larger than the rest of the block is copied" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    var enc = try Encoder.init(gpa, .v2, 64);
    defer enc.deinit();
    const specs = [_]Spec{ .{ .body = &p300 }, .{ .body = &p300 } };
    const wire = try encodeAll(&enc, &specs, 0);
    defer gpa.free(wire);

    // 400 bytes fit the first frame but not the second.
    var dec = try Decoder.init(gpa, .v2, 400, -1, true);
    defer dec.deinit();
    var got = try decodeAll(&dec, wire, 400);
    defer got.deinit();
    try expectMsgs(&specs, &got, 0);
    try testing.expect(got.msgs.items[0].isZcmsg());
    try testing.expect(got.msgs.items[1].isLmsg());
}

test "decoder reads large bodies in place" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    var dec = try Decoder.init(gpa, .v2, 16, -1, false);
    defer dec.deinit();
    const header = "\x02\x00\x00\x00\x00\x00\x00\x01\x2c";
    var used: usize = 0;
    try testing.expect(!try dec.decode(header, &used));
    try testing.expectEqual(header.len, used);

    // The pending body (300) exceeds the buffer (16): read into it directly.
    const buf = dec.getBuffer();
    try testing.expectEqual(@as(usize, 300), buf.len);
    try testing.expectEqual(dec.msg().data(), @as(?*anyopaque, buf.ptr));
    @memcpy(buf[0..100], p300[0..100]);
    try testing.expect(!try dec.decode(buf[0..100], &used));
    const rest = dec.getBuffer();
    try testing.expectEqual(@as(usize, 200), rest.len);
    @memcpy(rest, p300[100..]);
    try testing.expect(try dec.decode(rest, &used));
    try testing.expectEqual(@as(usize, 200), used);
    try testing.expectEqualSlices(u8, &p300, dec.msg().slice());
}

test "maxmsgsize and malformed frames" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    var used: usize = 0;
    {
        var dec = try Decoder.init(gpa, .v2, 64, 100, false);
        defer dec.deinit();
        try testing.expect(try dec.decode("\x00\x64" ++ p255[0..100], &used));
        try testing.expectError(error.MsgSize, dec.decode("\x00\x65", &used));
        try testing.expectEqual(@as(usize, 2), used);
    }
    {
        var dec = try Decoder.init(gpa, .v2, 64, 100, false);
        defer dec.deinit();
        try testing.expectError(error.MsgSize, dec.decode("\x02\x00\x00\x00\x00\x00\x00\x01\x00", &used));
    }
    {
        var dec = try Decoder.init(gpa, .v2, 64, 0, false);
        defer dec.deinit();
        try testing.expect(try dec.decode("\x00\x00", &used));
        try testing.expectError(error.MsgSize, dec.decode("\x00\x01x", &used));
    }
    // Under Valgrind the oversized mmap fails with EINVAL, which
    // std.heap.PageAllocator treats as unreachable.
    if (std.valgrind.runningOnValgrind() == 0) {
        // Sizes that do not fit in memory.
        var dec = try Decoder.init(gpa, .v2, 64, -1, false);
        defer dec.deinit();
        try testing.expectError(error.NoMem, dec.decode("\x02\x7f\xff\xff\xff\xff\xff\xff\x00", &used));
    }
    {
        // v1 counts the flags byte: 101 = 100-byte body.
        var dec = try Decoder.init(gpa, .v1, 64, 100, false);
        defer dec.deinit();
        try testing.expect(try dec.decode("\x65\x00" ++ p255[0..100], &used));
        try testing.expectError(error.MsgSize, dec.decode("\x66", &used));
    }
    {
        var dec = try Decoder.init(gpa, .v1, 64, 100, false);
        defer dec.deinit();
        try testing.expectError(error.MsgSize, dec.decode("\xff\x00\x00\x00\x00\x00\x00\x01\x00", &used));
    }
    {
        var dec = try Decoder.init(gpa, .v1, 64, -1, false);
        defer dec.deinit();
        try testing.expectError(error.Proto, dec.decode("\x00", &used));
        var dec8 = try Decoder.init(gpa, .v1, 64, -1, false);
        defer dec8.deinit();
        try testing.expectError(error.Proto, dec8.decode("\xff\x00\x00\x00\x00\x00\x00\x00\x00", &used));
    }
}

test "decode stops at each message" {
    const prev = useTestAllocator();
    defer msg_mod.allocator = prev;

    var dec = try Decoder.init(gpa, .v2, 64, -1, false);
    defer dec.deinit();
    const wire = "\x01\x01a\x00\x02bc\x00";
    var used: usize = 0;
    try testing.expect(try dec.decode(wire, &used));
    try testing.expectEqual(@as(usize, 3), used);
    try testing.expectEqualStrings("a", dec.msg().slice());
    try testing.expect(dec.msg().hasMore());
    try testing.expect(try dec.decode(wire[3..], &used));
    try testing.expectEqual(@as(usize, 4), used);
    try testing.expectEqualStrings("bc", dec.msg().slice());
    // A partial header is consumed and kept.
    try testing.expect(!try dec.decode(wire[7..], &used));
    try testing.expectEqual(@as(usize, 1), used);
    try testing.expect(try dec.decode("\x00", &used));
    try testing.expectEqual(@as(usize, 0), dec.msg().size());
}
