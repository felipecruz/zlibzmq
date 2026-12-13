// SPDX-License-Identifier: MPL-2.0
//! ZMTP frame encoders: encoder_base_t (encoder.hpp) with the v1 (ZMTP 1.0),
//! v2 (ZMTP 2.0 / 3.0), v3.1, ZWS 2.0 (WebSocket) and raw wire formats.
//!
//! The encoder is a small state machine. Each step points the writer at a
//! run of bytes (a frame header in `tmp`, or the message body) and names
//! the step to run once those bytes are out:
//!
//!     loadMsg ─▶ message_ready (header) ─▶ size_ready (body) ─▶ done
//!
//! Wire formats (sizes are big-endian):
//!  - v1:   [len+1 : u8 | 0xff, len+1 : u64] [flags & more] body
//!          where len counts a 1/0 prefix byte for subscribe/cancel
//!  - v2:   [more|large|command] [len : u8 | len : u64] body
//!          subscribe/cancel prefixed with a 1/0 byte
//!  - v3.1: as v2, but subscribe/cancel are command frames whose body
//!          starts with "\x09SUBSCRIBE" / "\x06CANCEL"
//!  - raw:  body only

const std = @import("std");
const msg_mod = @import("../core/msg.zig");
const Msg = msg_mod.Msg;
const Flags = msg_mod.Flags;
const proto = @import("v2_protocol.zig");
const ws = @import("ws_protocol.zig");
const random = @import("../core/random.zig");

const Step = enum { message_ready, size_ready };

/// Where `write_off` points. Offsets instead of raw pointers keep the
/// encoder movable even while the body of a small (inline) message or a
/// header in `tmp` is half written.
const Source = enum { none, tmp, body, masked };

/// Largest header: v3.1 long frame + "\x09SUBSCRIBE".
const tmp_size = 9 + msg_mod.sub_cmd_name_size;

pub const Encoder = struct {
    /// `ws`: a WebSocket server's frames; `ws_masked`: a client's, which
    /// are masked.
    pub const Kind = enum { v1, v2, v3_1, raw, ws, ws_masked };

    gpa: std.mem.Allocator,
    kind: Kind,
    buf: []u8,
    tmp: [tmp_size]u8 = undefined,
    src: Source = .none,
    write_off: usize = 0,
    to_write: usize = 0,
    next: Step = .message_ready,
    /// The current run is the last one of the message: once it is
    /// written, the message is released.
    new_msg_flag: bool = true,
    in_progress: Msg,
    /// libzmq tests `_in_progress != NULL`; here the message is held by
    /// value, so this says whether it is live.
    loaded: bool = false,
    /// ZWS: the frame's masking key, where the body's mask starts, and the
    /// masked copy of the body (libzmq masks in place unless shared; a
    /// copy is always safe).
    mask: [4]u8 = undefined,
    mask_offset: usize = 0,
    masked: Msg = .empty(),

    /// `bufsize` is the internal batching buffer used when the caller
    /// passes no buffer to `encode`.
    pub fn init(gpa: std.mem.Allocator, kind: Kind, bufsize: usize) error{NoMem}!Encoder {
        std.debug.assert(bufsize > 0);
        return .{
            .gpa = gpa,
            .kind = kind,
            .buf = gpa.alloc(u8, bufsize) catch return error.NoMem,
            .in_progress = .empty(),
        };
    }

    pub fn deinit(self: *Encoder) void {
        self.in_progress.close() catch unreachable;
        self.masked.close() catch unreachable;
        self.gpa.free(self.buf);
    }

    /// Takes over `msg` (which is reset to an empty message) and starts
    /// encoding it. Only valid once the previous message is fully
    /// encoded, i.e. after `encode` returned 0.
    pub fn loadMsg(self: *Encoder, msg: *Msg) void {
        std.debug.assert(!self.loaded);
        self.in_progress.close() catch unreachable;
        self.in_progress = msg.*;
        msg.init();
        self.loaded = true;
        self.step();
    }

    /// True while a loaded message still has bytes to produce.
    pub fn inProgress(self: *const Encoder) bool {
        return self.loaded;
    }

    /// Produces encoded bytes of the loaded message.
    ///
    /// - `data.* != null`: copies up to `size` bytes into that buffer.
    /// - `data.* == null`: fills the internal buffer and points `data.*`
    ///   at it, except that a run at least as large as the internal buffer
    ///   (typically a large body) is returned in place, without copying:
    ///   `data.*` then points into the message itself.
    ///
    /// Returns the number of bytes available at `data.*`; they stay valid
    /// until the next call. 0 means the message is done (or none was
    /// loaded): load the next one.
    pub fn encode(self: *Encoder, data: *?[*]u8, size: usize) usize {
        const caller_buf = data.*;
        const buffer: [*]u8 = caller_buf orelse self.buf.ptr;
        const buffersize = if (caller_buf != null) size else self.buf.len;

        if (!self.loaded) return 0;

        var pos: usize = 0;
        while (pos < buffersize) {
            // The current run is exhausted: either the message is
            // complete, or move to its next run.
            if (self.to_write == 0) {
                if (self.new_msg_flag) {
                    self.in_progress.close() catch unreachable;
                    self.in_progress.init();
                    self.loaded = false;
                    break;
                }
                self.step();
            }

            // Zero-copy: hand out a run that would fill the whole buffer
            // anyway, instead of copying it piecewise.
            if (pos == 0 and caller_buf == null and self.to_write >= buffersize) {
                data.* = self.writePos();
                pos = self.to_write;
                self.src = .none;
                self.write_off = 0;
                self.to_write = 0;
                return pos;
            }

            const to_copy = @min(self.to_write, buffersize - pos);
            @memcpy(buffer[pos..][0..to_copy], self.writePos()[0..to_copy]);
            pos += to_copy;
            self.write_off += to_copy;
            self.to_write -= to_copy;
        }

        data.* = buffer;
        return pos;
    }

    fn writePos(self: *Encoder) [*]u8 {
        const base: [*]u8 = switch (self.src) {
            .none, .tmp => &self.tmp,
            .body => self.in_progress.slice().ptr,
            .masked => self.masked.slice().ptr,
        };
        return base + self.write_off;
    }

    fn nextStep(self: *Encoder, src: Source, to_write: usize, next: Step, new_msg_flag: bool) void {
        self.src = src;
        self.write_off = 0;
        self.to_write = to_write;
        self.next = next;
        self.new_msg_flag = new_msg_flag;
    }

    fn step(self: *Encoder) void {
        switch (self.next) {
            .size_ready => self.sizeReady(),
            .message_ready => switch (self.kind) {
                .v1 => self.v1MessageReady(),
                .v2 => self.v2MessageReady(),
                .v3_1 => self.v31MessageReady(),
                .ws, .ws_masked => self.wsMessageReady(),
                // Raw frames are the body alone.
                .raw => self.nextStep(.body, self.in_progress.size(), .message_ready, true),
            },
        }
    }

    fn sizeReady(self: *Encoder) void {
        if (self.kind == .ws_masked) {
            const body = self.in_progress.slice();
            self.masked.close() catch unreachable;
            self.masked.initSize(body.len) catch @panic("out of memory");
            const dest = self.masked.slice();
            for (body, dest, 0..) |b, *d, i| d.* = b ^ self.mask[(self.mask_offset + i) % 4];
            self.nextStep(.masked, body.len, .message_ready, true);
            return;
        }
        self.nextStep(.body, self.in_progress.size(), .message_ready, true);
    }

    /// ZWS 2.0: a final WebSocket frame. Messages are binary frames whose
    /// payload starts with a flags byte (and, as in ZMTP 3.0, a 1/0 byte
    /// for subscribe/cancel); ping, pong and close are control frames.
    fn wsMessageReady(self: *Encoder) void {
        const m = &self.in_progress;
        const must_mask = self.kind == .ws_masked;
        var n: usize = 0;
        var binary = false;
        self.tmp[n] = 0x80 | @as(u8, if (m.isPing())
            ws.opcode_ping
        else if (m.isPong())
            ws.opcode_pong
        else if (m.isCloseCmd())
            ws.opcode_close
        else blk: {
            binary = true;
            break :blk ws.opcode_binary;
        });
        n += 1;

        var size: u64 = m.size();
        if (binary) size += 1;
        if (m.isSubscribe() or m.isCancel()) size += 1;
        self.tmp[n] = if (must_mask) 0x80 else 0;
        if (size <= 125) {
            self.tmp[n] |= @intCast(size);
            n += 1;
        } else if (size <= 0xffff) {
            self.tmp[n] |= 126;
            std.mem.writeInt(u16, self.tmp[n + 1 ..][0..2], @intCast(size), .big);
            n += 3;
        } else {
            self.tmp[n] |= 127;
            std.mem.writeInt(u64, self.tmp[n + 1 ..][0..8], size, .big);
            n += 9;
        }

        if (must_mask) {
            self.mask = @bitCast(random.int(u32));
            @memcpy(self.tmp[n..][0..4], &self.mask);
            n += 4;
        } else {
            self.mask = @splat(0);
        }

        var mi: usize = 0;
        if (binary) {
            var flags: u8 = 0;
            if (m.flags & Flags.more != 0) flags |= ws.more_flag;
            if (m.flags & Flags.command != 0) flags |= ws.command_flag;
            self.tmp[n] = flags ^ self.mask[mi];
            mi += 1;
            n += 1;
        }
        if (m.isSubscribe() or m.isCancel()) {
            self.tmp[n] = @as(u8, @intFromBool(m.isSubscribe())) ^ self.mask[mi];
            mi += 1;
            n += 1;
        }
        self.mask_offset = mi;
        self.nextStep(.tmp, n, .size_ready, false);
    }

    fn v1MessageReady(self: *Encoder) void {
        const m = &self.in_progress;
        var header_size: usize = 2; // size byte + flags byte
        // The size includes the flags byte.
        var size: u64 = m.size() + 1;
        if (m.isSubscribe() or m.isCancel()) size += 1;

        if (size < std.math.maxInt(u8)) {
            self.tmp[0] = @intCast(size);
            self.tmp[1] = m.flags & Flags.more;
        } else {
            self.tmp[0] = std.math.maxInt(u8);
            std.mem.writeInt(u64, self.tmp[1..9], size, .big);
            self.tmp[9] = m.flags & Flags.more;
            header_size = 10;
        }

        if (m.isSubscribe()) {
            self.tmp[header_size] = 1;
            header_size += 1;
        } else if (m.isCancel()) {
            self.tmp[header_size] = 0;
            header_size += 1;
        }

        self.nextStep(.tmp, header_size, .size_ready, false);
    }

    fn v2MessageReady(self: *Encoder) void {
        const m = &self.in_progress;
        var size: u64 = m.size();
        var protocol_flags: u8 = 0;
        if (m.flags & Flags.more != 0) protocol_flags |= proto.more_flag;
        if (m.flags & Flags.command != 0) protocol_flags |= proto.command_flag;
        if (m.isSubscribe() or m.isCancel()) size += 1;
        // libzmq decides `large` from the body size alone, which sets no
        // large flag for a 255-byte subscription sent with an 8-byte size;
        // use the size actually written so the frame stays decodable.
        if (size > std.math.maxInt(u8)) protocol_flags |= proto.large_flag;

        const header_size = self.writeV2Header(protocol_flags, size);
        var n = header_size;
        if (m.isSubscribe()) {
            self.tmp[n] = 1;
            n += 1;
        } else if (m.isCancel()) {
            self.tmp[n] = 0;
            n += 1;
        }

        self.nextStep(.tmp, n, .size_ready, false);
    }

    fn v31MessageReady(self: *Encoder) void {
        const m = &self.in_progress;
        var size: u64 = m.size();
        var protocol_flags: u8 = 0;
        if (m.flags & Flags.more != 0) protocol_flags |= proto.more_flag;
        // ZMTP 3.1 sends subscriptions as SUBSCRIBE/CANCEL commands.
        if (m.flags & Flags.command != 0 or m.isSubscribe() or m.isCancel()) {
            protocol_flags |= proto.command_flag;
            if (m.isSubscribe()) {
                size += msg_mod.sub_cmd_name_size;
            } else if (m.isCancel()) {
                size += msg_mod.cancel_cmd_name_size;
            }
        }
        if (size > std.math.maxInt(u8)) protocol_flags |= proto.large_flag;

        var n = self.writeV2Header(protocol_flags, size);
        if (m.isSubscribe()) {
            @memcpy(self.tmp[n..][0..proto.sub_cmd_name.len], proto.sub_cmd_name);
            n += proto.sub_cmd_name.len;
        } else if (m.isCancel()) {
            @memcpy(self.tmp[n..][0..proto.cancel_cmd_name.len], proto.cancel_cmd_name);
            n += proto.cancel_cmd_name.len;
        }

        self.nextStep(.tmp, n, .size_ready, false);
    }

    /// Flags byte plus a 1- or 8-byte size; returns the header length.
    fn writeV2Header(self: *Encoder, protocol_flags: u8, size: u64) usize {
        self.tmp[0] = protocol_flags;
        if (size > std.math.maxInt(u8)) {
            std.mem.writeInt(u64, self.tmp[1..9], size, .big);
            return 9;
        }
        self.tmp[1] = @intCast(size);
        return 2;
    }
};
