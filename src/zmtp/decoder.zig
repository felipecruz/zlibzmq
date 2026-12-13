// SPDX-License-Identifier: MPL-2.0
//! ZMTP frame decoders: decoder_base_t (decoder.hpp) with the v1 (ZMTP 1.0),
//! v2 (ZMTP 2.0 / 3.x), ZWS 2.0 (WebSocket) and raw wire formats. See
//! encoder.zig for the frame layouts.
//!
//! Like the encoder, a decoder is a state machine: each step names a run of
//! bytes to fill (a header field in `tmp`, or the message body) and the step
//! to run once it is full. The engine drives it like this:
//!
//!     buf = getBuffer()            read up to buf.len bytes into buf
//!     decode(buf[0..n], &used)     true: msg() is ready; call again with
//!                                  the remaining buf[used..n]
//!
//! v2 and raw read into a refcounted shared block (decoder_allocators.zig)
//! and may return zero-copy messages pointing into it.
//!
//! ZMTP 3.1 SUBSCRIBE/CANCEL commands come out as plain command frames
//! (Flags.command); turning them into Flags.subscribe/cancel is the
//! engine's job (zmtp_engine's process_command_message), as in libzmq.

const std = @import("std");
const err = @import("../core/err.zig");
const msg_mod = @import("../core/msg.zig");
const Msg = msg_mod.Msg;
const Flags = msg_mod.Flags;
const proto = @import("v2_protocol.zig");
const ws = @import("ws_protocol.zig");
const allocators = @import("decoder_allocators.zig");
const SingleAllocator = allocators.SingleAllocator;
const SharedAllocator = allocators.SharedAllocator;

const Step = enum {
    flags_ready,
    one_byte_size_ready,
    eight_byte_size_ready,
    message_ready,
    // ZWS 2.0.
    ws_opcode_ready,
    ws_size_first_byte_ready,
    ws_short_size_ready,
    ws_long_size_ready,
    ws_mask_ready,
    ws_flags_ready,
};

/// Where `read_off` points. Offsets keep the decoder movable even while
/// filling `tmp` or the inline body of a small message.
const Target = enum { tmp, body };

const Buffers = union(enum) {
    single: SingleAllocator,
    shared: SharedAllocator,
};

pub const Decoder = struct {
    /// `ws`: frames a WebSocket client receives; `ws_masked`: frames a
    /// server receives, which must be masked.
    pub const Kind = enum { v1, v2, raw, ws, ws_masked };

    kind: Kind,
    bufs: Buffers,
    target: Target = .tmp,
    read_off: usize = 0,
    to_read: usize = 0,
    next: Step,
    tmp: [8]u8 = undefined,
    /// v2: flags of the frame being read, applied once its message exists.
    msg_flags: u8 = 0,
    in_progress: Msg,
    zero_copy: bool,
    /// Negative: unlimited (ZMQ_MAXMSGSIZE = -1).
    max_msg_size: i64,
    /// ZWS: the frame's opcode, payload size and masking key.
    ws_opcode: u8 = 0,
    ws_size: u64 = 0,
    ws_mask: [4]u8 = @splat(0),

    /// `bufsize` is the receive buffer size. `max_msg_size` and `zero_copy`
    /// only apply to the framed kinds (`zero_copy` to v2 only); raw always
    /// returns large reads zero-copy, like libzmq.
    pub fn init(gpa: std.mem.Allocator, kind: Kind, bufsize: usize, max_msg_size: i64, zero_copy: bool) error{NoMem}!Decoder {
        var self: Decoder = .{
            .kind = kind,
            .bufs = switch (kind) {
                .v1, .ws, .ws_masked => .{ .single = try .init(gpa, bufsize) },
                .v2 => .{ .shared = .init(gpa, bufsize) },
                // One message per read, so one content slot.
                .raw => .{ .shared = .initMax(gpa, bufsize, 1) },
            },
            .next = switch (kind) {
                .v1 => .one_byte_size_ready,
                .v2 => .flags_ready,
                .raw => .message_ready,
                .ws, .ws_masked => .ws_opcode_ready,
            },
            .in_progress = .empty(),
            .zero_copy = zero_copy,
            .max_msg_size = max_msg_size,
        };
        // decoder_base_t allocates up front; raw_decoder_t does not.
        if (kind == .v2) _ = try self.bufs.shared.tryAllocate();
        self.nextStep(.tmp, 1, self.next);
        return self;
    }

    pub fn deinit(self: *Decoder) void {
        self.in_progress.close() catch unreachable;
        switch (self.bufs) {
            .single => |*a| a.deinit(),
            .shared => |*a| a.deinit(),
        }
    }

    /// The decoded message once `decode` returns true. The caller takes it
    /// (e.g. `Msg.move`) or leaves it to be closed by the next frame.
    pub fn msg(self: *Decoder) *Msg {
        return &self.in_progress;
    }

    /// The buffer the caller should read into next. When the pending run
    /// (a large body) is at least as large as the receive buffer, this is
    /// the message body itself, so the bytes land there without a copy.
    /// Valid until the next getBuffer/decode call.
    pub fn getBuffer(self: *Decoder) []u8 {
        switch (self.bufs) {
            .single => |*a| {
                const buf = a.allocate();
                if (self.to_read >= a.size()) return self.readPos()[0..self.to_read];
                return buf[0..a.size()];
            },
            .shared => |*a| {
                const buf = a.allocate();
                if (self.kind != .raw and self.to_read >= a.size()) return self.readPos()[0..self.to_read];
                return buf[0..a.size()];
            },
        }
    }

    /// Lowers the usable size of the receive buffer until the next
    /// getBuffer (the engine uses it to read the greeting exactly).
    /// No-op for v1 and raw, as in libzmq.
    pub fn resizeBuffer(self: *Decoder, new_size: usize) void {
        switch (self.kind) {
            .v2 => self.bufs.shared.resize(new_size),
            .v1, .raw, .ws, .ws_masked => {},
        }
    }

    /// Consumes bytes from `data`, normally (a prefix of) what getBuffer
    /// returned, though any buffer works (it is then copied).
    ///
    /// Always sets `bytes_used` to how many bytes were consumed, also on
    /// error. Returns true as soon as a message is complete: it is in
    /// `msg()` and `data[bytes_used..]` has not been looked at yet, so call
    /// again with the rest. Returns false when all of `data` was consumed
    /// without completing a message.
    ///
    /// Errors (libzmq errno): MsgSize (frame above max_msg_size, or not
    /// addressable), Proto (v1 zero length byte: EPROTO), NoMem. After an
    /// error the stream is unusable.
    pub fn decode(self: *Decoder, data: []const u8, bytes_used: *usize) err.Error!bool {
        if (self.kind == .raw) return self.rawDecode(data, bytes_used);

        bytes_used.* = 0;

        // The caller read straight into the run we asked for.
        if (data.ptr == self.readPos()) {
            std.debug.assert(data.len <= self.to_read);
            self.read_off += data.len;
            self.to_read -= data.len;
            bytes_used.* = data.len;

            while (self.to_read == 0) {
                if (try self.step(data.ptr + bytes_used.*)) return true;
            }
            return false;
        }

        while (bytes_used.* < data.len) {
            const to_copy = @min(self.to_read, data.len - bytes_used.*);
            // A zero-copy body already sits where the caller read it.
            const dst = self.readPos();
            if (dst != data.ptr + bytes_used.*) @memcpy(dst[0..to_copy], data[bytes_used.*..][0..to_copy]);

            self.read_off += to_copy;
            self.to_read -= to_copy;
            bytes_used.* += to_copy;
            while (self.to_read == 0) {
                if (try self.step(data.ptr + bytes_used.*)) return true;
            }
        }
        return false;
    }

    fn readPos(self: *Decoder) [*]u8 {
        const base: [*]u8 = switch (self.target) {
            .tmp => &self.tmp,
            .body => self.in_progress.slice().ptr,
        };
        return base + self.read_off;
    }

    fn nextStep(self: *Decoder, target: Target, to_read: usize, next: Step) void {
        self.target = target;
        self.read_off = 0;
        self.to_read = to_read;
        self.next = next;
    }

    /// Runs the step whose run just filled. `read_from` is the next unread
    /// input byte (v2 uses it to build zero-copy messages). True = message
    /// ready.
    fn step(self: *Decoder, read_from: [*]const u8) err.Error!bool {
        return switch (self.kind) {
            .v1 => switch (self.next) {
                .one_byte_size_ready => self.v1OneByteSizeReady(),
                .eight_byte_size_ready => self.v1EightByteSizeReady(),
                .flags_ready => self.v1FlagsReady(),
                .message_ready => self.messageReady(.one_byte_size_ready),
                else => unreachable,
            },
            .v2 => switch (self.next) {
                .flags_ready => self.v2FlagsReady(),
                .one_byte_size_ready => self.v2SizeReady(self.tmp[0], read_from),
                .eight_byte_size_ready => self.v2SizeReady(std.mem.readInt(u64, &self.tmp, .big), read_from),
                .message_ready => self.messageReady(.flags_ready),
                else => unreachable,
            },
            .ws, .ws_masked => switch (self.next) {
                .ws_opcode_ready => self.wsOpcodeReady(),
                .ws_size_first_byte_ready => self.wsSizeFirstByteReady(),
                .ws_short_size_ready => self.wsSizeKnown(std.mem.readInt(u16, self.tmp[0..2], .big)),
                .ws_long_size_ready => self.wsSizeKnown(std.mem.readInt(u64, &self.tmp, .big)),
                .ws_mask_ready => self.wsMaskReady(),
                .ws_flags_ready => self.wsFlagsReady(),
                .message_ready => self.wsMessageReady(),
                else => unreachable,
            },
            .raw => unreachable,
        };
    }

    // ZWS 2.0: [FIN|opcode] [MASK|size7] [size16 | size64] [mask key]
    // payload, the payload of a binary frame starting with a flags byte.

    fn wsOpcodeReady(self: *Decoder) err.Error!bool {
        // Fragmented messages are not supported.
        if (self.tmp[0] & 0x80 == 0) return error.Proto;
        self.ws_opcode = self.tmp[0] & 0x0f;
        self.msg_flags = switch (self.ws_opcode) {
            ws.opcode_binary => 0,
            ws.opcode_close => Flags.command | Flags.close_cmd,
            ws.opcode_ping => Flags.command | Flags.ping,
            ws.opcode_pong => Flags.command | Flags.pong,
            else => return error.Proto,
        };
        self.nextStep(.tmp, 1, .ws_size_first_byte_ready);
        return false;
    }

    fn wsSizeFirstByteReady(self: *Decoder) err.Error!bool {
        const masked = self.tmp[0] & 0x80 != 0;
        if (masked != (self.kind == .ws_masked)) return error.Proto;
        const size = self.tmp[0] & 0x7f;
        switch (size) {
            126 => self.nextStep(.tmp, 2, .ws_short_size_ready),
            127 => self.nextStep(.tmp, 8, .ws_long_size_ready),
            else => return self.wsSizeKnown(size),
        }
        return false;
    }

    fn wsSizeKnown(self: *Decoder, size: u64) err.Error!bool {
        self.ws_size = size;
        if (self.kind == .ws_masked) {
            self.nextStep(.tmp, 4, .ws_mask_ready);
            return false;
        }
        return self.wsMaskReady();
    }

    fn wsMaskReady(self: *Decoder) err.Error!bool {
        if (self.kind == .ws_masked) @memcpy(&self.ws_mask, self.tmp[0..4]);
        if (self.ws_opcode != ws.opcode_binary) return self.wsBodyReady();
        // A binary frame has at least its flags byte.
        if (self.ws_size == 0) return error.Proto;
        self.nextStep(.tmp, 1, .ws_flags_ready);
        return false;
    }

    fn wsFlagsReady(self: *Decoder) err.Error!bool {
        const flags = self.tmp[0] ^ self.ws_mask[0];
        if (flags & ws.more_flag != 0) self.msg_flags |= Flags.more;
        if (flags & ws.command_flag != 0) self.msg_flags |= Flags.command;
        self.ws_size -= 1;
        return self.wsBodyReady();
    }

    fn wsBodyReady(self: *Decoder) err.Error!bool {
        if (self.exceedsMax(self.ws_size)) return error.MsgSize;
        const size = std.math.cast(usize, self.ws_size) orelse return error.MsgSize;
        try self.initBody(size);
        self.in_progress.setFlags(self.msg_flags);
        self.nextStep(.body, size, .message_ready);
        return false;
    }

    fn wsMessageReady(self: *Decoder) bool {
        if (self.kind == .ws_masked) {
            // The flags byte of a binary frame used the first mask byte.
            const offset: usize = @intFromBool(self.ws_opcode == ws.opcode_binary);
            for (self.in_progress.slice(), 0..) |*b, i| b.* ^= self.ws_mask[(offset + i) % 4];
        }
        return self.messageReady(.ws_opcode_ready);
    }

    fn messageReady(self: *Decoder, first: Step) bool {
        self.nextStep(.tmp, 1, first);
        return true;
    }

    fn exceedsMax(self: *const Decoder, size: u64) bool {
        return self.max_msg_size >= 0 and size > @as(u64, @intCast(self.max_msg_size));
    }

    /// Replaces the in-progress message with a fresh `size`-byte one.
    fn initBody(self: *Decoder, size: usize) error{NoMem}!void {
        self.in_progress.close() catch unreachable;
        self.in_progress.initSize(size) catch {
            self.in_progress.init();
            return error.NoMem;
        };
    }

    // v1: [size : u8 | 0xff size : u64] [flags] body, size counting flags.

    fn v1OneByteSizeReady(self: *Decoder) err.Error!bool {
        if (self.tmp[0] == std.math.maxInt(u8)) {
            self.nextStep(.tmp, 8, .eight_byte_size_ready);
            return false;
        }
        // The size includes the flags byte, so 0 is malformed.
        if (self.tmp[0] == 0) return error.Proto;
        if (self.exceedsMax(self.tmp[0] - 1)) return error.MsgSize;

        try self.initBody(self.tmp[0] - 1);
        self.nextStep(.tmp, 1, .flags_ready);
        return false;
    }

    fn v1EightByteSizeReady(self: *Decoder) err.Error!bool {
        const payload_length = std.mem.readInt(u64, &self.tmp, .big);
        if (payload_length == 0) return error.Proto;
        if (self.exceedsMax(payload_length - 1)) return error.MsgSize;
        const msg_size = std.math.cast(usize, payload_length - 1) orelse return error.MsgSize;

        try self.initBody(msg_size);
        self.nextStep(.tmp, 1, .flags_ready);
        return false;
    }

    fn v1FlagsReady(self: *Decoder) err.Error!bool {
        self.in_progress.setFlags(self.tmp[0] & Flags.more);
        self.nextStep(.body, self.in_progress.size(), .message_ready);
        return false;
    }

    // v2: [flags] [size : u8 | size : u64] body.

    fn v2FlagsReady(self: *Decoder) err.Error!bool {
        self.msg_flags = 0;
        if (self.tmp[0] & proto.more_flag != 0) self.msg_flags |= Flags.more;
        if (self.tmp[0] & proto.command_flag != 0) self.msg_flags |= Flags.command;

        if (self.tmp[0] & proto.large_flag != 0) {
            self.nextStep(.tmp, 8, .eight_byte_size_ready);
        } else {
            self.nextStep(.tmp, 1, .one_byte_size_ready);
        }
        return false;
    }

    fn v2SizeReady(self: *Decoder, msg_size: u64, read_pos: [*]const u8) err.Error!bool {
        if (self.exceedsMax(msg_size)) return error.MsgSize;
        const size = std.math.cast(usize, msg_size) orelse return error.MsgSize;

        self.in_progress.close() catch unreachable;

        // Zero-copy only if the whole body fits in what is left of the
        // shared block after the header; it is read there in place.
        const a = &self.bufs.shared;
        const room = if (self.zero_copy) a.remainingFrom(read_pos) else null;
        if (room == null or size > room.?) {
            self.in_progress.initSize(size) catch {
                self.in_progress.init();
                return error.NoMem;
            };
        } else {
            // Bodies up to max_vsm_size are copied inline by initFrom.
            self.in_progress.initFrom(@constCast(read_pos), size, SharedAllocator.callDecRef, a.buffer(), a.provideContent()) catch {
                self.in_progress.init();
                return error.NoMem;
            };
            if (self.in_progress.isZcmsg()) {
                a.advanceContent();
                a.incRef();
            }
        }

        self.in_progress.setFlags(self.msg_flags);
        self.nextStep(.body, self.in_progress.size(), .message_ready);
        return false;
    }

    // raw: every read is one message.

    fn rawDecode(self: *Decoder, data: []const u8, bytes_used: *usize) err.Error!bool {
        // libzmq overwrites the message (the engine always took it); close
        // it so one left behind is not leaked.
        self.in_progress.close() catch unreachable;
        const a = &self.bufs.shared;
        // Only data read into our block can be referenced in place.
        const room = if (data.len > 0) a.remainingFrom(data.ptr) else null;
        if (room != null and data.len <= room.?) {
            self.in_progress.initFrom(@constCast(data.ptr), data.len, SharedAllocator.callDecRef, a.buffer(), a.provideContent()) catch {
                self.in_progress.init();
                return error.NoMem;
            };
            if (self.in_progress.isZcmsg()) {
                // The message takes over the decoder's reference: the next
                // getBuffer starts a new block.
                a.advanceContent();
                _ = a.release();
            }
        } else {
            self.in_progress.initBuffer(data) catch {
                self.in_progress.init();
                return error.NoMem;
            };
        }
        bytes_used.* = data.len;
        return true;
    }
};

test {
    _ = @import("decoder_allocators.zig");
    _ = @import("codec_test.zig");
}
