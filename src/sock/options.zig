// SPDX-License-Identifier: MPL-2.0
//! Socket options shared by all socket types (libzmq's options_t).
//! Socket-type specific options are handled by each socket's `xsetsockopt`.
//!
//! TODO(phase 3): remaining options (TCP keepalive, security mechanisms,
//! heartbeats, reconnect stop, ...).

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");

pub const Options = struct {
    sndhwm: i32 = 1000,
    rcvhwm: i32 = 1000,
    affinity: u64 = 0,
    routing_id: [255]u8 = undefined,
    routing_id_size: u8 = 0,
    /// Read by other threads (owner termination), hence atomic.
    linger: std.atomic.Value(i32) = .init(-1),
    sndtimeo: i32 = -1,
    rcvtimeo: i32 = -1,
    reconnect_ivl: i32 = 100,
    reconnect_ivl_max: i32 = 0,
    backlog: i32 = 100,
    maxmsgsize: i64 = -1,
    sndbuf: i32 = -1,
    rcvbuf: i32 = -1,
    immediate: i32 = 0,
    ipv6: bool = false,
    type: i32 = -1,
    /// Peers send their routing id as the first message on a pipe.
    recv_routing_id: bool = false,
    raw_socket: bool = false,
    conflate: bool = false,
    /// The socket has bound or connected at least once.
    connected: bool = false,
    socket_id: i32 = 0,
    zero_copy: bool = true,
    /// SUB filters incoming messages by subscription; XSUB doesn't.
    filter: bool = false,
    invert_matching: bool = false,

    pub fn routingId(self: *const Options) []const u8 {
        return self.routing_id[0..self.routing_id_size];
    }

    /// ZMQ_CONFLATE only applies to these socket types.
    pub fn effectiveConflate(self: *const Options) bool {
        return self.conflate and switch (self.type) {
            c.ZMQ_DEALER, c.ZMQ_PULL, c.ZMQ_PUSH, c.ZMQ_PUB, c.ZMQ_SUB => true,
            else => false,
        };
    }

    pub fn setsockopt(self: *Options, option: c_int, optval: []const u8) err.Error!void {
        const int: ?i32 = if (optval.len == @sizeOf(c_int)) std.mem.bytesToValue(c_int, optval[0..@sizeOf(c_int)]) else null;

        switch (option) {
            c.ZMQ_SNDHWM => self.sndhwm = try nonNegative(int),
            c.ZMQ_RCVHWM => self.rcvhwm = try nonNegative(int),
            c.ZMQ_AFFINITY => {
                if (optval.len != @sizeOf(u64)) return error.Inval;
                self.affinity = std.mem.bytesToValue(u64, optval[0..8]);
            },
            c.ZMQ_ROUTING_ID => {
                if (optval.len == 0 or optval.len > 255) return error.Inval;
                @memcpy(self.routing_id[0..optval.len], optval);
                self.routing_id_size = @intCast(optval.len);
            },
            c.ZMQ_LINGER => self.linger.store(try atLeastMinusOne(int), .release),
            c.ZMQ_SNDTIMEO => self.sndtimeo = try atLeastMinusOne(int),
            c.ZMQ_RCVTIMEO => self.rcvtimeo = try atLeastMinusOne(int),
            c.ZMQ_RECONNECT_IVL => self.reconnect_ivl = try atLeastMinusOne(int),
            c.ZMQ_RECONNECT_IVL_MAX => self.reconnect_ivl_max = try nonNegative(int),
            c.ZMQ_BACKLOG => self.backlog = try nonNegative(int),
            c.ZMQ_MAXMSGSIZE => {
                if (optval.len != @sizeOf(i64)) return error.Inval;
                self.maxmsgsize = std.mem.bytesToValue(i64, optval[0..8]);
            },
            c.ZMQ_SNDBUF => self.sndbuf = try atLeastMinusOne(int),
            c.ZMQ_RCVBUF => self.rcvbuf = try atLeastMinusOne(int),
            c.ZMQ_IMMEDIATE => self.immediate = try boolInt(int),
            c.ZMQ_IPV6 => self.ipv6 = try boolInt(int) != 0,
            c.ZMQ_CONFLATE => self.conflate = try boolInt(int) != 0,
            c.ZMQ_INVERT_MATCHING => self.invert_matching = (int orelse return error.Inval) != 0,
            else => return error.Inval,
        }
    }

    pub fn getsockopt(self: *const Options, option: c_int, optval: []u8, optvallen: *usize) err.Error!void {
        switch (option) {
            c.ZMQ_SNDHWM => return putInt(optval, optvallen, self.sndhwm),
            c.ZMQ_RCVHWM => return putInt(optval, optvallen, self.rcvhwm),
            c.ZMQ_AFFINITY => return putExact(u64, optval, optvallen, self.affinity),
            c.ZMQ_ROUTING_ID => return putBytes(optval, optvallen, self.routingId()),
            c.ZMQ_LINGER => return putInt(optval, optvallen, self.linger.load(.acquire)),
            c.ZMQ_SNDTIMEO => return putInt(optval, optvallen, self.sndtimeo),
            c.ZMQ_RCVTIMEO => return putInt(optval, optvallen, self.rcvtimeo),
            c.ZMQ_RECONNECT_IVL => return putInt(optval, optvallen, self.reconnect_ivl),
            c.ZMQ_RECONNECT_IVL_MAX => return putInt(optval, optvallen, self.reconnect_ivl_max),
            c.ZMQ_BACKLOG => return putInt(optval, optvallen, self.backlog),
            c.ZMQ_MAXMSGSIZE => return putExact(i64, optval, optvallen, self.maxmsgsize),
            c.ZMQ_SNDBUF => return putInt(optval, optvallen, self.sndbuf),
            c.ZMQ_RCVBUF => return putInt(optval, optvallen, self.rcvbuf),
            c.ZMQ_IMMEDIATE => return putInt(optval, optvallen, self.immediate),
            c.ZMQ_IPV6 => return putInt(optval, optvallen, @intFromBool(self.ipv6)),
            c.ZMQ_CONFLATE => return putInt(optval, optvallen, @intFromBool(self.conflate)),
            c.ZMQ_TYPE => return putInt(optval, optvallen, self.type),
            c.ZMQ_INVERT_MATCHING => return putInt(optval, optvallen, @intFromBool(self.invert_matching)),
            else => return error.Inval,
        }
    }
};

fn nonNegative(v: ?i32) err.Error!i32 {
    const x = v orelse return error.Inval;
    if (x < 0) return error.Inval;
    return x;
}

fn atLeastMinusOne(v: ?i32) err.Error!i32 {
    const x = v orelse return error.Inval;
    if (x < -1) return error.Inval;
    return x;
}

fn boolInt(v: ?i32) err.Error!i32 {
    const x = v orelse return error.Inval;
    if (x != 0 and x != 1) return error.Inval;
    return x;
}

/// Integer options require an exact `int`-sized buffer, as in libzmq.
pub fn putInt(optval: []u8, optvallen: *usize, value: i32) err.Error!void {
    return putExact(c_int, optval, optvallen, value);
}

pub fn putExact(comptime T: type, optval: []u8, optvallen: *usize, value: T) err.Error!void {
    if (optvallen.* != @sizeOf(T)) return error.Inval;
    @memcpy(optval[0..@sizeOf(T)], std.mem.asBytes(&value));
}

/// Socket-level values (libzmq's do_getsockopt<T>: ZMQ_RCVMORE, ZMQ_FD,
/// ZMQ_EVENTS, ...): any buffer at least `T`-sized; the rest is zeroed and
/// the length updated. Generic options use the exact-size `putInt`.
pub fn putValue(comptime T: type, optval: []u8, optvallen: *usize, value: T) err.Error!void {
    return putBytes(optval, optvallen, std.mem.asBytes(&value));
}

/// Binary/string options: buffer must be large enough; the rest is zeroed.
pub fn putBytes(optval: []u8, optvallen: *usize, value: []const u8) err.Error!void {
    if (optvallen.* < value.len) return error.Inval;
    @memcpy(optval[0..value.len], value);
    @memset(optval[value.len..optvallen.*], 0);
    optvallen.* = value.len;
}

/// NUL-terminated string option (the terminator is part of the length).
pub fn putString(optval: []u8, optvallen: *usize, value: []const u8) err.Error!void {
    if (optvallen.* < value.len + 1) return error.Inval;
    @memcpy(optval[0..value.len], value);
    @memset(optval[value.len..optvallen.*], 0);
    optvallen.* = value.len + 1;
}
