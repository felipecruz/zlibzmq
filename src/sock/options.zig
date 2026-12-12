// SPDX-License-Identifier: MPL-2.0
//! Socket options shared by all socket types (libzmq's options_t).
//! Socket-type specific options are handled by each socket's `xsetsockopt`.
//!
//! Options are copied by value into sessions, listeners and connecters when
//! they are created (as libzmq does), so string options live in fixed-size
//! buffers rather than on the heap.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const TcpAddressMask = @import("../net/tcp_address.zig").TcpAddressMask;
const z85 = @import("../core/z85.zig");

/// ZMQ_TCP_ACCEPT_FILTER entries kept (libzmq: unbounded). Options are
/// copied by value, so the list is a fixed array.
pub const max_accept_filters = 16;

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

    // --- transport (Phase 4) ---
    /// IP type-of-service / DSCP for TCP sockets.
    tos: i32 = 0,
    /// SO_PRIORITY (Linux).
    priority: i32 = 0,
    /// TCP connect timeout in ms (0 = OS default).
    connect_timeout: i32 = 0,
    /// TCP_USER_TIMEOUT in ms (Linux; 0 = OS default).
    tcp_maxrt: i32 = 0,
    /// ZMQ_RECONNECT_STOP_* flags.
    reconnect_stop: i32 = 0,
    /// -1 = leave the OS default.
    tcp_keepalive: i32 = -1,
    tcp_keepalive_cnt: i32 = -1,
    tcp_keepalive_idle: i32 = -1,
    tcp_keepalive_intvl: i32 = -1,
    /// PGM options: stored and reported like libzmq even though the
    /// PGM/EPGM transports are not built.
    rate: i32 = 100,
    recovery_ivl: i32 = 10000,
    multicast_hops: i32 = 1,
    multicast_maxtpdu: i32 = 1500,
    multicast_loop: bool = true,
    /// Security mechanism: ZMQ_NULL, ZMQ_PLAIN or ZMQ_CURVE.
    mechanism: i32 = c.ZMQ_NULL,
    as_server: bool = false,
    plain_username: [255]u8 = undefined,
    plain_username_size: u8 = 0,
    plain_password: [255]u8 = undefined,
    plain_password_size: u8 = 0,
    /// CURVE keys (binary); zero until set, as in libzmq.
    curve_public_key: [32]u8 = @splat(0),
    curve_secret_key: [32]u8 = @splat(0),
    curve_server_key: [32]u8 = @splat(0),
    /// Max time for the ZMTP handshake, in ms (0 = no limit).
    handshake_ivl: i32 = 30000,
    /// Heartbeat TTL sent in PINGs, in deciseconds.
    heartbeat_ttl: u16 = 0,
    heartbeat_interval: i32 = 0,
    /// -1 = same as heartbeat_interval.
    heartbeat_timeout: i32 = -1,
    /// Listen on this pre-made socket instead of creating one.
    use_fd: i32 = -1,
    zap_domain: [255]u8 = undefined,
    zap_domain_size: u8 = 0,
    zap_enforce_domain: bool = false,
    bound_device: [16]u8 = undefined,
    bound_device_size: u8 = 0,
    loopback_fastpath: bool = false,
    in_batch_size: i32 = 8192,
    out_batch_size: i32 = 8192,
    /// ZMQ_STREAM: deliver empty messages on connect/disconnect.
    raw_notify: bool = true,
    /// ZMQ_ROUTER_NOTIFY flags.
    router_notify: i32 = 0,
    /// ZMQ_TCP_ACCEPT_FILTER: peers allowed to connect (none = everyone).
    tcp_accept_filters: [max_accept_filters]TcpAddressMask = undefined,
    tcp_accept_filter_count: u8 = 0,

    pub fn zapDomain(self: *const Options) []const u8 {
        return self.zap_domain[0..self.zap_domain_size];
    }

    pub fn plainUsername(self: *const Options) []const u8 {
        return self.plain_username[0..self.plain_username_size];
    }

    pub fn plainPassword(self: *const Options) []const u8 {
        return self.plain_password[0..self.plain_password_size];
    }

    /// Zeroes the CURVE secret key and PLAIN password of a discarded copy.
    pub fn wipeSecrets(self: *Options) void {
        std.crypto.secureZero(u8, &self.curve_secret_key);
        std.crypto.secureZero(u8, &self.plain_password);
    }

    pub fn boundDevice(self: *const Options) []const u8 {
        return self.bound_device[0..self.bound_device_size];
    }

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
            c.ZMQ_TOS => self.tos = try nonNegative(int),
            c.ZMQ_PRIORITY => self.priority = try nonNegative(int),
            c.ZMQ_CONNECT_TIMEOUT => self.connect_timeout = try nonNegative(int),
            c.ZMQ_TCP_MAXRT => self.tcp_maxrt = try nonNegative(int),
            c.ZMQ_RECONNECT_STOP => self.reconnect_stop = int orelse return error.Inval,
            c.ZMQ_TCP_KEEPALIVE => {
                const v = int orelse return error.Inval;
                if (v < -1 or v > 1) return error.Inval;
                self.tcp_keepalive = v;
            },
            c.ZMQ_TCP_KEEPALIVE_CNT => self.tcp_keepalive_cnt = try atLeastMinusOne(int),
            c.ZMQ_TCP_KEEPALIVE_IDLE => self.tcp_keepalive_idle = try atLeastMinusOne(int),
            c.ZMQ_TCP_KEEPALIVE_INTVL => self.tcp_keepalive_intvl = try atLeastMinusOne(int),
            c.ZMQ_IPV4ONLY => self.ipv6 = try boolInt(int) == 0,
            c.ZMQ_RATE => self.rate = try positive(int),
            c.ZMQ_RECOVERY_IVL => self.recovery_ivl = try nonNegative(int),
            c.ZMQ_MULTICAST_HOPS => self.multicast_hops = try positive(int),
            c.ZMQ_MULTICAST_MAXTPDU => self.multicast_maxtpdu = try positive(int),
            c.ZMQ_MULTICAST_LOOP => self.multicast_loop = (int orelse return error.Inval) != 0,
            c.ZMQ_HANDSHAKE_IVL => self.handshake_ivl = try nonNegative(int),
            c.ZMQ_PLAIN_SERVER => {
                self.as_server = try boolInt(int) != 0;
                self.mechanism = if (self.as_server) c.ZMQ_PLAIN else c.ZMQ_NULL;
            },
            c.ZMQ_PLAIN_USERNAME => try self.setPlainCredential(optval, &self.plain_username, &self.plain_username_size),
            c.ZMQ_CURVE_SERVER => {
                self.as_server = try boolInt(int) != 0;
                self.mechanism = if (self.as_server) c.ZMQ_CURVE else c.ZMQ_NULL;
            },
            c.ZMQ_CURVE_PUBLICKEY => try self.setCurveKey(optval, &self.curve_public_key),
            c.ZMQ_CURVE_SECRETKEY => try self.setCurveKey(optval, &self.curve_secret_key),
            c.ZMQ_CURVE_SERVERKEY => {
                try self.setCurveKey(optval, &self.curve_server_key);
                self.as_server = false;
            },
            c.ZMQ_PLAIN_PASSWORD => try self.setPlainCredential(optval, &self.plain_password, &self.plain_password_size),
            c.ZMQ_HEARTBEAT_IVL => self.heartbeat_interval = try nonNegative(int),
            c.ZMQ_HEARTBEAT_TTL => {
                // Milliseconds in, deciseconds on the wire.
                const v = @divTrunc(int orelse return error.Inval, 100);
                if (v < 0 or v > std.math.maxInt(u16)) return error.Inval;
                self.heartbeat_ttl = @intCast(v);
            },
            c.ZMQ_HEARTBEAT_TIMEOUT => self.heartbeat_timeout = try nonNegative(int),
            c.ZMQ_USE_FD => self.use_fd = try atLeastMinusOne(int),
            c.ZMQ_ZAP_DOMAIN => {
                if (optval.len == 0 or optval.len > self.zap_domain.len) return error.Inval;
                @memcpy(self.zap_domain[0..optval.len], optval);
                self.zap_domain_size = @intCast(optval.len);
            },
            c.ZMQ_ZAP_ENFORCE_DOMAIN => self.zap_enforce_domain = (int orelse return error.Inval) != 0,
            c.ZMQ_BINDTODEVICE => {
                if (optval.len > self.bound_device.len) return error.Inval;
                @memcpy(self.bound_device[0..optval.len], optval);
                self.bound_device_size = @intCast(optval.len);
            },
            c.ZMQ_LOOPBACK_FASTPATH => self.loopback_fastpath = (int orelse return error.Inval) != 0,
            c.ZMQ_TCP_ACCEPT_FILTER => {
                if (optval.len == 0) {
                    self.tcp_accept_filter_count = 0;
                    return;
                }
                if (optval.len > 255) return error.Inval;
                if (self.tcp_accept_filter_count == max_accept_filters) return error.NoMem;
                var mask: TcpAddressMask = .{};
                try mask.resolve(optval, self.ipv6);
                self.tcp_accept_filters[self.tcp_accept_filter_count] = mask;
                self.tcp_accept_filter_count += 1;
            },
            c.ZMQ_IN_BATCH_SIZE => self.in_batch_size = try positive(int),
            c.ZMQ_OUT_BATCH_SIZE => self.out_batch_size = try positive(int),
            else => return error.Inval,
        }
    }

    /// ZMQ_PLAIN_USERNAME / ZMQ_PLAIN_PASSWORD: a value makes the socket a
    /// PLAIN client; an empty one (libzmq: NULL with length 0) goes back to
    /// NULL. The C API maps both NULL and a zero length to an empty slice.
    fn setPlainCredential(self: *Options, optval: []const u8, buf: *[255]u8, size: *u8) err.Error!void {
        if (optval.len == 0) {
            self.mechanism = c.ZMQ_NULL;
            return;
        }
        if (optval.len > buf.len) return error.Inval;
        @memcpy(buf[0..optval.len], optval);
        size.* = @intCast(optval.len);
        self.as_server = false;
        self.mechanism = c.ZMQ_PLAIN;
    }

    /// A CURVE key as 32 bytes, or Z85 text (40 characters, optionally
    /// NUL-terminated). Any key selects CURVE.
    fn setCurveKey(self: *Options, optval: []const u8, dest: *[32]u8) err.Error!void {
        switch (optval.len) {
            32 => dest.* = optval[0..32].*,
            40, 41 => {
                const text = if (optval.len == 41) std.mem.sliceTo(optval, 0) else optval;
                var key: [32]u8 = undefined;
                if (text.len != 40) return error.Inval;
                _ = z85.decode(&key, text) catch return error.Inval;
                dest.* = key;
            },
            else => return error.Inval,
        }
        self.mechanism = c.ZMQ_CURVE;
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
            c.ZMQ_TOS => return putInt(optval, optvallen, self.tos),
            c.ZMQ_PRIORITY => return putInt(optval, optvallen, self.priority),
            c.ZMQ_CONNECT_TIMEOUT => return putInt(optval, optvallen, self.connect_timeout),
            c.ZMQ_TCP_MAXRT => return putInt(optval, optvallen, self.tcp_maxrt),
            c.ZMQ_RECONNECT_STOP => return putInt(optval, optvallen, self.reconnect_stop),
            c.ZMQ_TCP_KEEPALIVE => return putInt(optval, optvallen, self.tcp_keepalive),
            c.ZMQ_TCP_KEEPALIVE_CNT => return putInt(optval, optvallen, self.tcp_keepalive_cnt),
            c.ZMQ_TCP_KEEPALIVE_IDLE => return putInt(optval, optvallen, self.tcp_keepalive_idle),
            c.ZMQ_TCP_KEEPALIVE_INTVL => return putInt(optval, optvallen, self.tcp_keepalive_intvl),
            c.ZMQ_IPV4ONLY => return putInt(optval, optvallen, @intFromBool(!self.ipv6)),
            c.ZMQ_RATE => return putInt(optval, optvallen, self.rate),
            c.ZMQ_RECOVERY_IVL => return putInt(optval, optvallen, self.recovery_ivl),
            c.ZMQ_MULTICAST_HOPS => return putInt(optval, optvallen, self.multicast_hops),
            c.ZMQ_MULTICAST_MAXTPDU => return putInt(optval, optvallen, self.multicast_maxtpdu),
            c.ZMQ_MULTICAST_LOOP => return putInt(optval, optvallen, @intFromBool(self.multicast_loop)),
            c.ZMQ_MECHANISM => return putInt(optval, optvallen, self.mechanism),
            c.ZMQ_PLAIN_SERVER => return putInt(optval, optvallen, @intFromBool(self.as_server and self.mechanism == c.ZMQ_PLAIN)),
            c.ZMQ_PLAIN_USERNAME => return putString(optval, optvallen, self.plainUsername()),
            c.ZMQ_CURVE_SERVER => return putInt(optval, optvallen, @intFromBool(self.as_server and self.mechanism == c.ZMQ_CURVE)),
            c.ZMQ_CURVE_PUBLICKEY => return putCurveKey(optval, optvallen, &self.curve_public_key),
            c.ZMQ_CURVE_SECRETKEY => return putCurveKey(optval, optvallen, &self.curve_secret_key),
            c.ZMQ_CURVE_SERVERKEY => return putCurveKey(optval, optvallen, &self.curve_server_key),
            c.ZMQ_PLAIN_PASSWORD => return putString(optval, optvallen, self.plainPassword()),
            c.ZMQ_HANDSHAKE_IVL => return putInt(optval, optvallen, self.handshake_ivl),
            c.ZMQ_HEARTBEAT_IVL => return putInt(optval, optvallen, self.heartbeat_interval),
            c.ZMQ_HEARTBEAT_TTL => return putInt(optval, optvallen, @as(i32, self.heartbeat_ttl) * 100),
            c.ZMQ_HEARTBEAT_TIMEOUT => return putInt(optval, optvallen, self.heartbeat_timeout),
            c.ZMQ_USE_FD => return putInt(optval, optvallen, self.use_fd),
            c.ZMQ_ZAP_DOMAIN => return putString(optval, optvallen, self.zapDomain()),
            c.ZMQ_ZAP_ENFORCE_DOMAIN => return putInt(optval, optvallen, @intFromBool(self.zap_enforce_domain)),
            c.ZMQ_BINDTODEVICE => return putString(optval, optvallen, self.boundDevice()),
            c.ZMQ_LOOPBACK_FASTPATH => return putInt(optval, optvallen, @intFromBool(self.loopback_fastpath)),
            c.ZMQ_IN_BATCH_SIZE => return putInt(optval, optvallen, self.in_batch_size),
            c.ZMQ_OUT_BATCH_SIZE => return putInt(optval, optvallen, self.out_batch_size),
            else => return error.Inval,
        }
    }
};

fn nonNegative(v: ?i32) err.Error!i32 {
    const x = v orelse return error.Inval;
    if (x < 0) return error.Inval;
    return x;
}

fn positive(v: ?i32) err.Error!i32 {
    const x = v orelse return error.Inval;
    if (x <= 0) return error.Inval;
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

/// CURVE keys: a 32-byte buffer gets the binary key, a 41-byte one the
/// NUL-terminated Z85 text; any other size is EINVAL.
fn putCurveKey(optval: []u8, optvallen: *usize, key: *const [32]u8) err.Error!void {
    switch (optvallen.*) {
        32 => @memcpy(optval[0..32], key),
        41 => {
            _ = z85.encode(optval[0..40], key) catch unreachable;
            optval[40] = 0;
        },
        else => return error.Inval,
    }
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
