// SPDX-License-Identifier: MPL-2.0
//! ZMTP security mechanisms (libzmq's mechanism_t + mechanism_base_t).
//!
//! The engine owns one `Mechanism` per connection and drives the handshake
//! through it: `nextHandshakeCommand` produces commands to send,
//! `processHandshakeCommand` consumes the peer's, and `status` says when the
//! handshake is over. Mechanisms read socket options from a `Config` copy and
//! reach the session/socket (ZAP pipe, monitor events) through a `Host`.
//!
//! `Base` holds what every mechanism shares: the ZMTP property encoding
//! (READY/INITIATE metadata), parsing of peer metadata with the Socket-Type
//! compatibility check, peer routing id, ZAP user id and the property sets the
//! engine turns into the `Metadata` attached to received messages.
//!
//! Property wire format (ZMTP 3.0, RFC 23):
//!   name-length (1 byte) | name | value-length (4 bytes, big-endian) | value

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const msg_mod = @import("../core/msg.zig");
const Msg = msg_mod.Msg;
const Flags = msg_mod.Flags;
const Metadata = @import("../core/metadata.zig");
pub const NullMechanism = @import("null_mechanism.zig").NullMechanism;
const plain = @import("plain_mechanism.zig");
pub const PlainClient = plain.PlainClient;
pub const PlainServer = plain.PlainServer;
const curve = @import("curve_mechanism.zig");
pub const CurveClient = curve.CurveClient;
pub const CurveServer = curve.CurveServer;

pub const Property = Metadata.Property;

pub const Status = enum { handshaking, ready, @"error" };

/// Socket options the mechanisms read. The engine fills this from its copy
/// of the socket options; `Base.init` copies every slice, so the caller's
/// storage need not outlive the mechanism.
pub const Config = struct {
    /// ZMQ_TYPE of the local socket (c.ZMQ_REQ, ...).
    socket_type: c_int,
    /// ZMQ_ROUTING_ID; sent as "Identity" by REQ/DEALER/ROUTER and in ZAP requests.
    routing_id: []const u8 = "",
    /// The socket wants the peer's routing id (ROUTER, ...): take it from the
    /// peer's "Identity" property.
    recv_routing_id: bool = false,
    /// ZMQ_ZAP_DOMAIN; a non-empty domain makes NULL authenticate via ZAP.
    zap_domain: []const u8 = "",
    /// ZMQ_ZAP_ENFORCE_DOMAIN: fail the handshake when no ZAP handler exists.
    zap_enforce_domain: bool = false,
    /// ZMQ_PLAIN_SERVER / ZMQ_CURVE_SERVER (unused by NULL).
    as_server: bool = false,
    /// ZMQ_PLAIN_USERNAME / ZMQ_PLAIN_PASSWORD (PLAIN client; at most 255
    /// bytes each).
    plain_username: []const u8 = "",
    plain_password: []const u8 = "",
    /// ZMQ_CURVE_PUBLICKEY / SECRETKEY / SERVERKEY (binary).
    curve_public_key: [32]u8 = @splat(0),
    curve_secret_key: [32]u8 = @splat(0),
    curve_server_key: [32]u8 = @splat(0),
    /// ZMTP 3.0 peer: CURVE encrypts subscriptions in the old 0/1 form.
    downgrade_sub: bool = false,
    /// ZMQ_METADATA "X-..." application properties. Names must be at most
    /// 255 bytes. Like libzmq's std::map they are sent sorted by name, and
    /// for duplicate names the first one wins.
    app_metadata: []const Property = &.{},
};

/// What the session/socket provide to a mechanism (libzmq reaches these
/// through session_base_t and its socket). The host passes its own
/// endpoint pair with the monitor events.
pub const Host = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// Connects the session to the ZAP handler (inproc://zeromq.zap.01);
        /// succeeds if already connected, error.ConnRefused if no handler.
        zapConnect: *const fn (ptr: *anyopaque) err.Error!void,
        /// Writes one ZAP request frame. On success the host owns the content
        /// and leaves `m` empty (initialised); on error `m` is unchanged.
        writeZapMsg: *const fn (ptr: *anyopaque, m: *Msg) err.Error!void,
        /// Reads one ZAP reply frame into `m` (an empty message, overwritten
        /// without closing). error.Again if no frame is available yet; on
        /// error `m` is unchanged.
        readZapMsg: *const fn (ptr: *anyopaque, m: *Msg) err.Error!void,
        /// The peer's address as sent in ZAP requests (e.g. "127.0.0.1").
        peerAddress: *const fn (ptr: *anyopaque) []const u8,
        /// ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL with an errno value.
        eventHandshakeFailedNoDetail: *const fn (ptr: *anyopaque, errno: c_int) void,
        /// ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL with a ZMQ_PROTOCOL_ERROR_* code.
        eventHandshakeFailedProtocol: *const fn (ptr: *anyopaque, code: c_int) void,
        /// ZMQ_EVENT_HANDSHAKE_FAILED_AUTH with a ZAP status code (300/400/500).
        eventHandshakeFailedAuth: *const fn (ptr: *anyopaque, status_code: c_int) void,
    };

    pub fn zapConnect(self: Host) err.Error!void {
        return self.vtable.zapConnect(self.ptr);
    }
    pub fn writeZapMsg(self: Host, m: *Msg) err.Error!void {
        return self.vtable.writeZapMsg(self.ptr, m);
    }
    pub fn readZapMsg(self: Host, m: *Msg) err.Error!void {
        return self.vtable.readZapMsg(self.ptr, m);
    }
    pub fn peerAddress(self: Host) []const u8 {
        return self.vtable.peerAddress(self.ptr);
    }
    pub fn eventHandshakeFailedNoDetail(self: Host, errno: c_int) void {
        self.vtable.eventHandshakeFailedNoDetail(self.ptr, errno);
    }
    pub fn eventHandshakeFailedProtocol(self: Host, code: c_int) void {
        self.vtable.eventHandshakeFailedProtocol(self.ptr, code);
    }
    pub fn eventHandshakeFailedAuth(self: Host, status_code: c_int) void {
        self.vtable.eventHandshakeFailedAuth(self.ptr, status_code);
    }
};

/// Mechanism kinds: the engine picks one from the negotiated mechanism
/// name and ZMQ_*_SERVER.
pub const Kind = enum { null, plain_client, plain_server, curve_client, curve_server };

/// The engine-facing mechanism. Each variant embeds a `Base` named `base`
/// and implements the handshake methods dispatched below.
pub const Mechanism = struct {
    variant: Variant,

    pub const Variant = union(Kind) {
        null: NullMechanism,
        plain_client: PlainClient,
        plain_server: PlainServer,
        curve_client: CurveClient,
        curve_server: CurveServer,
    };

    pub fn init(allocator: std.mem.Allocator, kind: Kind, config: Config, host: Host) err.Error!Mechanism {
        return switch (kind) {
            .null => .{ .variant = .{ .null = try NullMechanism.init(allocator, config, host) } },
            .plain_client => .{ .variant = .{ .plain_client = try PlainClient.init(allocator, config, host) } },
            .plain_server => .{ .variant = .{ .plain_server = try PlainServer.init(allocator, config, host) } },
            .curve_client => .{ .variant = .{ .curve_client = try CurveClient.init(allocator, config, host) } },
            .curve_server => .{ .variant = .{ .curve_server = try CurveServer.init(allocator, config, host) } },
        };
    }

    pub fn deinit(self: *Mechanism) void {
        switch (self.variant) {
            inline else => |*v| v.deinit(),
        }
    }

    /// Prepares the next command to send. `m` must be closed or empty; on
    /// success it holds the command body (the engine sets Flags.command).
    /// error.Again: nothing to send now (waiting for the peer or ZAP).
    pub fn nextHandshakeCommand(self: *Mechanism, m: *Msg) err.Error!void {
        switch (self.variant) {
            inline else => |*v| return v.nextHandshakeCommand(m),
        }
    }

    /// Consumes a command from the peer. On success `m` is closed and
    /// re-initialised empty; on error it is left for the engine to close.
    pub fn processHandshakeCommand(self: *Mechanism, m: *Msg) err.Error!void {
        switch (self.variant) {
            inline else => |*v| return v.processHandshakeCommand(m),
        }
    }

    /// Encrypts an outgoing message after the handshake (CURVE; a no-op
    /// for NULL and PLAIN).
    pub fn encode(self: *Mechanism, m: *Msg) err.Error!void {
        switch (self.variant) {
            inline else => |*v| return v.encode(m),
        }
    }

    /// Decrypts an incoming message after the handshake (CURVE; a no-op
    /// for NULL and PLAIN).
    pub fn decode(self: *Mechanism, m: *Msg) err.Error!void {
        switch (self.variant) {
            inline else => |*v| return v.decode(m),
        }
    }

    /// The session signals that the ZAP handler replied.
    pub fn zapMsgAvailable(self: *Mechanism) err.Error!void {
        switch (self.variant) {
            inline else => |*v| return v.zapMsgAvailable(),
        }
    }

    pub fn status(self: *const Mechanism) Status {
        switch (self.variant) {
            inline else => |*v| return v.status(),
        }
    }

    pub fn base(self: *Mechanism) *Base {
        switch (self.variant) {
            inline else => |*v| return &v.base,
        }
    }

    pub fn baseConst(self: *const Mechanism) *const Base {
        switch (self.variant) {
            inline else => |*v| return &v.base,
        }
    }

    /// Initialises `m` with the peer's routing id, flagged Flags.routing_id.
    pub fn peerRoutingId(self: *const Mechanism, m: *Msg) err.Error!void {
        return self.baseConst().peerRoutingId(m);
    }

    pub fn setPeerRoutingId(self: *Mechanism, id: []const u8) err.Error!void {
        return self.base().setPeerRoutingId(id);
    }

    /// User id from the ZAP reply ("" without ZAP); the engine sends it to
    /// the socket as a credential message.
    pub fn getUserId(self: *const Mechanism) []const u8 {
        return self.baseConst().user_id;
    }

    pub fn zmtpProperties(self: *const Mechanism) []const Property {
        return self.baseConst().zmtp_properties.items;
    }

    pub fn zapProperties(self: *const Mechanism) []const Property {
        return self.baseConst().zap_properties.items;
    }

    /// Peer metadata for received messages; see `Base.buildMetadata`.
    pub fn buildMetadata(self: *const Mechanism, extra: []const Property) err.Error!?*Metadata {
        return self.baseConst().buildMetadata(extra);
    }
};

pub const error_command_name = "\x05ERROR";

pub const property_socket_type = "Socket-Type";
pub const property_identity = "Identity";
pub const property_user_id = "User-Id";

const name_len_size = 1;
const value_len_size = 4;

/// State and helpers shared by all mechanisms.
pub const Base = struct {
    allocator: std.mem.Allocator,
    /// Owns the config copy and every received property and blob; they are
    /// small and only grow during the handshake, so one arena frees them all.
    arena: std.heap.ArenaAllocator,
    config: Config,
    host: Host,
    /// Properties received from the ZMTP peer (READY/INITIATE metadata).
    zmtp_properties: std.ArrayList(Property) = .empty,
    /// Properties received from the ZAP handler, plus "User-Id".
    zap_properties: std.ArrayList(Property) = .empty,
    peer_routing_id: []const u8 = "",
    user_id: []const u8 = "",

    pub fn init(allocator: std.mem.Allocator, config: Config, host: Host) err.Error!Base {
        var arena: std.heap.ArenaAllocator = .init(allocator);
        errdefer arena.deinit();
        const a = arena.allocator();

        var cfg = config;
        cfg.routing_id = a.dupe(u8, config.routing_id) catch return error.NoMem;
        cfg.zap_domain = a.dupe(u8, config.zap_domain) catch return error.NoMem;
        cfg.plain_username = a.dupe(u8, config.plain_username) catch return error.NoMem;
        cfg.plain_password = a.dupe(u8, config.plain_password) catch return error.NoMem;

        // std::map in libzmq: sorted by name, first insertion wins.
        var meta: std.ArrayList(Property) = .empty;
        for (config.app_metadata) |p| {
            std.debug.assert(p.name.len <= std.math.maxInt(u8));
            if (find(meta.items, p.name) != null) continue;
            meta.append(a, .{
                .name = a.dupe(u8, p.name) catch return error.NoMem,
                .value = a.dupe(u8, p.value) catch return error.NoMem,
            }) catch return error.NoMem;
        }
        std.mem.sort(Property, meta.items, {}, lessThanByName);
        cfg.app_metadata = meta.items;

        return .{ .allocator = allocator, .arena = arena, .config = cfg, .host = host };
    }

    pub fn deinit(self: *Base) void {
        std.crypto.secureZero(u8, &self.config.curve_secret_key);
        std.crypto.secureZero(u8, @constCast(self.config.plain_password));
        self.arena.deinit();
    }

    fn lessThanByName(_: void, x: Property, y: Property) bool {
        return std.mem.lessThan(u8, x.name, y.name);
    }

    fn find(props: []const Property, name: []const u8) ?usize {
        for (props, 0..) |p, i| {
            if (std.mem.eql(u8, p.name, name)) return i;
        }
        return null;
    }

    /// Adds a property unless one with that name exists (std::map::insert).
    fn insertProperty(self: *Base, list: *std.ArrayList(Property), name: []const u8, value: []const u8) err.Error!void {
        if (find(list.items, name) != null) return;
        const a = self.arena.allocator();
        list.append(a, .{
            .name = a.dupe(u8, name) catch return error.NoMem,
            .value = a.dupe(u8, value) catch return error.NoMem,
        }) catch return error.NoMem;
    }

    /// Emits a protocol-error monitor event and fails with EPROTO.
    pub fn protocolError(self: *const Base, code: c_int) err.Error {
        self.host.eventHandshakeFailedProtocol(code);
        return error.Proto;
    }

    /// ZAP is used when a ZAP domain is configured.
    pub fn zapRequired(self: *const Base) bool {
        return self.config.zap_domain.len > 0;
    }

    pub fn setPeerRoutingId(self: *Base, id: []const u8) err.Error!void {
        self.peer_routing_id = self.arena.allocator().dupe(u8, id) catch return error.NoMem;
    }

    pub fn peerRoutingId(self: *const Base, m: *Msg) err.Error!void {
        try m.initBuffer(self.peer_routing_id);
        m.setFlags(Flags.routing_id);
    }

    /// Records the ZAP user id, also exposed as the "User-Id" property.
    pub fn setUserId(self: *Base, id: []const u8) err.Error!void {
        self.user_id = self.arena.allocator().dupe(u8, id) catch return error.NoMem;
        try self.insertProperty(&self.zap_properties, property_user_id, id);
    }

    /// Socket-Type property value; the names are part of the wire protocol.
    pub fn socketTypeString(socket_type: c_int) []const u8 {
        return switch (socket_type) {
            c.ZMQ_PAIR => "PAIR",
            c.ZMQ_PUB => "PUB",
            c.ZMQ_SUB => "SUB",
            c.ZMQ_REQ => "REQ",
            c.ZMQ_REP => "REP",
            c.ZMQ_DEALER => "DEALER",
            c.ZMQ_ROUTER => "ROUTER",
            c.ZMQ_PULL => "PULL",
            c.ZMQ_PUSH => "PUSH",
            c.ZMQ_XPUB => "XPUB",
            c.ZMQ_XSUB => "XSUB",
            c.ZMQ_STREAM => "STREAM",
            c.ZMQ_SERVER => "SERVER",
            c.ZMQ_CLIENT => "CLIENT",
            c.ZMQ_RADIO => "RADIO",
            c.ZMQ_DISH => "DISH",
            c.ZMQ_GATHER => "GATHER",
            c.ZMQ_SCATTER => "SCATTER",
            c.ZMQ_DGRAM => "DGRAM",
            c.ZMQ_PEER => "PEER",
            c.ZMQ_CHANNEL => "CHANNEL",
            else => unreachable, // options only hold valid socket types
        };
    }

    /// True if a local socket of `socket_type` may talk to a peer whose
    /// Socket-Type property is `peer_type` (libzmq's check_socket_type).
    pub fn socketTypesCompatible(socket_type: c_int, peer_type: []const u8) bool {
        const allowed: []const []const u8 = switch (socket_type) {
            c.ZMQ_REQ => &.{ "REP", "ROUTER" },
            c.ZMQ_REP => &.{ "REQ", "DEALER" },
            c.ZMQ_DEALER => &.{ "REP", "DEALER", "ROUTER" },
            c.ZMQ_ROUTER => &.{ "REQ", "DEALER", "ROUTER" },
            c.ZMQ_PUSH => &.{"PULL"},
            c.ZMQ_PULL => &.{"PUSH"},
            c.ZMQ_PUB => &.{ "SUB", "XSUB" },
            c.ZMQ_SUB => &.{ "PUB", "XPUB" },
            c.ZMQ_XPUB => &.{ "SUB", "XSUB" },
            c.ZMQ_XSUB => &.{ "PUB", "XPUB" },
            c.ZMQ_PAIR => &.{"PAIR"},
            c.ZMQ_SERVER => &.{"CLIENT"},
            c.ZMQ_CLIENT => &.{"SERVER"},
            c.ZMQ_RADIO => &.{"DISH"},
            c.ZMQ_DISH => &.{"RADIO"},
            c.ZMQ_GATHER => &.{"SCATTER"},
            c.ZMQ_SCATTER => &.{"GATHER"},
            c.ZMQ_DGRAM => &.{"DGRAM"},
            c.ZMQ_PEER => &.{"PEER"},
            c.ZMQ_CHANNEL => &.{"CHANNEL"},
            else => &.{},
        };
        for (allowed) |name| {
            if (std.mem.eql(u8, name, peer_type)) return true;
        }
        return false;
    }

    pub fn propertyLen(name: []const u8, value_len: usize) usize {
        return name_len_size + name.len + value_len_size + value_len;
    }

    /// Writes one property at the start of `buf`; returns the bytes written.
    pub fn addProperty(buf: []u8, name: []const u8, value: []const u8) usize {
        std.debug.assert(name.len <= std.math.maxInt(u8));
        std.debug.assert(value.len <= 0x7FFFFFFF);
        const total = propertyLen(name, value.len);
        std.debug.assert(total <= buf.len);
        buf[0] = @intCast(name.len);
        @memcpy(buf[name_len_size..][0..name.len], name);
        const v = buf[name_len_size + name.len ..];
        std.mem.writeInt(u32, v[0..value_len_size], @intCast(value.len), .big);
        @memcpy(v[value_len_size..][0..value.len], value);
        return total;
    }

    /// Only these socket types announce their routing id to the peer.
    fn sendsIdentity(socket_type: c_int) bool {
        return socket_type == c.ZMQ_REQ or socket_type == c.ZMQ_DEALER or socket_type == c.ZMQ_ROUTER;
    }

    /// Size of Socket-Type + Identity + app metadata properties.
    pub fn basicPropertiesLen(self: *const Base) usize {
        var len = propertyLen(property_socket_type, socketTypeString(self.config.socket_type).len);
        if (sendsIdentity(self.config.socket_type))
            len += propertyLen(property_identity, self.config.routing_id.len);
        for (self.config.app_metadata) |p| len += propertyLen(p.name, p.value.len);
        return len;
    }

    /// Writes the basic properties into `buf`; returns the bytes written.
    pub fn addBasicProperties(self: *const Base, buf: []u8) usize {
        var n = addProperty(buf, property_socket_type, socketTypeString(self.config.socket_type));
        if (sendsIdentity(self.config.socket_type))
            n += addProperty(buf[n..], property_identity, self.config.routing_id);
        for (self.config.app_metadata) |p| n += addProperty(buf[n..], p.name, p.value);
        return n;
    }

    /// Initialises `m` with `prefix` (e.g. "\x05READY") followed by the basic
    /// properties.
    pub fn makeCommandWithBasicProperties(self: *const Base, m: *Msg, prefix: []const u8) err.Error!void {
        try m.initSize(prefix.len + self.basicPropertiesLen());
        const buf = m.slice();
        @memcpy(buf[0..prefix.len], prefix);
        const n = self.addBasicProperties(buf[prefix.len..]);
        std.debug.assert(prefix.len + n == buf.len);
    }

    /// Parses peer metadata into the ZMTP (or, with `zap`, the ZAP) property
    /// set. "Identity" becomes the peer routing id when the socket wants it;
    /// "Socket-Type" must be compatible with ours (error.Inval otherwise).
    /// Truncated input is error.Proto. Neither emits a monitor event: the
    /// caller decides which protocol error code applies.
    pub fn parseMetadata(self: *Base, bytes: []const u8, zap: bool) err.Error!void {
        var rest = bytes;
        // Like libzmq, a lone trailing byte is not a property but an error.
        while (rest.len > 1) {
            const name_length: usize = rest[0];
            rest = rest[name_len_size..];
            if (rest.len < name_length) break;
            const name = rest[0..name_length];
            rest = rest[name_length..];
            if (rest.len < value_len_size) break;
            const value_length: usize = std.mem.readInt(u32, rest[0..value_len_size], .big);
            rest = rest[value_len_size..];
            if (rest.len < value_length) break;
            const value = rest[0..value_length];
            rest = rest[value_length..];

            if (std.mem.eql(u8, name, property_identity) and self.config.recv_routing_id) {
                try self.setPeerRoutingId(value);
            } else if (std.mem.eql(u8, name, property_socket_type)) {
                if (!socketTypesCompatible(self.config.socket_type, value)) return error.Inval;
            }
            try self.insertProperty(if (zap) &self.zap_properties else &self.zmtp_properties, name, value);
        }
        if (rest.len > 0) return error.Proto;
    }

    /// Rejects commands too short to hold their own name.
    pub fn checkBasicCommandStructure(self: *const Base, m: *Msg) err.Error!void {
        const data = m.slice();
        if (data.len <= 1 or data.len <= data[0])
            return self.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_UNSPECIFIED);
    }

    /// An ERROR command whose reason is a ZAP status code ("300", "400",
    /// "500") reports an authentication failure; other reasons are ignored.
    pub fn handleErrorReason(self: *const Base, reason: []const u8) void {
        if (reason.len == 3 and reason[1] == '0' and reason[2] == '0' and
            reason[0] >= '3' and reason[0] <= '5')
        {
            self.host.eventHandshakeFailedAuth(@as(c_int, reason[0] - '0') * 100);
        }
    }

    /// ERROR command: a `prefix_len`-byte name ("\x05ERROR", or PLAIN's
    /// "^RROR"), reason length (1 byte), reason. A truncated one is a
    /// protocol error; the reason is reported through `handleErrorReason`.
    pub fn processErrorCommand(self: *const Base, data: []const u8, prefix_len: usize) err.Error!void {
        const fixed_prefix_size = prefix_len + 1;
        if (data.len < fixed_prefix_size)
            return self.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR);
        const reason_len: usize = data[prefix_len];
        if (reason_len > data.len - fixed_prefix_size)
            return self.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR);
        self.handleErrorReason(data[fixed_prefix_size..][0..reason_len]);
    }

    /// Peer metadata attached to received messages: `extra` (the engine's
    /// own properties, e.g. "Peer-Address"), then ZAP, then ZMTP properties;
    /// the first occurrence of a name wins, as with libzmq's map inserts.
    /// Null if there are no properties at all. The caller owns the reference.
    pub fn buildMetadata(self: *const Base, extra: []const Property) err.Error!?*Metadata {
        var props: std.ArrayList(Property) = .empty;
        defer props.deinit(self.allocator);
        for ([_][]const Property{ extra, self.zap_properties.items, self.zmtp_properties.items }) |group| {
            for (group) |p| {
                if (find(props.items, p.name) != null) continue;
                props.append(self.allocator, p) catch return error.NoMem;
            }
        }
        if (props.items.len == 0) return null;
        return try Metadata.create(self.allocator, props.items);
    }
};

const testing = std.testing;
const MockHost = @import("testing.zig").MockHost;

test "basic properties layout" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var b: Base = try .init(testing.allocator, .{
        .socket_type = c.ZMQ_DEALER,
        .routing_id = "id",
        .app_metadata = &.{ .{ .name = "X-b", .value = "2" }, .{ .name = "X-a", .value = "1" }, .{ .name = "X-b", .value = "dup" } },
    }, host.host());
    defer b.deinit();

    var m: Msg = undefined;
    try b.makeCommandWithBasicProperties(&m, "\x05READY");
    defer m.close() catch unreachable;
    const expected = "\x05READY" ++
        "\x0bSocket-Type\x00\x00\x00\x06DEALER" ++
        "\x08Identity\x00\x00\x00\x02id" ++
        "\x03X-a\x00\x00\x00\x011" ++
        "\x03X-b\x00\x00\x00\x012";
    try testing.expectEqualSlices(u8, expected, m.slice());
}

test "pub sends no identity" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var b: Base = try .init(testing.allocator, .{ .socket_type = c.ZMQ_PUB, .routing_id = "id" }, host.host());
    defer b.deinit();
    var buf: [64]u8 = undefined;
    const n = b.addBasicProperties(&buf);
    try testing.expectEqualSlices(u8, "\x0bSocket-Type\x00\x00\x00\x03PUB", buf[0..n]);
}

test "socket type compatibility table" {
    try testing.expect(Base.socketTypesCompatible(c.ZMQ_REQ, "ROUTER"));
    try testing.expect(Base.socketTypesCompatible(c.ZMQ_DEALER, "DEALER"));
    try testing.expect(Base.socketTypesCompatible(c.ZMQ_XSUB, "XPUB"));
    try testing.expect(Base.socketTypesCompatible(c.ZMQ_CLIENT, "SERVER"));
    try testing.expect(!Base.socketTypesCompatible(c.ZMQ_PUB, "REQ"));
    try testing.expect(!Base.socketTypesCompatible(c.ZMQ_REQ, "REQ"));
    try testing.expect(!Base.socketTypesCompatible(c.ZMQ_PAIR, "PAIRS"));
    try testing.expect(!Base.socketTypesCompatible(c.ZMQ_STREAM, "STREAM"));
}

test "parse metadata" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var b: Base = try .init(testing.allocator, .{ .socket_type = c.ZMQ_ROUTER, .recv_routing_id = true }, host.host());
    defer b.deinit();

    try b.parseMetadata("\x0bSocket-Type\x00\x00\x00\x03REQ" ++ "\x08Identity\x00\x00\x00\x03abc" ++
        "\x03X-a\x00\x00\x00\x011" ++ "\x03X-a\x00\x00\x00\x012" ++ "\x05Empty\x00\x00\x00\x00", false);
    try testing.expectEqualStrings("abc", b.peer_routing_id);
    try testing.expectEqual(@as(usize, 4), b.zmtp_properties.items.len);
    try testing.expectEqualStrings("1", b.zmtp_properties.items[2].value);
    try testing.expectEqual(@as(usize, 0), b.zap_properties.items.len);

    // Truncated name, value length and value; a lone trailing byte.
    try testing.expectError(error.Proto, b.parseMetadata("\x0bSocket", false));
    try testing.expectError(error.Proto, b.parseMetadata("\x03X-a\x00\x00", false));
    try testing.expectError(error.Proto, b.parseMetadata("\x03X-a\x00\x00\x00\x05ab", false));
    try testing.expectError(error.Proto, b.parseMetadata("\x03X-a\x00\x00\x00\x00\x07", false));
    try testing.expectError(error.Inval, b.parseMetadata("\x0bSocket-Type\x00\x00\x00\x03PUB", false));
    try b.parseMetadata("", false);
    try testing.expectEqual(@as(usize, 0), host.protocol_events.items.len);
}

test "error reason and command structure" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var b: Base = try .init(testing.allocator, .{ .socket_type = c.ZMQ_REQ }, host.host());
    defer b.deinit();

    b.handleErrorReason("400");
    b.handleErrorReason("200");
    b.handleErrorReason("600");
    b.handleErrorReason("Bad things");
    try testing.expectEqualSlices(c_int, &.{400}, host.auth_events.items);

    var m: Msg = undefined;
    try m.initBuffer("\x05HELLO");
    defer m.close() catch unreachable;
    try b.checkBasicCommandStructure(&m);
    m.shrink(5);
    try testing.expectError(error.Proto, b.checkBasicCommandStructure(&m));
    try testing.expectEqualSlices(c_int, &.{c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_UNSPECIFIED}, host.protocol_events.items);
}

test "build metadata precedence" {
    var host: MockHost = .init(testing.allocator);
    defer host.deinit();
    var b: Base = try .init(testing.allocator, .{ .socket_type = c.ZMQ_DEALER }, host.host());
    defer b.deinit();

    try testing.expect(try b.buildMetadata(&.{}) == null);
    try b.parseMetadata("\x0bSocket-Type\x00\x00\x00\x06DEALER" ++ "\x07User-Id\x00\x00\x00\x04peer", false);
    try b.setUserId("zap-user");
    const md = (try b.buildMetadata(&.{.{ .name = "Peer-Address", .value = "1.2.3.4" }})).?;
    defer md.release();
    try testing.expectEqualStrings("1.2.3.4", md.get("Peer-Address").?);
    try testing.expectEqualStrings("zap-user", md.get("User-Id").?);
    try testing.expectEqualStrings("DEALER", md.get("Socket-Type").?);
}

test {
    _ = NullMechanism;
    _ = plain;
    _ = curve;
    _ = @import("zap_client.zig");
}
