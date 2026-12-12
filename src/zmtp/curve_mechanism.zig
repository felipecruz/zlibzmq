// SPDX-License-Identifier: MPL-2.0
//! The CURVE security mechanism (CurveZMQ, RFC 26; libzmq's curve_client_t,
//! curve_server_t and curve_mechanism_base_t): authenticated key exchange
//! with Curve25519 and every message encrypted with XSalsa20-Poly1305.
//!
//!   client (C, c; short-term C', c')        server (S, s; short-term S', s')
//!   HELLO C' + Box[64 zeros](C'->S)   --->
//!                                     <---  WELCOME Box[S' + cookie](S->C')
//!   INITIATE cookie + Box[C + vouch + metadata](C'->S')
//!                                     --->  (vouch = Box[C', S](C->S'); ZAP)
//!                                     <---  READY Box[metadata](S'->C')
//!   MESSAGE Box[flags + body](C'->S'), both ways, with increasing nonces
//!
//! The cookie (Box[C' + s'] under a key only the server knows) lets the
//! server forget the connection between WELCOME and INITIATE in the RFC; as
//! in libzmq it is still kept here, and only checked.
//!
//! The NaCl primitives come from Zig's std.crypto (crypto_box is
//! X25519 + HSalsa20 + XSalsa20-Poly1305); their sealed form, tag then
//! ciphertext, is what libzmq puts on the wire after stripping NaCl's
//! zero padding. Random bytes come from the OS (`core/random.zig`).

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const random = @import("../core/random.zig");
const msg_mod = @import("../core/msg.zig");
const Msg = msg_mod.Msg;
const Flags = msg_mod.Flags;
const mechanism = @import("mechanism.zig");
const Base = mechanism.Base;
const Config = mechanism.Config;
const Host = mechanism.Host;
const Status = mechanism.Status;
const zap_client = @import("zap_client.zig");
const CommonHandshake = zap_client.CommonHandshake;
const ZapClient = zap_client.ZapClient;

const Box = std.crypto.nacl.Box;
const SecretBox = std.crypto.nacl.SecretBox;
const X25519 = std.crypto.dh.X25519;

pub const key_size = 32;
pub const Key = [key_size]u8;
const tag_size = Box.tag_length;
const Nonce = [Box.nonce_length]u8;

const hello_prefix = "\x05HELLO";
const welcome_prefix = "\x07WELCOME";
const initiate_prefix = "\x08INITIATE";
const ready_prefix = "\x05READY";
const error_prefix = mechanism.error_command_name;
const message_prefix = "\x07MESSAGE";

const hello_size = 200;
const welcome_size = 168;
const cookie_size = 16 + 80; // nonce + Box[C' + s']
const initiate_min_size = 257; // 113 + Box[C + vouch] with no metadata

/// A crypto_box keypair: a random secret and its Curve25519 public key.
pub fn keypair() struct { public: Key, secret: Key } {
    var secret: Key = undefined;
    random.bytes(&secret);
    return .{ .public = X25519.recoverPublicKey(secret), .secret = secret };
}

/// crypto_scalarmult_base: the public key of a secret key.
pub fn publicKey(secret: Key) Key {
    return X25519.recoverPublicKey(secret);
}

/// Nonce = 16-byte prefix + 8-byte big-endian counter.
fn shortNonce(prefix: *const [16]u8, n: u64) Nonce {
    var nonce: Nonce = undefined;
    @memcpy(nonce[0..16], prefix);
    std.mem.writeInt(u64, nonce[16..24], n, .big);
    return nonce;
}

/// Nonce = 8-byte prefix + 16 bytes (random, or taken from the wire).
fn longNonce(prefix: *const [8]u8, tail: *const [16]u8) Nonce {
    var nonce: Nonce = undefined;
    @memcpy(nonce[0..8], prefix);
    @memcpy(nonce[8..24], tail);
    return nonce;
}

fn randomTail() [16]u8 {
    var tail: [16]u8 = undefined;
    random.bytes(&tail);
    return tail;
}

/// crypto_box_beforenm. Fails for a low-order peer key, which makes every
/// shared secret the same (libsodium refuses those too).
fn precompute(public: Key, secret: Key) error{Crypto}!Key {
    return Box.createSharedSecret(public, secret) catch error.Crypto;
}

fn boxSeal(out: []u8, plaintext: []const u8, nonce: Nonce, public: Key, secret: Key) error{Crypto}!void {
    Box.seal(out, plaintext, nonce, public, secret) catch return error.Crypto;
}

fn boxOpen(out: []u8, box: []const u8, nonce: Nonce, public: Key, secret: Key) error{Crypto}!void {
    if (box.len < tag_size) return error.Crypto;
    Box.open(out, box, nonce, public, secret) catch return error.Crypto;
}

fn secretOpen(out: []u8, box: []const u8, nonce: Nonce, key: Key) error{Crypto}!void {
    if (box.len < tag_size) return error.Crypto;
    SecretBox.open(out, box, nonce, key) catch return error.Crypto;
}

/// MESSAGE encryption after the handshake (libzmq's curve_encoding_t).
pub const Encoding = struct {
    encode_nonce_prefix: *const [16]u8,
    decode_nonce_prefix: *const [16]u8,
    /// Next nonce we use; the client's HELLO and INITIATE take 1 and 2.
    nonce: u64 = 1,
    /// Last nonce the peer used; each MESSAGE must go above it.
    peer_nonce: u64 = 1,
    /// crypto_box_beforenm of the short-term keys.
    precom: Key = @splat(0),
    /// ZMTP 3.0 peer: subscriptions travel as 0/1-prefixed data frames.
    downgrade_sub: bool,

    const flags_len = 1;
    const header_len = message_prefix.len + 8;
    /// Only these flags travel inside MESSAGE.
    const flag_mask = Flags.more | Flags.command;

    fn nextNonce(self: *Encoding) u64 {
        const n = self.nonce;
        self.nonce += 1;
        return n;
    }

    /// Replaces `m` with MESSAGE nonce + Box[flags + body](precom).
    pub fn encode(self: *Encoding, allocator: std.mem.Allocator, m: *Msg) err.Error!void {
        const n = self.nextNonce();
        const nonce = shortNonce(self.encode_nonce_prefix, n);

        // Subscriptions are flagged, not named, until they hit the wire, so
        // the name (or the 3.0 0/1 byte) goes in here.
        const sub_cancel: []const u8 = if (m.isSubscribe())
            (if (self.downgrade_sub) "\x01" else "\x09SUBSCRIBE")
        else if (m.isCancel())
            (if (self.downgrade_sub) "\x00" else "\x06CANCEL")
        else
            "";

        const body = m.slice();
        const mlen = flags_len + sub_cancel.len + body.len;
        const plaintext = allocator.alloc(u8, mlen) catch return error.NoMem;
        defer {
            std.crypto.secureZero(u8, plaintext);
            allocator.free(plaintext);
        }
        plaintext[0] = m.flags & flag_mask;
        if (sub_cancel.len > 1) plaintext[0] |= Flags.command;
        @memcpy(plaintext[flags_len..][0..sub_cancel.len], sub_cancel);
        @memcpy(plaintext[flags_len + sub_cancel.len ..], body);

        var out: Msg = undefined;
        try out.initSize(header_len + tag_size + mlen);
        const buf = out.slice();
        @memcpy(buf[0..message_prefix.len], message_prefix);
        std.mem.writeInt(u64, buf[message_prefix.len..header_len], n, .big);
        SecretBox.seal(buf[header_len..], plaintext, nonce, self.precom);
        m.move(&out) catch unreachable;
    }

    /// Opens a MESSAGE into `m`; failures emit a protocol-error event.
    pub fn decode(self: *Encoding, base: *const Base, m: *Msg) err.Error!void {
        const data = m.slice();
        if (!std.mem.startsWith(u8, data, message_prefix))
            return base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        if (data.len < header_len + tag_size + flags_len)
            return base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_MESSAGE);
        const n = std.mem.readInt(u64, data[message_prefix.len..header_len], .big);
        if (n <= self.peer_nonce)
            return base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_INVALID_SEQUENCE);
        self.peer_nonce = n;

        const box = data[header_len..];
        const plaintext = base.allocator.alloc(u8, box.len - tag_size) catch return error.NoMem;
        defer {
            std.crypto.secureZero(u8, plaintext);
            base.allocator.free(plaintext);
        }
        secretOpen(plaintext, box, shortNonce(self.decode_nonce_prefix, n), self.precom) catch
            return base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC);

        var out: Msg = undefined;
        try out.initSize(plaintext.len - flags_len);
        @memcpy(out.slice(), plaintext[flags_len..]);
        m.move(&out) catch unreachable;
        m.setFlags(plaintext[0] & flag_mask);
    }
};

pub const CurveClient = struct {
    base: Base,
    encoding: Encoding,
    state: State = .send_hello,
    /// Our long-term keys (C, c) and the server's (S).
    public_key: Key,
    secret_key: Key,
    server_key: Key,
    /// Our short-term keys (C', c').
    cn_public: Key,
    cn_secret: Key,
    /// The server's short-term key (S') and its cookie, from WELCOME.
    cn_server: Key = undefined,
    cn_cookie: [cookie_size]u8 = undefined,

    const State = enum { send_hello, expect_welcome, send_initiate, expect_ready, error_received, connected };

    pub fn init(allocator: std.mem.Allocator, config: Config, host: Host) err.Error!CurveClient {
        var short_term = keypair();
        defer std.crypto.secureZero(u8, &short_term.secret);
        return .{
            .base = try .init(allocator, config, host),
            .encoding = .{
                .encode_nonce_prefix = "CurveZMQMESSAGEC",
                .decode_nonce_prefix = "CurveZMQMESSAGES",
                .downgrade_sub = config.downgrade_sub,
            },
            .public_key = config.curve_public_key,
            .secret_key = config.curve_secret_key,
            .server_key = config.curve_server_key,
            .cn_public = short_term.public,
            .cn_secret = short_term.secret,
        };
    }

    pub fn deinit(self: *CurveClient) void {
        std.crypto.secureZero(u8, &self.secret_key);
        std.crypto.secureZero(u8, &self.cn_secret);
        std.crypto.secureZero(u8, &self.encoding.precom);
        self.base.deinit();
    }

    pub fn nextHandshakeCommand(self: *CurveClient, m: *Msg) err.Error!void {
        switch (self.state) {
            .send_hello => {
                try self.produceHello(m);
                self.state = .expect_welcome;
            },
            .send_initiate => {
                try self.produceInitiate(m);
                self.state = .expect_ready;
            },
            else => return error.Again,
        }
    }

    pub fn processHandshakeCommand(self: *CurveClient, m: *Msg) err.Error!void {
        const data = m.slice();
        if (std.mem.startsWith(u8, data, welcome_prefix)) {
            try self.processWelcome(data);
        } else if (std.mem.startsWith(u8, data, ready_prefix)) {
            try self.processReady(data);
        } else if (std.mem.startsWith(u8, data, error_prefix)) {
            try self.processError(data);
        } else {
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        }
        try m.close();
        m.init();
    }

    fn cryptoError(self: *const CurveClient) err.Error {
        return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC);
    }

    /// HELLO: version 1.0, 72 bytes of anti-amplification padding, C',
    /// short nonce, Box[64 zeros](C'->S).
    fn produceHello(self: *CurveClient, m: *Msg) err.Error!void {
        const n = self.encoding.nextNonce();
        const zeros: [64]u8 = @splat(0);
        var box: [64 + tag_size]u8 = undefined;
        boxSeal(&box, &zeros, shortNonce("CurveZMQHELLO---", n), self.server_key, self.cn_secret) catch
            return self.cryptoError();

        try m.initSize(hello_size);
        const hello = m.slice();
        @memcpy(hello[0..6], hello_prefix);
        @memcpy(hello[6..8], "\x01\x00");
        @memset(hello[8..80], 0);
        @memcpy(hello[80..112], &self.cn_public);
        std.mem.writeInt(u64, hello[112..120], n, .big);
        @memcpy(hello[120..200], &box);
    }

    /// WELCOME: long nonce + Box[S' + cookie](S->C'). libzmq checks neither
    /// WELCOME's nor READY's state.
    fn processWelcome(self: *CurveClient, data: []const u8) err.Error!void {
        if (self.state != .expect_welcome)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        if (data.len != welcome_size) return self.cryptoError();
        var plaintext: [128]u8 = undefined;
        defer std.crypto.secureZero(u8, &plaintext);
        boxOpen(&plaintext, data[24..168], longNonce("WELCOME-", data[8..24]), self.server_key, self.cn_secret) catch
            return self.cryptoError();
        self.cn_server = plaintext[0..32].*;
        self.cn_cookie = plaintext[32..128].*;
        self.encoding.precom = precompute(self.cn_server, self.cn_secret) catch return self.cryptoError();
        self.state = .send_initiate;
    }

    /// INITIATE: cookie, short nonce, Box[C + vouch nonce + vouch +
    /// metadata](C'->S'), where vouch = Box[C' + S](C->S').
    fn produceInitiate(self: *CurveClient, m: *Msg) err.Error!void {
        const allocator = self.base.allocator;
        const vouch_tail = randomTail();
        var vouch_plaintext: [64]u8 = undefined;
        @memcpy(vouch_plaintext[0..32], &self.cn_public);
        @memcpy(vouch_plaintext[32..64], &self.server_key);
        var vouch: [64 + tag_size]u8 = undefined;
        boxSeal(&vouch, &vouch_plaintext, longNonce("VOUCH---", &vouch_tail), self.cn_server, self.secret_key) catch
            return self.cryptoError();

        const metadata_len = self.base.basicPropertiesLen();
        const plaintext = allocator.alloc(u8, 128 + metadata_len) catch return error.NoMem;
        defer {
            std.crypto.secureZero(u8, plaintext);
            allocator.free(plaintext);
        }
        @memcpy(plaintext[0..32], &self.public_key);
        @memcpy(plaintext[32..48], &vouch_tail);
        @memcpy(plaintext[48..128], &vouch);
        _ = self.base.addBasicProperties(plaintext[128..]);

        const n = self.encoding.nextNonce();
        try m.initSize(113 + tag_size + plaintext.len);
        const initiate = m.slice();
        boxSeal(initiate[113..], plaintext, shortNonce("CurveZMQINITIATE", n), self.cn_server, self.cn_secret) catch {
            m.close() catch unreachable;
            m.init();
            return self.cryptoError();
        };
        @memcpy(initiate[0..9], initiate_prefix);
        @memcpy(initiate[9..105], &self.cn_cookie);
        std.mem.writeInt(u64, initiate[105..113], n, .big);
    }

    /// READY: short nonce + Box[metadata](S'->C'). Only after INITIATE:
    /// before WELCOME the precomputed key is not set, so a READY sealed with
    /// that unset key would complete the handshake unauthenticated.
    fn processReady(self: *CurveClient, data: []const u8) err.Error!void {
        if (self.state != .expect_ready)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        if (data.len < 30)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_READY);
        const n = std.mem.readInt(u64, data[6..14], .big);
        self.encoding.peer_nonce = n;
        const box = data[14..];
        const plaintext = self.base.allocator.alloc(u8, box.len - tag_size) catch return error.NoMem;
        defer self.base.allocator.free(plaintext);
        secretOpen(plaintext, box, shortNonce("CurveZMQREADY---", n), self.encoding.precom) catch
            return self.cryptoError();
        self.base.parseMetadata(plaintext, false) catch |e| {
            if (e != error.NoMem) self.base.host.eventHandshakeFailedProtocol(c.ZMQ_PROTOCOL_ERROR_ZMTP_INVALID_METADATA);
            return if (e == error.NoMem) e else error.Proto;
        };
        self.state = .connected;
    }

    fn processError(self: *CurveClient, data: []const u8) err.Error!void {
        if (self.state != .expect_welcome and self.state != .expect_ready)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        try self.base.processErrorCommand(data, error_prefix.len);
        self.state = .error_received;
    }

    pub fn zapMsgAvailable(_: *CurveClient) err.Error!void {
        return error.Fsm;
    }

    pub fn encode(self: *CurveClient, m: *Msg) err.Error!void {
        std.debug.assert(self.state == .connected);
        return self.encoding.encode(self.base.allocator, m);
    }

    pub fn decode(self: *CurveClient, m: *Msg) err.Error!void {
        std.debug.assert(self.state == .connected);
        return self.encoding.decode(&self.base, m);
    }

    pub fn status(self: *const CurveClient) Status {
        return switch (self.state) {
            .connected => .ready,
            .error_received => .@"error",
            else => .handshaking,
        };
    }
};

pub const CurveServer = struct {
    base: Base,
    handshake: CommonHandshake = .{ .zap_reply_ok_state = .sending_ready },
    encoding: Encoding,
    /// Our long-term secret key (s).
    secret_key: Key,
    /// Our short-term keys (S', s').
    cn_public: Key,
    cn_secret: Key,
    /// The client's short-term key (C'), from HELLO.
    cn_client: Key = undefined,
    /// Encrypts the cookie; fresh for each WELCOME.
    cookie_key: Key = undefined,

    pub fn init(allocator: std.mem.Allocator, config: Config, host: Host) err.Error!CurveServer {
        var short_term = keypair();
        defer std.crypto.secureZero(u8, &short_term.secret);
        return .{
            .base = try .init(allocator, config, host),
            .encoding = .{
                .encode_nonce_prefix = "CurveZMQMESSAGES",
                .decode_nonce_prefix = "CurveZMQMESSAGEC",
                .downgrade_sub = config.downgrade_sub,
            },
            .secret_key = config.curve_secret_key,
            .cn_public = short_term.public,
            .cn_secret = short_term.secret,
        };
    }

    pub fn deinit(self: *CurveServer) void {
        std.crypto.secureZero(u8, &self.secret_key);
        std.crypto.secureZero(u8, &self.cn_secret);
        std.crypto.secureZero(u8, &self.cookie_key);
        std.crypto.secureZero(u8, &self.encoding.precom);
        self.base.deinit();
    }

    pub fn nextHandshakeCommand(self: *CurveServer, m: *Msg) err.Error!void {
        switch (self.handshake.state) {
            .sending_welcome => {
                try self.produceWelcome(m);
                self.handshake.state = .waiting_for_initiate;
            },
            .sending_ready => {
                try self.produceReady(m);
                self.handshake.state = .ready;
            },
            .sending_error => {
                try self.handshake.produceError(m);
                self.handshake.state = .error_sent;
            },
            else => return error.Again,
        }
    }

    pub fn processHandshakeCommand(self: *CurveServer, m: *Msg) err.Error!void {
        switch (self.handshake.state) {
            .waiting_for_hello => try self.processHello(m),
            .waiting_for_initiate => try self.processInitiate(m),
            else => return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNSPECIFIED),
        }
        try m.close();
        m.init();
    }

    fn cryptoError(self: *const CurveServer) err.Error {
        return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC);
    }

    fn processHello(self: *CurveServer, m: *Msg) err.Error!void {
        try self.base.checkBasicCommandStructure(m);
        const hello = m.slice();
        if (!std.mem.startsWith(u8, hello, hello_prefix))
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        if (hello.len != hello_size)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO);
        // CurveZMQ version 1.0 only.
        if (hello[6] != 1 or hello[7] != 0)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO);

        self.cn_client = hello[80..112].*;
        const n = std.mem.readInt(u64, hello[112..120], .big);
        self.encoding.peer_nonce = n;
        // Box[64 zeros](C'->S): wrong server key if it doesn't open.
        var plaintext: [64]u8 = undefined;
        boxOpen(&plaintext, hello[120..200], shortNonce("CurveZMQHELLO---", n), self.cn_client, self.secret_key) catch
            return self.cryptoError();
        self.handshake.state = .sending_welcome;
    }

    fn produceWelcome(self: *CurveServer, m: *Msg) err.Error!void {
        // cookie = Box[C' + s'](t) with a fresh key t.
        const cookie_tail = randomTail();
        var cookie_plaintext: [64]u8 = undefined;
        defer std.crypto.secureZero(u8, &cookie_plaintext);
        @memcpy(cookie_plaintext[0..32], &self.cn_client);
        @memcpy(cookie_plaintext[32..64], &self.cn_secret);
        random.bytes(&self.cookie_key);
        var cookie: [64 + tag_size]u8 = undefined;
        SecretBox.seal(&cookie, &cookie_plaintext, longNonce("COOKIE--", &cookie_tail), self.cookie_key);

        // Box[S' + cookie nonce + cookie](S->C').
        var plaintext: [128]u8 = undefined;
        @memcpy(plaintext[0..32], &self.cn_public);
        @memcpy(plaintext[32..48], &cookie_tail);
        @memcpy(plaintext[48..128], &cookie);
        const welcome_tail = randomTail();
        var box: [128 + tag_size]u8 = undefined;
        boxSeal(&box, &plaintext, longNonce("WELCOME-", &welcome_tail), self.cn_client, self.secret_key) catch
            return self.cryptoError();

        try m.initSize(welcome_size);
        const welcome = m.slice();
        @memcpy(welcome[0..8], welcome_prefix);
        @memcpy(welcome[8..24], &welcome_tail);
        @memcpy(welcome[24..168], &box);
    }

    fn processInitiate(self: *CurveServer, m: *Msg) err.Error!void {
        try self.base.checkBasicCommandStructure(m);
        const initiate = m.slice();
        if (!std.mem.startsWith(u8, initiate, initiate_prefix))
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND);
        if (initiate.len < initiate_min_size)
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_INITIATE);

        // The cookie must open and hold the C' and s' of this connection.
        var cookie: [64]u8 = undefined;
        defer std.crypto.secureZero(u8, &cookie);
        secretOpen(&cookie, initiate[25..105], longNonce("COOKIE--", initiate[9..25]), self.cookie_key) catch
            return self.cryptoError();
        if (!std.mem.eql(u8, cookie[0..32], &self.cn_client) or !std.crypto.timing_safe.eql([32]u8, cookie[32..64].*, self.cn_secret))
            return self.cryptoError();

        // Box[C + vouch nonce + vouch + metadata](C'->S').
        const n = std.mem.readInt(u64, initiate[105..113], .big);
        self.encoding.peer_nonce = n;
        const box = initiate[113..];
        const allocator = self.base.allocator;
        const plaintext = allocator.alloc(u8, box.len - tag_size) catch return error.NoMem;
        defer {
            std.crypto.secureZero(u8, plaintext);
            allocator.free(plaintext);
        }
        boxOpen(plaintext, box, shortNonce("CurveZMQINITIATE", n), self.cn_client, self.cn_secret) catch
            return self.cryptoError();
        const client_key: Key = plaintext[0..32].*;

        // vouch = Box[C' + S](C->S') proves the client holds c.
        var vouch: [64]u8 = undefined;
        boxOpen(&vouch, plaintext[48..128], longNonce("VOUCH---", plaintext[32..48]), client_key, self.cn_secret) catch
            return self.cryptoError();
        if (!std.mem.eql(u8, vouch[0..32], &self.cn_client))
            return self.base.protocolError(c.ZMQ_PROTOCOL_ERROR_ZMTP_KEY_EXCHANGE);

        self.encoding.precom = precompute(self.cn_client, self.cn_secret) catch return self.cryptoError();

        // ZAP with the client's long-term key. Without a domain and without
        // ZMQ_ZAP_ENFORCE_DOMAIN a missing handler just skips it (the
        // "Stonehouse" pattern: encryption without authentication).
        const config = &self.base.config;
        if (self.base.zapRequired() or !config.zap_enforce_domain) {
            if (self.base.host.zapConnect()) |_| {
                try ZapClient.sendZapRequest(&self.base, "CURVE", &.{&client_key});
                self.handshake.state = .waiting_for_zap_reply;
                try self.handshake.receiveAndProcessZapReply(&self.base);
            } else |e| {
                if (config.zap_enforce_domain) {
                    self.base.host.eventHandshakeFailedNoDetail(c.EFAULT);
                    return e;
                }
                self.handshake.state = .sending_ready;
            }
        } else {
            self.handshake.state = .sending_ready;
        }

        // Malformed metadata fails without a monitor event, as in libzmq.
        return self.base.parseMetadata(plaintext[128..], false);
    }

    /// READY: short nonce + Box[metadata](S'->C').
    fn produceReady(self: *CurveServer, m: *Msg) err.Error!void {
        const allocator = self.base.allocator;
        const plaintext = allocator.alloc(u8, self.base.basicPropertiesLen()) catch return error.NoMem;
        defer allocator.free(plaintext);
        _ = self.base.addBasicProperties(plaintext);

        const n = self.encoding.nextNonce();
        try m.initSize(14 + tag_size + plaintext.len);
        const ready = m.slice();
        @memcpy(ready[0..6], ready_prefix);
        std.mem.writeInt(u64, ready[6..14], n, .big);
        SecretBox.seal(ready[14..], plaintext, shortNonce("CurveZMQREADY---", n), self.encoding.precom);
    }

    pub fn zapMsgAvailable(self: *CurveServer) err.Error!void {
        return self.handshake.zapMsgAvailable(&self.base);
    }

    pub fn encode(self: *CurveServer, m: *Msg) err.Error!void {
        std.debug.assert(self.handshake.state == .ready);
        return self.encoding.encode(self.base.allocator, m);
    }

    pub fn decode(self: *CurveServer, m: *Msg) err.Error!void {
        std.debug.assert(self.handshake.state == .ready);
        return self.encoding.decode(&self.base, m);
    }

    pub fn status(self: *const CurveServer) Status {
        return self.handshake.status();
    }
};

const testing = std.testing;
const MockHost = @import("testing.zig").MockHost;
const Mechanism = mechanism.Mechanism;

fn deliver(from: *Mechanism, to: *Mechanism) err.Error!void {
    var m: Msg = undefined;
    try from.nextHandshakeCommand(&m);
    defer m.close() catch unreachable;
    try to.processHandshakeCommand(&m);
}

const Pair = struct {
    client_host: MockHost,
    server_host: MockHost,
    client: Mechanism = undefined,
    server: Mechanism = undefined,

    /// `zap`: the server has a ZAP domain and a handler; otherwise none
    /// (Stonehouse).
    fn init(self: *Pair, server_key: Key, zap: bool) !void {
        const client_keys = testKeys(2);
        const server_keys = testKeys(1);
        self.client_host = .init(testing.allocator);
        self.server_host = .init(testing.allocator);
        self.server_host.peer_address = "127.0.0.1";
        if (!zap) self.server_host.zap_connect_result = error.ConnRefused;
        self.client = try .init(testing.allocator, .curve_client, .{
            .socket_type = c.ZMQ_DEALER,
            .routing_id = "cli",
            .curve_public_key = testKeys(2).public,
            .curve_secret_key = client_keys.secret,
            .curve_server_key = server_key,
        }, self.client_host.host());
        self.server = try .init(testing.allocator, .curve_server, .{
            .socket_type = c.ZMQ_ROUTER,
            .recv_routing_id = true,
            .zap_domain = if (zap) "test" else "",
            .as_server = true,
            .curve_secret_key = server_keys.secret,
        }, self.server_host.host());
    }

    fn deinit(self: *Pair) void {
        self.client.deinit();
        self.server.deinit();
        self.client_host.deinit();
        self.server_host.deinit();
    }
};

// Fixed keys keep the tests deterministic where it doesn't matter.
const TestKeys = struct { public: Key, secret: Key };

fn testKeys(byte: u8) TestKeys {
    const secret: Key = @splat(byte);
    return .{ .public = X25519.recoverPublicKey(secret), .secret = secret };
}

/// `n` zero bytes, for building commands in tests.
fn zeroBytes(comptime n: usize) [n]u8 {
    return @splat(0);
}

fn roundTrip(from: *Mechanism, to: *Mechanism, body: []const u8, flags: u8) !void {
    var m: Msg = undefined;
    try m.initBuffer(body);
    m.setFlags(flags);
    try from.encode(&m);
    defer m.close() catch unreachable;
    try testing.expect(std.mem.startsWith(u8, m.slice(), message_prefix));
    try testing.expect(std.mem.indexOf(u8, m.slice(), body) == null or body.len == 0);
    try to.decode(&m);
    try testing.expectEqualStrings(body, m.slice());
    try testing.expectEqual(flags & Encoding.flag_mask, m.flags & Encoding.flag_mask);
}

test "keypair and public key" {
    const kp = keypair();
    try testing.expectEqualSlices(u8, &kp.public, &publicKey(kp.secret));
    // RFC 7748 6.1 (Alice).
    var alice_secret: Key = undefined;
    _ = try std.fmt.hexToBytes(&alice_secret, "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a");
    var alice_public: Key = undefined;
    _ = try std.fmt.hexToBytes(&alice_public, "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a");
    try testing.expectEqualSlices(u8, &alice_public, &publicKey(alice_secret));
}

test "Stonehouse handshake and messages" {
    var p: Pair = undefined;
    try p.init(testKeys(1).public, false);
    defer p.deinit();

    try deliver(&p.client, &p.server); // HELLO
    try deliver(&p.server, &p.client); // WELCOME
    try deliver(&p.client, &p.server); // INITIATE (no ZAP handler: skipped)
    try testing.expectEqual(@as(usize, 1), p.server_host.zap_connects);
    try deliver(&p.server, &p.client); // READY
    try testing.expectEqual(Status.ready, p.client.status());
    try testing.expectEqual(Status.ready, p.server.status());

    var rid: Msg = undefined;
    try p.server.peerRoutingId(&rid);
    defer rid.close() catch unreachable;
    try testing.expectEqualStrings("cli", rid.slice());
    const md = (try p.client.buildMetadata(&.{})).?;
    defer md.release();
    try testing.expectEqualStrings("ROUTER", md.get("Socket-Type").?);

    try roundTrip(&p.client, &p.server, "hello", Flags.more);
    try roundTrip(&p.server, &p.client, "world", 0);
    try roundTrip(&p.client, &p.server, "", 0);
    const big: [1000]u8 = @splat(0xAB);
    try roundTrip(&p.server, &p.client, &big, Flags.more);
    try testing.expectEqual(@as(usize, 0), p.client_host.protocol_events.items.len + p.server_host.protocol_events.items.len);
}

test "subscriptions travel inside MESSAGE" {
    inline for (.{ false, true }) |downgrade| {
        var p: Pair = undefined;
        try p.init(testKeys(1).public, false);
        defer p.deinit();
        p.client.variant.curve_client.encoding.downgrade_sub = downgrade;
        try deliver(&p.client, &p.server);
        try deliver(&p.server, &p.client);
        try deliver(&p.client, &p.server);
        try deliver(&p.server, &p.client);

        var m: Msg = undefined;
        try m.initBuffer("topic");
        m.setFlags(Flags.subscribe);
        try p.client.encode(&m);
        defer m.close() catch unreachable;
        try testing.expect(!m.isSubscribe());
        try p.server.decode(&m);
        if (downgrade) {
            try testing.expectEqualStrings("\x01topic", m.slice());
            try testing.expectEqual(@as(u8, 0), m.flags & Flags.command);
        } else {
            try testing.expectEqualStrings("\x09SUBSCRIBEtopic", m.slice());
            try testing.expect(m.flags & Flags.command != 0);
        }
    }
}

test "replayed and tampered messages are rejected" {
    var p: Pair = undefined;
    try p.init(testKeys(1).public, false);
    defer p.deinit();
    try deliver(&p.client, &p.server);
    try deliver(&p.server, &p.client);
    try deliver(&p.client, &p.server);
    try deliver(&p.server, &p.client);

    var m: Msg = undefined;
    try m.initBuffer("once");
    try p.client.encode(&m);
    defer m.close() catch unreachable;
    var replay: Msg = undefined;
    try replay.initBuffer(m.slice());
    defer replay.close() catch unreachable;
    var tampered: Msg = undefined;
    try tampered.initBuffer(m.slice());
    defer tampered.close() catch unreachable;
    tampered.slice()[tampered.size() - 1] ^= 1;
    std.mem.writeInt(u64, tampered.slice()[8..16], 100, .big);

    try p.server.decode(&m);
    try testing.expectError(error.Proto, p.server.decode(&replay));
    try testing.expectError(error.Proto, p.server.decode(&tampered));
    try testing.expectEqualSlices(c_int, &.{ c.ZMQ_PROTOCOL_ERROR_ZMTP_INVALID_SEQUENCE, c.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC }, p.server_host.protocol_events.items);
}

test "wrong server key fails at HELLO" {
    var p: Pair = undefined;
    try p.init(testKeys(2).public, false);
    defer p.deinit();
    try testing.expectError(error.Proto, deliver(&p.client, &p.server));
    try testing.expectEqualSlices(c_int, &.{c.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC}, p.server_host.protocol_events.items);
}

test "ZAP sees the client's public key; denial sends ERROR" {
    var p: Pair = undefined;
    try p.init(testKeys(1).public, true);
    defer p.deinit();
    try deliver(&p.client, &p.server);
    try deliver(&p.server, &p.client);
    try deliver(&p.client, &p.server); // INITIATE -> ZAP request
    const req = p.server_host.written.items;
    try testing.expectEqual(@as(usize, 8), req.len);
    try testing.expectEqualStrings("CURVE", req[6].data);
    try testing.expectEqualSlices(u8, &testKeys(2).public, req[7].data);

    try p.server_host.queueReply(&.{ "", "1.0", "1", "400", "no", "", "" });
    try p.server.zapMsgAvailable();
    try deliver(&p.server, &p.client); // ERROR
    try testing.expectEqual(Status.@"error", p.server.status());
    try testing.expectEqual(Status.@"error", p.client.status());
    try testing.expectEqualSlices(c_int, &.{400}, p.client_host.auth_events.items);
}

test "ZAP approval sets the user id" {
    var p: Pair = undefined;
    try p.init(testKeys(1).public, true);
    defer p.deinit();
    try p.server_host.queueReply(&.{ "", "1.0", "1", "200", "OK", "curve-user", "" });
    try deliver(&p.client, &p.server);
    try deliver(&p.server, &p.client);
    try deliver(&p.client, &p.server);
    try deliver(&p.server, &p.client);
    try testing.expectEqual(Status.ready, p.client.status());
    try testing.expectEqualStrings("curve-user", p.server.getUserId());
}

test "malformed commands" {
    const server_cases = [_]struct { bytes: []const u8, event: c_int }{
        .{ .bytes = "\x05HELLO" ++ &zeroBytes(10), .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO },
        .{ .bytes = "\x05HELLO\x02\x00" ++ &zeroBytes(192), .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_HELLO },
        .{ .bytes = "\x05HELLO\x01\x00" ++ &zeroBytes(192), .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC },
        .{ .bytes = "\x08INITIATE", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND },
    };
    for (server_cases) |case| {
        var p: Pair = undefined;
        try p.init(testKeys(1).public, false);
        defer p.deinit();
        var m: Msg = undefined;
        try m.initBuffer(case.bytes);
        defer m.close() catch unreachable;
        try testing.expectError(error.Proto, p.server.processHandshakeCommand(&m));
        try testing.expectEqualSlices(c_int, &.{case.event}, p.server_host.protocol_events.items);
    }

    const client_cases = [_]struct { bytes: []const u8, event: c_int }{
        .{ .bytes = "\x07WELCOME" ++ &zeroBytes(10), .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC },
        .{ .bytes = "\x07WELCOME" ++ &zeroBytes(160), .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC },
        .{ .bytes = "\x05READY", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND },
        .{ .bytes = "\x05ERROR", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_MALFORMED_COMMAND_ERROR },
        .{ .bytes = "\x05HELLO", .event = c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND },
    };
    for (client_cases) |case| {
        var p: Pair = undefined;
        try p.init(testKeys(1).public, false);
        defer p.deinit();
        var hello: Msg = undefined;
        try p.client.nextHandshakeCommand(&hello);
        try hello.close();
        var m: Msg = undefined;
        try m.initBuffer(case.bytes);
        defer m.close() catch unreachable;
        try testing.expectError(error.Proto, p.client.processHandshakeCommand(&m));
        try testing.expectEqualSlices(c_int, &.{case.event}, p.client_host.protocol_events.items);
    }
}

test "client accepts WELCOME and READY only in order" {
    // A READY sealed with the precomputed key's initial value, before
    // WELCOME has set it: without the state check it completed the
    // handshake without the server's keys.
    var forged: [14 + tag_size]u8 = undefined;
    @memcpy(forged[0..6], ready_prefix);
    std.mem.writeInt(u64, forged[6..14], 1, .big);
    SecretBox.seal(forged[14..], "", shortNonce("CurveZMQREADY---", 1), @splat(0));

    var p: Pair = undefined;
    try p.init(testKeys(1).public, false);
    defer p.deinit();
    try deliver(&p.client, &p.server); // HELLO
    var m: Msg = undefined;
    try m.initBuffer(&forged);
    defer m.close() catch unreachable;
    try testing.expectError(error.Proto, p.client.processHandshakeCommand(&m));
    try testing.expectEqualSlices(c_int, &.{c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND}, p.client_host.protocol_events.items);
    try testing.expect(p.client.status() != Status.ready);

    // A replayed WELCOME once INITIATE is out.
    var q: Pair = undefined;
    try q.init(testKeys(1).public, false);
    defer q.deinit();
    try deliver(&q.client, &q.server); // HELLO
    var welcome: Msg = undefined;
    try q.server.nextHandshakeCommand(&welcome);
    defer welcome.close() catch unreachable;
    var copy: Msg = undefined;
    try copy.initBuffer(welcome.slice());
    defer copy.close() catch unreachable;
    try q.client.processHandshakeCommand(&welcome);
    try deliver(&q.client, &q.server); // INITIATE
    try testing.expectError(error.Proto, q.client.processHandshakeCommand(&copy));
    try testing.expectEqualSlices(c_int, &.{c.ZMQ_PROTOCOL_ERROR_ZMTP_UNEXPECTED_COMMAND}, q.client_host.protocol_events.items);
}
