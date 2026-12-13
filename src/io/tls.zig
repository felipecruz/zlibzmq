// SPDX-License-Identifier: MPL-2.0
//! TLS for wss:// (libzmq uses GnuTLS; we compile in Mbed TLS 3.6 with
//! -Dwss=true). One `Tls` per connection, on the engine's non-blocking fd:
//! its own configuration, keys and random generator, so engines in
//! different io threads share nothing but the PSA crypto core (thread-safe
//! with MBEDTLS_THREADING_C, see src/tls/mbedtls_user_config.h).
//!
//! - Server: ZMQ_WSS_CERT_PEM and ZMQ_WSS_KEY_PEM.
//! - Client: verifies the server against ZMQ_WSS_TRUST_PEM and, with
//!   ZMQ_WSS_TRUST_SYSTEM, the system's CA bundle; ZMQ_WSS_HOSTNAME is
//!   sent as SNI and checked against the certificate (no hostname: no
//!   name check, as in libzmq).

const std = @import("std");
const c = @import("mbedtls");
const sys = @import("sys");
const err = @import("../core/err.zig");
const sync = @import("../os/sync.zig");
const WssConfig = @import("../sock/options.zig").WssConfig;
const Fd = @import("../os/fd.zig").Fd;

/// Where the system keeps its CA bundle (Debian/Ubuntu, Fedora/RHEL,
/// openSUSE, Alpine and macOS).
const system_ca_files = [_][*:0]const u8{
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/ca-bundle.pem",
    "/etc/ssl/cert.pem",
};

var psa_mutex: sync.Mutex = .{};
var psa_ready = false;

/// TLS 1.3 in Mbed TLS runs on the PSA crypto API, initialised once.
fn initPsa() error{Tls}!void {
    psa_mutex.lock();
    defer psa_mutex.unlock();
    if (psa_ready) return;
    if (c.psa_crypto_init() != c.PSA_SUCCESS) return error.Tls;
    psa_ready = true;
}

/// A server certificate and key that Mbed TLS can load (zmq_bind checks
/// them up front; libzmq asserts on bad ones when binding).
pub fn checkServerConfig(cfg: *const WssConfig) err.Error!void {
    if (cfg.cert_pem.len == 0 or cfg.key_pem.len == 0) return error.Inval;
    initPsa() catch return error.Inval;
    var cert: c.mbedtls_x509_crt = undefined;
    c.mbedtls_x509_crt_init(&cert);
    defer c.mbedtls_x509_crt_free(&cert);
    if (c.mbedtls_x509_crt_parse(&cert, cfg.cert_pem.ptr, cfg.cert_pem.len + 1) != 0) return error.Inval;
    var key: c.mbedtls_pk_context = undefined;
    c.mbedtls_pk_init(&key);
    defer c.mbedtls_pk_free(&key);
    var tls: Tls = undefined;
    tls.initRng() catch return error.Inval;
    defer tls.freeRng();
    if (c.mbedtls_pk_parse_key(&key, cfg.key_pem.ptr, cfg.key_pem.len + 1, null, 0, c.mbedtls_ctr_drbg_random, &tls.drbg) != 0) return error.Inval;
}

pub const Tls = struct {
    ssl: c.mbedtls_ssl_context,
    conf: c.mbedtls_ssl_config,
    entropy: c.mbedtls_entropy_context,
    drbg: c.mbedtls_ctr_drbg_context,
    /// Client: trusted CAs; server: its certificate chain.
    certs: c.mbedtls_x509_crt,
    key: c.mbedtls_pk_context,
    /// The bio context: the engine's fd.
    fd: Fd,
    established: bool = false,

    pub const Step = enum { done, want_read, want_write };

    pub fn create(allocator: std.mem.Allocator, fd: Fd, client: bool, cfg: *const WssConfig) error{ NoMem, Tls }!*Tls {
        try initPsa();
        const self = allocator.create(Tls) catch return error.NoMem;
        errdefer allocator.destroy(self);
        self.fd = fd;
        self.established = false;
        c.mbedtls_ssl_init(&self.ssl);
        c.mbedtls_ssl_config_init(&self.conf);
        c.mbedtls_x509_crt_init(&self.certs);
        c.mbedtls_pk_init(&self.key);
        self.initRng() catch {
            self.free();
            return error.Tls;
        };
        self.configure(client, cfg) catch {
            self.free();
            self.freeRng();
            return error.Tls;
        };
        return self;
    }

    pub fn destroy(self: *Tls, allocator: std.mem.Allocator) void {
        self.free();
        self.freeRng();
        allocator.destroy(self);
    }

    fn initRng(self: *Tls) error{Tls}!void {
        c.mbedtls_entropy_init(&self.entropy);
        c.mbedtls_ctr_drbg_init(&self.drbg);
        const personalization = "zlibzmq wss";
        if (c.mbedtls_ctr_drbg_seed(&self.drbg, c.mbedtls_entropy_func, &self.entropy, personalization, personalization.len) != 0) {
            self.freeRng();
            return error.Tls;
        }
    }

    fn freeRng(self: *Tls) void {
        c.mbedtls_ctr_drbg_free(&self.drbg);
        c.mbedtls_entropy_free(&self.entropy);
    }

    fn free(self: *Tls) void {
        c.mbedtls_ssl_free(&self.ssl);
        c.mbedtls_ssl_config_free(&self.conf);
        c.mbedtls_x509_crt_free(&self.certs);
        c.mbedtls_pk_free(&self.key);
    }

    fn configure(self: *Tls, client: bool, cfg: *const WssConfig) error{Tls}!void {
        const endpoint = if (client) c.MBEDTLS_SSL_IS_CLIENT else c.MBEDTLS_SSL_IS_SERVER;
        if (c.mbedtls_ssl_config_defaults(&self.conf, endpoint, c.MBEDTLS_SSL_TRANSPORT_STREAM, c.MBEDTLS_SSL_PRESET_DEFAULT) != 0) return error.Tls;
        c.mbedtls_ssl_conf_rng(&self.conf, c.mbedtls_ctr_drbg_random, &self.drbg);

        if (client) {
            // Trust anchors; a certificate nobody vouches for fails.
            if (cfg.trust_pem.len > 0 and c.mbedtls_x509_crt_parse(&self.certs, cfg.trust_pem.ptr, cfg.trust_pem.len + 1) < 0) return error.Tls;
            if (cfg.trust_system) {
                for (system_ca_files) |path| {
                    // > 0: some certificates of the bundle didn't parse.
                    if (c.mbedtls_x509_crt_parse_file(&self.certs, path) >= 0) break;
                }
            }
            c.mbedtls_ssl_conf_authmode(&self.conf, c.MBEDTLS_SSL_VERIFY_REQUIRED);
            c.mbedtls_ssl_conf_ca_chain(&self.conf, &self.certs, null);
        } else {
            if (c.mbedtls_x509_crt_parse(&self.certs, cfg.cert_pem.ptr, cfg.cert_pem.len + 1) != 0) return error.Tls;
            if (c.mbedtls_pk_parse_key(&self.key, cfg.key_pem.ptr, cfg.key_pem.len + 1, null, 0, c.mbedtls_ctr_drbg_random, &self.drbg) != 0) return error.Tls;
            if (c.mbedtls_ssl_conf_own_cert(&self.conf, &self.certs, &self.key) != 0) return error.Tls;
        }

        if (c.mbedtls_ssl_setup(&self.ssl, &self.conf) != 0) return error.Tls;
        if (client) {
            // SNI and the certificate name check; NULL explicitly skips the
            // check (Mbed TLS 3.6.3+ refuses to verify without a decision).
            const hostname: ?[*:0]const u8 = if (cfg.hostname.len > 0) cfg.hostname.ptr else null;
            if (c.mbedtls_ssl_set_hostname(&self.ssl, hostname) != 0) return error.Tls;
        }
        c.mbedtls_ssl_set_bio(&self.ssl, &self.fd, bioSend, bioRecv, null);
    }

    /// Advances the handshake; error.Tls if it failed.
    pub fn handshake(self: *Tls) error{Tls}!Step {
        const rc = c.mbedtls_ssl_handshake(&self.ssl);
        return switch (rc) {
            0 => blk: {
                self.established = true;
                break :blk .done;
            },
            c.MBEDTLS_ERR_SSL_WANT_READ => .want_read,
            c.MBEDTLS_ERR_SSL_WANT_WRITE => .want_write,
            else => error.Tls,
        };
    }

    /// Like the engine's plain read: error.Again (nothing yet), error.Pipe
    /// (the peer closed), or bytes read.
    pub fn read(self: *Tls, buf: []u8) err.Error!usize {
        while (true) {
            const rc = c.mbedtls_ssl_read(&self.ssl, buf.ptr, buf.len);
            if (rc > 0) return @intCast(rc);
            switch (rc) {
                // TLS 1.3 tickets arrive after the handshake: keep reading.
                c.MBEDTLS_ERR_SSL_RECEIVED_NEW_SESSION_TICKET => continue,
                c.MBEDTLS_ERR_SSL_WANT_READ, c.MBEDTLS_ERR_SSL_WANT_WRITE => return error.Again,
                0, c.MBEDTLS_ERR_SSL_PEER_CLOSE_NOTIFY => {
                    err.setErrno(sys.EPIPE);
                    return error.Pipe;
                },
                else => return error.ConnReset,
            }
        }
    }

    /// Like the engine's plain write: 0 if the socket buffer is full.
    pub fn write(self: *Tls, buf: []const u8) err.Error!usize {
        const rc = c.mbedtls_ssl_write(&self.ssl, buf.ptr, buf.len);
        if (rc >= 0) return @intCast(rc);
        return switch (rc) {
            c.MBEDTLS_ERR_SSL_WANT_READ, c.MBEDTLS_ERR_SSL_WANT_WRITE => 0,
            else => error.ConnReset,
        };
    }

    /// Decrypted bytes buffered inside Mbed TLS, which poll can't see.
    pub fn pending(self: *Tls) bool {
        return c.mbedtls_ssl_get_bytes_avail(&self.ssl) > 0;
    }

    fn bioSend(ctx: ?*anyopaque, buf: [*c]const u8, len: usize) callconv(.c) c_int {
        const fd: *const Fd = @ptrCast(@alignCast(ctx.?));
        const n = sys.send(fd.*, buf, len, 0);
        if (n >= 0) return @intCast(n);
        const e = err.errno();
        if (e == sys.EAGAIN or e == sys.EWOULDBLOCK or e == sys.EINTR) return c.MBEDTLS_ERR_SSL_WANT_WRITE;
        return c.MBEDTLS_ERR_NET_SEND_FAILED;
    }

    fn bioRecv(ctx: ?*anyopaque, buf: [*c]u8, len: usize) callconv(.c) c_int {
        const fd: *const Fd = @ptrCast(@alignCast(ctx.?));
        const n = sys.recv(fd.*, buf, len, 0);
        if (n >= 0) return @intCast(n);
        const e = err.errno();
        if (e == sys.EAGAIN or e == sys.EWOULDBLOCK or e == sys.EINTR) return c.MBEDTLS_ERR_SSL_WANT_READ;
        return c.MBEDTLS_ERR_NET_RECV_FAILED;
    }
};
