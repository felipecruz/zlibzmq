// SPDX-License-Identifier: MPL-2.0
//! Moves messages between a connected TCP/IPC fd and a session (libzmq's
//! stream_engine_base_t, zmtp_engine_t and raw_engine_t in one type):
//!
//! - ZMTP: greeting exchange and version negotiation (1.0 unversioned, 2.0,
//!   3.0, 3.1), the security handshake through a `Mechanism`, routing ids
//!   for old peers, heartbeats (PING/PONG with TTL and timeout), and the
//!   handshake timeout (ZMQ_HANDSHAKE_IVL).
//! - Raw (ZMQ_STREAM): bytes in, bytes out, no framing.
//! - WebSocket (ws://, libzmq's ws_engine_t): an HTTP upgrade instead of
//!   the greeting (ws_handshake.zig), whose ZWS 2.0 subprotocol picks the
//!   mechanism, then ZWS framing; ping, pong and close are WebSocket
//!   control frames. wss:// adds TLS underneath (tls.zig, -Dwss=true):
//!   its handshake comes first, then everything goes through it.
//!
//! The engine is not an actor: it lives in its session's io thread, which
//! owns it, and is driven by fd and timer events from that thread's poller.
//! "What to do with the next message" is a small state machine in each
//! direction (`next_msg` for outbound, `process_msg` for inbound), like the
//! member-function pointers in libzmq.
//! Diagrams: src/io/README.md.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const fd_ = @import("../os/fd.zig");
const Msg = @import("../core/msg.zig").Msg;
const msg_ = @import("../core/msg.zig");
const Flags = msg_.Flags;
const Metadata = @import("../core/metadata.zig");
const IoThread = @import("../actor/io_thread.zig").IoThread;
const Poller = @import("../poll/poller.zig");
const options_ = @import("../sock/options.zig");
const Options = options_.Options;
const SocketBase = @import("../sock/socket_base.zig").SocketBase;
const net = @import("../net/net.zig");
const zmtp = @import("../zmtp/zmtp.zig");
const EndpointPair = @import("endpoint.zig").EndpointPair;
const Session = @import("session.zig").Session;
const ws_handshake = @import("ws_handshake.zig");
const build_options = @import("build_options");
const WssConfig = options_.WssConfig;
/// TLS for wss://, compiled in with -Dwss=true only.
const Tls = if (build_options.wss) @import("tls.zig").Tls else opaque {};
const random = @import("../core/random.zig");

const Fd = fd_.Fd;

const handshake_timer_id = 0x40;
const heartbeat_ivl_timer_id = 0x80;
const heartbeat_timeout_timer_id = 0x81;
const heartbeat_ttl_timer_id = 0x82;

// ZMTP greeting: signature (10 bytes: 0xff, 8-byte length, 0x7f), then the
// revision; 2.0 adds the socket type (12 bytes total), 3.x the minor
// version, mechanism name and as-server flag (64 bytes).
const signature_size = 10;
const v2_greeting_size = 12;
const v3_greeting_size = 64;
const revision_pos = 10;
const minor_pos = 11;
const zmtp_1_0 = 0;
const zmtp_2_0 = 1;
const zmtp_3_x = 3;

pub const ErrorReason = Session.ErrorReason;

pub const StreamEngine = struct {
    allocator: std.mem.Allocator,
    /// Snapshot of the socket options at connect/accept time.
    options: Options,
    kind: Kind,
    s: Fd,
    handle: ?Poller.Handle = null,
    poller: ?*Poller = null,
    session: ?*Session = null,
    socket: ?*SocketBase = null,
    /// Owned strings.
    endpoint: EndpointPair,
    /// "Peer-Address" property: IP, or for IPC ":uid:gid:pid" (owned).
    peer_address: []u8,

    // Inbound: bytes read but not yet decoded.
    inpos: [*]u8 = undefined,
    insize: usize = 0,
    decoder: ?zmtp.Decoder = null,
    // Outbound: encoded bytes not yet written.
    outpos: ?[*]u8 = null,
    outsize: usize = 0,
    encoder: ?zmtp.Encoder = null,
    mechanism: ?zmtp.Mechanism = null,

    next_msg: NextMsg,
    process_msg: ProcessMsg,
    /// Properties attached to every received message.
    metadata: ?*Metadata = null,
    /// The session's pipe is full: stop reading until it drains.
    input_stopped: bool = false,
    /// Nothing to send: stop polling for writability.
    output_stopped: bool = false,
    has_handshake_timer: bool = false,
    has_ttl_timer: bool = false,
    has_timeout_timer: bool = false,
    has_heartbeat_timer: bool = false,
    plugged: bool = false,
    handshaking: bool = true,
    /// The fd was removed from the poller after a read error.
    io_error: bool = false,
    has_handshake_stage: bool,
    tx_msg: Msg = .empty(),

    // ZMTP greeting state.
    greeting_size: usize = v2_greeting_size,
    greeting_bytes_read: usize = 0,
    greeting_recv: [v3_greeting_size]u8 = undefined,
    greeting_send: [v3_greeting_size]u8 = undefined,
    /// ZMTP 1.0 peers don't send subscriptions; a PUB fakes "subscribe all".
    subscription_required: bool = false,
    heartbeat_timeout: i32 = 0,
    pong_msg: Msg = .empty(),
    routing_id_msg: Msg = .empty(),
    /// WebSocket state (kind == .ws).
    ws: ?*WsState = null,

    pub const Kind = enum { zmtp, raw, ws };

    const WsState = struct {
        client: bool,
        /// Client: the Host header and request path (owned).
        host: []u8,
        path: []u8,
        /// Client: our Sec-WebSocket-Key.
        key: [ws_handshake.key_len]u8 = undefined,
        /// The peer's handshake head as it arrives; the bytes after it are
        /// the first frames.
        in: [ws_handshake.max_head]u8 = undefined,
        in_len: usize = 0,
        /// Our request or response.
        out: [ws_handshake.max_head]u8 = undefined,
        /// The peer's close frame, echoed back before closing.
        close_msg: Msg = .empty(),
        /// wss://: the socket's TLS options (owned by the socket), and the
        /// connection's TLS once plugged.
        tls_config: ?*const WssConfig = null,
        tls: ?*Tls = null,
    };

    pub const WsConfig = struct {
        client: bool,
        host: []const u8 = "",
        path: []const u8 = "/",
        /// wss://: TLS with these options.
        tls: ?*const WssConfig = null,
    };

    const NextMsg = enum {
        routing_id_msg,
        pull_msg_from_session,
        next_handshake_command,
        pull_and_encode,
        produce_ping_message,
        produce_pong_message,
        // WebSocket close: echo the peer's close frame, then close.
        produce_close_message,
        produce_no_msg_after_close,
        close_connection_after_close,
    };

    const ProcessMsg = enum {
        process_routing_id_msg,
        push_msg_to_session,
        process_handshake_command,
        write_credential,
        decode_and_push,
        push_one_then_decode_and_push,
        push_raw_msg_to_session,
    };

    /// Takes ownership of `fd` and of the strings in `endpoint`.
    pub fn create(allocator: std.mem.Allocator, fd: Fd, options: *const Options, endpoint: EndpointPair) error{NoMem}!*StreamEngine {
        errdefer {
            allocator.free(endpoint.local);
            allocator.free(endpoint.remote);
            fd_.close(fd);
        }
        const self = allocator.create(StreamEngine) catch return error.NoMem;
        errdefer allocator.destroy(self);
        const raw = options.raw_socket;
        self.* = .{
            .allocator = allocator,
            .options = options.*,
            .kind = if (raw) .raw else .zmtp,
            .s = fd,
            .endpoint = endpoint,
            .peer_address = try net.peerAddress(allocator, fd),
            .has_handshake_stage = !raw,
            .next_msg = if (raw) .pull_msg_from_session else .routing_id_msg,
            .process_msg = if (raw) .push_raw_msg_to_session else .process_routing_id_msg,
        };
        self.options.linger.store(options.linger.load(.acquire), .release);
        if (self.options.heartbeat_interval > 0) {
            self.heartbeat_timeout = self.options.heartbeat_timeout;
            if (self.heartbeat_timeout == -1) self.heartbeat_timeout = self.options.heartbeat_interval;
        }
        fd_.setNonBlocking(fd) catch {};
        return self;
    }

    /// A ws:// engine; as `create` otherwise.
    pub fn createWs(allocator: std.mem.Allocator, fd: Fd, options: *const Options, endpoint: EndpointPair, config: WsConfig) error{NoMem}!*StreamEngine {
        const self = try create(allocator, fd, options, endpoint);
        errdefer self.destroy();
        const state = allocator.create(WsState) catch return error.NoMem;
        errdefer allocator.destroy(state);
        const host_copy = allocator.dupe(u8, config.host) catch return error.NoMem;
        errdefer allocator.free(host_copy);
        state.* = .{ .client = config.client, .host = host_copy, .path = allocator.dupe(u8, config.path) catch return error.NoMem, .tls_config = config.tls };
        self.ws = state;
        self.kind = .ws;
        self.has_handshake_stage = true;
        return self;
    }

    fn destroy(self: *StreamEngine) void {
        std.debug.assert(!self.plugged);
        if (self.ws) |st| {
            if (build_options.wss) if (st.tls) |t| t.destroy(self.allocator);
            st.close_msg.close() catch {};
            self.allocator.free(st.host);
            self.allocator.free(st.path);
            self.allocator.destroy(st);
        }
        if (self.s != fd_.retired) fd_.close(self.s);
        self.tx_msg.close() catch {};
        self.pong_msg.close() catch {};
        self.routing_id_msg.close() catch {};
        if (self.metadata) |m| m.release();
        if (self.encoder) |*e| e.deinit();
        if (self.decoder) |*d| d.deinit();
        if (self.mechanism) |*m| m.deinit();
        self.options.wipeSecrets();
        self.allocator.free(self.endpoint.local);
        self.allocator.free(self.endpoint.remote);
        self.allocator.free(self.peer_address);
        self.allocator.destroy(self);
    }

    pub fn hasHandshakeStage(self: *const StreamEngine) bool {
        return self.has_handshake_stage;
    }

    pub fn getEndpoint(self: *const StreamEngine) EndpointPair {
        return self.endpoint;
    }

    pub fn plug(self: *StreamEngine, io_thread: *IoThread, session: *Session) void {
        std.debug.assert(!self.plugged and self.session == null);
        self.plugged = true;
        self.session = session;
        self.socket = session.getSocket();
        self.poller = &io_thread.poller;
        self.handle = self.poller.?.addFd(self.s, self.sink()) catch @panic("out of memory");
        self.io_error = false;
        switch (self.kind) {
            .zmtp => self.plugZmtp(),
            .raw => self.plugRaw(),
            .ws => self.plugWs(),
        }
    }

    fn unplug(self: *StreamEngine) void {
        std.debug.assert(self.plugged);
        self.plugged = false;
        const p = self.poller.?;
        inline for (.{
            .{ "has_handshake_timer", handshake_timer_id },
            .{ "has_ttl_timer", heartbeat_ttl_timer_id },
            .{ "has_timeout_timer", heartbeat_timeout_timer_id },
            .{ "has_heartbeat_timer", heartbeat_ivl_timer_id },
        }) |t| {
            if (@field(self, t[0])) {
                p.cancelTimer(self.sink(), t[1]);
                @field(self, t[0]) = false;
            }
        }
        if (!self.io_error) p.rmFd(self.handle.?);
        self.handle = null;
        self.poller = null;
        self.session = null;
    }

    /// Called by the session when it goes away.
    pub fn terminate(self: *StreamEngine) void {
        self.unplug();
        self.destroy();
    }

    // --- poller events --------------------------------------------------------

    fn sink(self: *StreamEngine) Poller.Sink {
        return .{ .ptr = self, .vtable = &sink_vtable };
    }

    const sink_vtable: Poller.Sink.VTable = .{ .inEvent = inEventThunk, .outEvent = outEventThunk, .timerEvent = timerEventThunk };

    fn inEventThunk(ptr: *anyopaque) void {
        const self: *StreamEngine = @ptrCast(@alignCast(ptr));
        _ = self.inEvent();
    }

    fn outEventThunk(ptr: *anyopaque) void {
        const self: *StreamEngine = @ptrCast(@alignCast(ptr));
        self.outEvent();
    }

    fn timerEventThunk(ptr: *anyopaque, id: i32) void {
        const self: *StreamEngine = @ptrCast(@alignCast(ptr));
        self.timerEvent(id);
    }

    fn setPollin(self: *StreamEngine) void {
        self.poller.?.setPollin(self.handle.?);
    }
    fn resetPollin(self: *StreamEngine) void {
        self.poller.?.resetPollin(self.handle.?);
    }
    fn setPollout(self: *StreamEngine) void {
        self.poller.?.setPollout(self.handle.?);
    }
    fn resetPollout(self: *StreamEngine) void {
        self.poller.?.resetPollout(self.handle.?);
    }
    fn addTimer(self: *StreamEngine, timeout: i32, id: i32) void {
        self.poller.?.addTimer(@intCast(timeout), self.sink(), id) catch @panic("out of memory");
    }
    fn cancelTimer(self: *StreamEngine, id: i32) void {
        self.poller.?.cancelTimer(self.sink(), id);
    }

    /// Returns false if the engine was destroyed.
    fn inEvent(self: *StreamEngine) bool {
        std.debug.assert(!self.io_error);

        if (self.handshaking) {
            if (!self.handshake()) return false;
            self.handshaking = false;
            // No security handshake (ZMTP < 3.0): ready right away.
            if (self.mechanism == null and self.has_handshake_stage) {
                self.session.?.engineReady();
                if (self.has_handshake_timer) {
                    self.cancelTimer(handshake_timer_id);
                    self.has_handshake_timer = false;
                }
            }
        }

        const decoder = &self.decoder.?;

        // The session can't take more; leave the fd alone until it can.
        if (self.input_stopped) {
            self.poller.?.rmFd(self.handle.?);
            self.io_error = true;
            return true;
        }

        if (self.insize == 0) {
            const buf = decoder.getBuffer();
            const n = self.read(buf) catch |e| {
                if (e == error.Again) return true;
                self.fail(.connection);
                return false;
            };
            self.inpos = buf.ptr;
            self.insize = n;
            decoder.resizeBuffer(n);
        }

        var result: err.Error!void = {};
        while (self.insize > 0) {
            var processed: usize = 0;
            const ready = decoder.decode(self.inpos[0..self.insize], &processed);
            std.debug.assert(processed <= self.insize);
            self.inpos += processed;
            self.insize -= processed;
            const got = ready catch |e| {
                result = e;
                break;
            };
            if (!got) break;
            result = self.processMsg(decoder.msg());
            if (result) |_| {} else |_| break;
        }

        if (result) |_| {} else |e| {
            if (e != error.Again and !self.endpoint.clash()) {
                self.fail(.protocol);
                return false;
            }
            self.input_stopped = true;
            self.resetPollin();
        }

        self.session.?.flush();
        // wss://: records TLS already decrypted wait inside it, invisible to
        // poll; take them now.
        if (!self.input_stopped and self.insize == 0) {
            if (build_options.wss) if (self.tls()) |t| if (t.pending()) return self.inEvent();
        }
        return true;
    }

    fn outEvent(self: *StreamEngine) void {
        std.debug.assert(!self.io_error);

        // wss://: the TLS handshake drives writability until it is done.
        if (build_options.wss) if (self.ws) |st| if (st.tls) |t| if (!t.established) {
            _ = self.tlsStep();
            return;
        };

        // Out of encoded bytes: encode more messages, up to a batch.
        if (self.outsize == 0) {
            const encoder = if (self.encoder) |*e| e else {
                // Still sending the greeting from greeting_send.
                std.debug.assert(self.handshaking);
                return;
            };
            self.outpos = null;
            self.outsize = encoder.encode(&self.outpos, 0);

            const batch: usize = @intCast(self.options.out_batch_size);
            while (self.outsize < batch) {
                self.nextMsg(&self.tx_msg) catch |e| {
                    if (e == error.ConnReset) return;
                    break;
                };
                encoder.loadMsg(&self.tx_msg);
                var bufptr: ?[*]u8 = if (self.outpos) |p| p + self.outsize else null;
                const n = encoder.encode(&bufptr, batch - self.outsize);
                std.debug.assert(n > 0);
                if (self.outpos == null) self.outpos = bufptr;
                self.outsize += n;
            }

            // Nothing to send: stop polling for POLLOUT.
            if (self.outsize == 0) {
                self.output_stopped = true;
                self.resetPollout();
                return;
            }
        }

        // A write error is detected (and handled) by the next read.
        const n = self.write(self.outpos.?[0..self.outsize]) catch {
            self.resetPollout();
            return;
        };
        self.outpos.? += n;
        self.outsize -= n;

        // During the handshake only the greeting goes out; wait for the
        // peer's greeting before polling for writability again.
        if (self.handshaking and self.outsize == 0) self.resetPollout();
    }

    /// The session has messages to send.
    pub fn restartOutput(self: *StreamEngine) void {
        if (self.io_error) return;
        if (self.output_stopped) {
            self.setPollout();
            self.output_stopped = false;
        }
        // Speculative write: often the socket is writable and this avoids
        // a poll round trip.
        self.outEvent();
    }

    /// The session's pipe has room again. Returns false if the engine was
    /// destroyed.
    pub fn restartInput(self: *StreamEngine) bool {
        std.debug.assert(self.input_stopped);
        const decoder = &self.decoder.?;

        var result = self.processMsg(decoder.msg());
        if (result) |_| {} else |e| {
            if (e == error.Again) {
                self.session.?.flush();
            } else {
                self.fail(.protocol);
                return false;
            }
            return true;
        }

        while (self.insize > 0) {
            var processed: usize = 0;
            const ready = decoder.decode(self.inpos[0..self.insize], &processed);
            std.debug.assert(processed <= self.insize);
            self.inpos += processed;
            self.insize -= processed;
            const got = ready catch |e| {
                result = e;
                break;
            };
            if (!got) break;
            result = self.processMsg(decoder.msg());
            if (result) |_| {} else |_| break;
        }

        if (result) |_| {} else |e| {
            if (e == error.Again) {
                self.session.?.flush();
                return true;
            }
        }
        if (self.io_error) {
            self.fail(.connection);
            return false;
        }
        if (result) |_| {} else |_| {
            self.fail(.protocol);
            return false;
        }

        self.input_stopped = false;
        self.setPollin();
        self.session.?.flush();
        // Speculative read.
        return self.inEvent();
    }

    /// A ZAP reply arrived.
    pub fn zapMsgAvailable(self: *StreamEngine) void {
        const m = &self.mechanism.?;
        m.zapMsgAvailable() catch {
            self.fail(.protocol);
            return;
        };
        if (self.input_stopped and !self.restartInput()) return;
        if (self.output_stopped) self.restartOutput();
    }

    // --- outbound / inbound state machines -----------------------------------

    fn nextMsg(self: *StreamEngine, msg: *Msg) err.Error!void {
        switch (self.next_msg) {
            .routing_id_msg => {
                try msg.initBuffer(self.options.routingId());
                self.next_msg = .pull_msg_from_session;
            },
            .pull_msg_from_session => try self.session.?.pullMsg(msg),
            .next_handshake_command => try self.nextHandshakeCommand(msg),
            .pull_and_encode => try self.pullAndEncode(msg),
            .produce_ping_message => try self.producePingMessage(msg),
            .produce_pong_message => try self.producePongMessage(msg),
            .produce_close_message => {
                msg.move(&self.ws.?.close_msg) catch unreachable;
                self.next_msg = .produce_no_msg_after_close;
            },
            .produce_no_msg_after_close => {
                // Let the close frame go out first.
                self.next_msg = .close_connection_after_close;
                return error.Again;
            },
            .close_connection_after_close => {
                self.fail(.connection);
                return error.ConnReset;
            },
        }
    }

    fn processMsg(self: *StreamEngine, msg: *Msg) err.Error!void {
        switch (self.process_msg) {
            .process_routing_id_msg => try self.processRoutingIdMsg(msg),
            .push_msg_to_session => {
                // Bare ZWS2.0 (no mechanism): control frames still need answers.
                if (self.kind == .ws and (msg.isPing() or msg.isPong() or msg.isCloseCmd())) return self.wsProcessControl(msg);
                try self.session.?.pushMsg(msg);
            },
            .process_handshake_command => try self.processHandshakeCommand(msg),
            .write_credential => try self.writeCredential(msg),
            .decode_and_push => try self.decodeAndPush(msg),
            .push_one_then_decode_and_push => {
                try self.session.?.pushMsg(msg);
                self.process_msg = .decode_and_push;
            },
            .push_raw_msg_to_session => try self.pushRawMsgToSession(msg),
        }
    }

    fn nextHandshakeCommand(self: *StreamEngine, msg: *Msg) err.Error!void {
        const m = &self.mechanism.?;
        switch (m.status()) {
            .ready => {
                self.mechanismReady();
                return self.pullAndEncode(msg);
            },
            .@"error" => return error.Proto,
            .handshaking => {
                try m.nextHandshakeCommand(msg);
                msg.setFlags(Flags.command);
            },
        }
    }

    fn processHandshakeCommand(self: *StreamEngine, msg: *Msg) err.Error!void {
        const m = &self.mechanism.?;
        try m.processHandshakeCommand(msg);
        switch (m.status()) {
            .ready => self.mechanismReady(),
            .@"error" => return error.Proto,
            .handshaking => {},
        }
        if (self.output_stopped) self.restartOutput();
    }

    /// The security handshake finished.
    fn mechanismReady(self: *StreamEngine) void {
        if (self.options.heartbeat_interval > 0 and !self.has_heartbeat_timer) {
            self.addTimer(self.options.heartbeat_interval, heartbeat_ivl_timer_id);
            self.has_heartbeat_timer = true;
        }

        const session = self.session.?;
        if (self.has_handshake_stage) session.engineReady();

        var flush_session = false;
        if (self.options.recv_routing_id) {
            var routing_id: Msg = .empty();
            self.mechanism.?.peerRoutingId(&routing_id) catch @panic("out of memory");
            session.pushMsg(&routing_id) catch |e| {
                routing_id.close() catch {};
                if (e == error.Again) return;
                unreachable;
            };
            flush_session = true;
        }
        if (self.options.router_notify & c.ZMQ_NOTIFY_CONNECT != 0) {
            var notification: Msg = .empty();
            session.pushMsg(&notification) catch |e| {
                if (e == error.Again) return;
                unreachable;
            };
            flush_session = true;
        }
        if (flush_session) session.flush();

        self.next_msg = .pull_and_encode;
        self.process_msg = .write_credential;

        // Peer-Address, __fd, plus what the mechanism learned (ZAP user
        // properties, ZMTP Socket-Type/Routing-Id/X-*).
        std.debug.assert(self.metadata == null);
        var fd_buf: [16]u8 = undefined;
        var own_props: [2]Metadata.Property = undefined;
        self.metadata = self.mechanism.?.buildMetadata(self.ownProperties(&own_props, &fd_buf)) catch @panic("out of memory");

        if (self.has_handshake_timer) {
            self.cancelTimer(handshake_timer_id);
            self.has_handshake_timer = false;
        }
        self.socket.?.eventValue(c.ZMQ_EVENT_HANDSHAKE_SUCCEEDED, self.endpoint, 0);
    }

    /// The engine's own message properties: Peer-Address and __fd (the
    /// latter for zmq_msg_get(ZMQ_SRCFD)); none if the peer is unknown.
    fn ownProperties(self: *StreamEngine, out: *[2]Metadata.Property, fd_buf: *[16]u8) []const Metadata.Property {
        if (self.peer_address.len == 0) return out[0..0];
        out[0] = .{ .name = c.ZMQ_MSG_PROPERTY_PEER_ADDRESS, .value = self.peer_address };
        out[1] = .{ .name = "__fd", .value = std.fmt.bufPrint(fd_buf, "{d}", .{self.s}) catch unreachable };
        return out;
    }

    /// First message after the handshake: deliver the ZAP user id, if any,
    /// as a credential message ahead of the data.
    fn writeCredential(self: *StreamEngine, msg: *Msg) err.Error!void {
        const credential = self.mechanism.?.getUserId();
        if (credential.len > 0) {
            var cred: Msg = undefined;
            try cred.initBuffer(credential);
            cred.setFlags(Flags.credential);
            self.session.?.pushMsg(&cred) catch |e| {
                cred.close() catch {};
                return e;
            };
        }
        self.process_msg = .decode_and_push;
        return self.decodeAndPush(msg);
    }

    fn pullAndEncode(self: *StreamEngine, msg: *Msg) err.Error!void {
        try self.session.?.pullMsg(msg);
        try self.mechanism.?.encode(msg);
    }

    fn decodeAndPush(self: *StreamEngine, msg: *Msg) err.Error!void {
        // WebSocket control frames bypass the mechanism.
        const ws_control = self.kind == .ws and (msg.isPing() or msg.isPong() or msg.isCloseCmd());
        if (ws_control) self.wsProcessControl(msg) else try self.mechanism.?.decode(msg);

        // Any traffic proves the peer is alive.
        if (self.has_timeout_timer) {
            self.has_timeout_timer = false;
            self.cancelTimer(heartbeat_timeout_timer_id);
        }
        if (self.has_ttl_timer) {
            self.has_ttl_timer = false;
            self.cancelTimer(heartbeat_ttl_timer_id);
        }

        // As in libzmq, a malformed command is passed on, not an error.
        if (msg.flags & Flags.command != 0 and !ws_control) self.processCommandMessage(msg) catch {};
        if (self.metadata) |m| msg.setMetadata(m);
        self.session.?.pushMsg(msg) catch |e| {
            if (e == error.Again) self.process_msg = .push_one_then_decode_and_push;
            return e;
        };
    }

    fn pushRawMsgToSession(self: *StreamEngine, msg: *Msg) err.Error!void {
        if (self.metadata) |m| {
            if (msg.metadata != m) msg.setMetadata(m);
        }
        return self.session.?.pushMsg(msg);
    }

    /// The connection is dead (or the peer misbehaved): tell the socket
    /// and the session, and free the engine.
    fn fail(self: *StreamEngine, reason_in: ErrorReason) void {
        var reason = reason_in;
        const session = self.session.?;
        const socket = self.socket.?;

        // ZMQ_STREAM: an empty message tells the application the peer left.
        if (self.kind == .raw and self.options.raw_socket and self.options.raw_notify) {
            var terminator: Msg = .empty();
            self.pushRawMsgToSession(&terminator) catch {};
            terminator.close() catch {};
        }

        if (self.options.router_notify & c.ZMQ_NOTIFY_DISCONNECT != 0 and !self.handshaking) {
            // Drop a half-pushed message so the notification is a whole one.
            session.rollback();
            var notification: Msg = .empty();
            session.pushMsg(&notification) catch {};
        }

        const mech_handshaking = if (self.mechanism) |*m| m.status() == .handshaking else true;
        if (reason != .protocol and mech_handshaking) {
            socket.eventValue(c.ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL, self.endpoint, @intCast(err.errno()));
            // ZMQ_RECONNECT_STOP_HANDSHAKE_FAILED: don't reconnect.
            if (self.options.reconnect_stop & c.ZMQ_RECONNECT_STOP_HANDSHAKE_FAILED != 0) reason = .protocol;
        }

        socket.eventValue(c.ZMQ_EVENT_DISCONNECTED, self.endpoint, @intCast(self.s));
        session.flush();
        const handshaked = !self.handshaking and !(if (self.mechanism) |*m| m.status() == .handshaking else false);
        self.unplug();
        // The session may launch a new connecter, which reads our options
        // through its own copy; nothing references the engine any more.
        session.engineError(handshaked, reason);
        self.destroy();
    }

    fn setHandshakeTimer(self: *StreamEngine) void {
        std.debug.assert(!self.has_handshake_timer);
        if (self.options.handshake_ivl > 0) {
            self.addTimer(self.options.handshake_ivl, handshake_timer_id);
            self.has_handshake_timer = true;
        }
    }

    fn timerEvent(self: *StreamEngine, id: i32) void {
        switch (id) {
            handshake_timer_id => {
                self.has_handshake_timer = false;
                // Handshake took too long.
                err.setErrno(c.ETIMEDOUT);
                self.fail(.timeout);
            },
            heartbeat_ivl_timer_id => {
                self.next_msg = .produce_ping_message;
                self.outEvent();
                self.addTimer(self.options.heartbeat_interval, heartbeat_ivl_timer_id);
            },
            heartbeat_ttl_timer_id => {
                self.has_ttl_timer = false;
                self.fail(.timeout);
            },
            heartbeat_timeout_timer_id => {
                self.has_timeout_timer = false;
                self.fail(.timeout);
            },
            else => unreachable,
        }
    }

    /// Reads into `buf`; an orderly shutdown by the peer is error.Pipe.
    fn read(self: *StreamEngine, buf: []u8) err.Error!usize {
        if (build_options.wss) if (self.tls()) |t| return t.read(buf);
        const n = try net.read(self.s, buf);
        if (n == 0) {
            err.setErrno(c.EPIPE);
            return error.Pipe;
        }
        return n;
    }

    /// Writes from `buf`; returns 0 if the socket buffer is full.
    fn write(self: *StreamEngine, buf: []const u8) err.Error!usize {
        if (build_options.wss) if (self.tls()) |t| return t.write(buf);
        return net.write(self.s, buf);
    }

    /// The connection's TLS (wss://), once established.
    fn tls(self: *StreamEngine) ?*Tls {
        if (!build_options.wss) return null;
        const st = self.ws orelse return null;
        const t = st.tls orelse return null;
        return if (t.established) t else null;
    }

    // --- mechanism host -------------------------------------------------------

    fn host(self: *StreamEngine) zmtp.Host {
        return .{ .ptr = self, .vtable = &host_vtable };
    }

    const host_vtable: zmtp.Host.VTable = .{
        .zapConnect = hostZapConnect,
        .writeZapMsg = hostWriteZapMsg,
        .readZapMsg = hostReadZapMsg,
        .peerAddress = hostPeerAddress,
        .eventHandshakeFailedNoDetail = hostEventNoDetail,
        .eventHandshakeFailedProtocol = hostEventProtocol,
        .eventHandshakeFailedAuth = hostEventAuth,
    };

    fn fromHost(ptr: *anyopaque) *StreamEngine {
        return @ptrCast(@alignCast(ptr));
    }
    fn hostZapConnect(ptr: *anyopaque) err.Error!void {
        return fromHost(ptr).session.?.zapConnect();
    }
    fn hostWriteZapMsg(ptr: *anyopaque, m: *Msg) err.Error!void {
        return fromHost(ptr).session.?.writeZapMsg(m);
    }
    fn hostReadZapMsg(ptr: *anyopaque, m: *Msg) err.Error!void {
        return fromHost(ptr).session.?.readZapMsg(m);
    }
    fn hostPeerAddress(ptr: *anyopaque) []const u8 {
        return fromHost(ptr).peer_address;
    }
    fn hostEventNoDetail(ptr: *anyopaque, errno: c_int) void {
        const self = fromHost(ptr);
        self.socket.?.eventValue(c.ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL, self.endpoint, @intCast(errno));
    }
    fn hostEventProtocol(ptr: *anyopaque, code: c_int) void {
        const self = fromHost(ptr);
        self.socket.?.eventValue(c.ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL, self.endpoint, @intCast(code));
    }
    fn hostEventAuth(ptr: *anyopaque, status_code: c_int) void {
        const self = fromHost(ptr);
        self.socket.?.eventValue(c.ZMQ_EVENT_HANDSHAKE_FAILED_AUTH, self.endpoint, @intCast(status_code));
    }

    // --- raw (ZMQ_STREAM) ------------------------------------------------------

    fn plugRaw(self: *StreamEngine) void {
        self.encoder = zmtp.Encoder.init(self.allocator, .raw, @intCast(self.options.out_batch_size)) catch @panic("out of memory");
        self.decoder = zmtp.Decoder.init(self.allocator, .raw, @intCast(self.options.in_batch_size), self.options.maxmsgsize, self.options.zero_copy) catch @panic("out of memory");
        self.next_msg = .pull_msg_from_session;
        self.process_msg = .push_raw_msg_to_session;
        self.handshaking = false;

        var fd_buf: [16]u8 = undefined;
        var own_props: [2]Metadata.Property = undefined;
        const props = self.ownProperties(&own_props, &fd_buf);
        if (props.len > 0) self.metadata = Metadata.create(self.allocator, props) catch @panic("out of memory");

        // ZMQ_STREAM: an empty message announces the new peer.
        if (self.options.raw_notify) {
            var connector: Msg = .empty();
            self.pushRawMsgToSession(&connector) catch {};
            connector.close() catch {};
            self.session.?.flush();
        }

        self.setPollin();
        self.setPollout();
        // Speculative read.
        _ = self.inEvent();
    }

    // --- ZMTP ------------------------------------------------------------------

    fn plugZmtp(self: *StreamEngine) void {
        self.setHandshakeTimer();

        // Send the signature: 0xff, 8-byte length (routing id + 1, for
        // ZMTP 1.0 peers), 0x7f. The rest of the greeting depends on what
        // the peer sends.
        self.outpos = &self.greeting_send;
        self.greeting_send[0] = 0xff;
        std.mem.writeInt(u64, self.greeting_send[1..9], @as(u64, self.options.routing_id_size) + 1, .big);
        self.greeting_send[9] = 0x7f;
        self.outsize = signature_size;

        self.setPollin();
        self.setPollout();
        // Speculative read: the peer's greeting may already be here.
        _ = self.inEvent();
    }

    /// Runs until the protocol version is known and the codecs are set up.
    /// Returns false while waiting for more of the greeting, or if the
    /// engine was destroyed.
    fn handshake(self: *StreamEngine) bool {
        if (self.kind == .raw) return true;
        if (self.kind == .ws) return self.wsHandshake();
        std.debug.assert(self.greeting_bytes_read < self.greeting_size);
        const unversioned = self.receiveGreeting() orelse return false;
        const ok = if (unversioned)
            self.handshakeV1Unversioned()
        else switch (self.greeting_recv[revision_pos]) {
            zmtp_1_0 => self.handshakeV1(),
            zmtp_2_0 => self.handshakeV2(),
            zmtp_3_x => if (self.greeting_recv[minor_pos] == 0) self.handshakeV3(.v2, true) else self.handshakeV3(.v3_1, false),
            // Newer revisions talk 3.1 to us.
            else => self.handshakeV3(.v3_1, false),
        };
        if (!ok) return false;
        // Flush the remainder of our greeting / pending output.
        if (self.outsize == 0) self.setPollout();
        return true;
    }

    /// Reads the peer's greeting. Returns null while incomplete (or if the
    /// engine failed), else whether the peer is an unversioned 1.0 peer.
    fn receiveGreeting(self: *StreamEngine) ?bool {
        while (self.greeting_bytes_read < self.greeting_size) {
            const n = self.read(self.greeting_recv[self.greeting_bytes_read..self.greeting_size]) catch |e| {
                if (e != error.Again) self.fail(.connection);
                return null;
            };
            self.greeting_bytes_read += n;

            // A ZMTP 1.0 peer starts with a short frame length, not 0xff.
            if (self.greeting_recv[0] != 0xff) return true;
            if (self.greeting_bytes_read < signature_size) continue;
            // Versioned peers set the low bit of the signature's last byte.
            if (self.greeting_recv[9] & 0x01 == 0) return true;
            self.receiveGreetingVersioned();
        }
        return false;
    }

    /// Sends the rest of our greeting as the peer's version becomes known.
    fn receiveGreetingVersioned(self: *StreamEngine) void {
        const base: [*]u8 = &self.greeting_send;
        // Signature fully sent or queued: add our major version.
        if (self.outpos.? + self.outsize == base + signature_size) {
            if (self.outsize == 0) self.setPollout();
            self.outpos.?[self.outsize] = 3;
            self.outsize += 1;
        }
        if (self.greeting_bytes_read > signature_size and self.outpos.? + self.outsize == base + signature_size + 1) {
            if (self.outsize == 0) self.setPollout();
            const revision = self.greeting_recv[revision_pos];
            if (revision == zmtp_1_0 or revision == zmtp_2_0) {
                // Old peer: finish a 2.0 greeting with our socket type.
                self.outpos.?[self.outsize] = @intCast(self.options.type);
                self.outsize += 1;
            } else {
                // 3.1: minor version, mechanism (20 bytes), as-server and filler.
                const out = self.outpos.?;
                out[self.outsize] = 1;
                self.outsize += 1;
                @memset(out[self.outsize .. self.outsize + 52], 0);
                const name = zmtp.mechanismName(self.options.mechanism);
                @memcpy(out[self.outsize .. self.outsize + name.len], name);
                self.outsize += 20;
                out[self.outsize] = @intFromBool(self.options.as_server);
                self.outsize += 32;
                self.greeting_size = v3_greeting_size;
            }
        }
    }

    fn handshakeV1Unversioned(self: *StreamEngine) bool {
        // ZMTP 1.0 can't carry security; refuse rather than skip ZAP.
        if (self.session.?.zapEnabled()) {
            self.fail(.protocol);
            return false;
        }
        self.encoder = zmtp.Encoder.init(self.allocator, .v1, @intCast(self.options.out_batch_size)) catch @panic("out of memory");
        self.decoder = zmtp.Decoder.init(self.allocator, .v1, @intCast(self.options.in_batch_size), self.options.maxmsgsize, self.options.zero_copy) catch @panic("out of memory");

        // We already sent the signature, which a 1.0 peer reads as a frame
        // header for our routing id: send the routing id body now, framed
        // the same way (1 or 9 byte length, then flags) and skip the header.
        const header_size: usize = if (@as(usize, self.options.routing_id_size) + 1 >= 255) 10 else 2;
        var tmp: [10]u8 = undefined;
        var bufferp: ?[*]u8 = &tmp;
        self.routing_id_msg.close() catch {};
        self.routing_id_msg.initBuffer(self.options.routingId()) catch @panic("out of memory");
        const encoder = &self.encoder.?;
        encoder.loadMsg(&self.routing_id_msg);
        const n = encoder.encode(&bufferp, header_size);
        std.debug.assert(n == header_size);

        // The bytes we read as a greeting are the peer's first frame.
        self.inpos = &self.greeting_recv;
        self.insize = self.greeting_bytes_read;

        // 1.0 peers don't send subscriptions; a PUB must send everything.
        if (self.options.type == c.ZMQ_PUB or self.options.type == c.ZMQ_XPUB) self.subscription_required = true;

        // The routing id is already being sent.
        self.next_msg = .pull_msg_from_session;
        self.process_msg = .process_routing_id_msg;
        return true;
    }

    fn handshakeV1(self: *StreamEngine) bool {
        if (self.session.?.zapEnabled()) {
            self.fail(.protocol);
            return false;
        }
        self.encoder = zmtp.Encoder.init(self.allocator, .v1, @intCast(self.options.out_batch_size)) catch @panic("out of memory");
        self.decoder = zmtp.Decoder.init(self.allocator, .v1, @intCast(self.options.in_batch_size), self.options.maxmsgsize, self.options.zero_copy) catch @panic("out of memory");
        return true;
    }

    fn handshakeV2(self: *StreamEngine) bool {
        if (self.session.?.zapEnabled()) {
            self.fail(.protocol);
            return false;
        }
        self.encoder = zmtp.Encoder.init(self.allocator, .v2, @intCast(self.options.out_batch_size)) catch @panic("out of memory");
        self.decoder = zmtp.Decoder.init(self.allocator, .v2, @intCast(self.options.in_batch_size), self.options.maxmsgsize, self.options.zero_copy) catch @panic("out of memory");
        return true;
    }

    /// ZMTP 3.0 encodes subscriptions as data frames (`downgrade_sub`),
    /// 3.1 as SUBSCRIBE/CANCEL commands.
    fn handshakeV3(self: *StreamEngine, encoder_kind: zmtp.Encoder.Kind, downgrade_sub: bool) bool {
        self.encoder = zmtp.Encoder.init(self.allocator, encoder_kind, @intCast(self.options.out_batch_size)) catch @panic("out of memory");
        self.decoder = zmtp.Decoder.init(self.allocator, .v2, @intCast(self.options.in_batch_size), self.options.maxmsgsize, self.options.zero_copy) catch @panic("out of memory");

        const ours = zmtp.mechanismName(self.options.mechanism);
        var expected: [20]u8 = @splat(0);
        @memcpy(expected[0..ours.len], ours);
        if (!std.mem.eql(u8, self.greeting_recv[12..32], &expected)) {
            self.socket.?.eventValue(c.ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL, self.endpoint, c.ZMQ_PROTOCOL_ERROR_ZMTP_MECHANISM_MISMATCH);
            self.fail(.protocol);
            return false;
        }
        self.initMechanism(downgrade_sub);
        return true;
    }

    fn initMechanism(self: *StreamEngine, downgrade_sub: bool) void {
        const o = &self.options;
        const kind: zmtp.MechanismKind = switch (o.mechanism) {
            c.ZMQ_NULL => .null,
            c.ZMQ_PLAIN => if (o.as_server) .plain_server else .plain_client,
            c.ZMQ_CURVE => if (o.as_server) .curve_server else .curve_client,
            else => unreachable, // options only select mechanisms we build
        };
        var app_metadata: [options_.max_app_metadata / 3]options_.Property = undefined;
        self.mechanism = zmtp.Mechanism.init(self.allocator, kind, .{
            .socket_type = o.type,
            .routing_id = o.routingId(),
            .recv_routing_id = o.recv_routing_id,
            .zap_domain = o.zapDomain(),
            .zap_enforce_domain = o.zap_enforce_domain,
            .as_server = o.as_server,
            .plain_username = o.plainUsername(),
            .plain_password = o.plainPassword(),
            .curve_public_key = o.curve_public_key,
            .curve_secret_key = o.curve_secret_key,
            .curve_server_key = o.curve_server_key,
            .downgrade_sub = downgrade_sub,
            .app_metadata = o.appMetadata(&app_metadata),
        }, self.host()) catch @panic("out of memory");
        self.next_msg = .next_handshake_command;
        self.process_msg = .process_handshake_command;
    }

    // --- WebSocket ---------------------------------------------------------------

    fn wsMechanism(self: *const StreamEngine) ws_handshake.Mechanism {
        return switch (self.options.mechanism) {
            c.ZMQ_NULL => .null,
            c.ZMQ_PLAIN => .plain,
            c.ZMQ_CURVE => .curve,
            else => unreachable, // options only select mechanisms we build
        };
    }

    fn plugWs(self: *StreamEngine) void {
        self.setHandshakeTimer();
        const st = self.ws.?;
        self.setPollin();
        if (build_options.wss) if (st.tls_config) |cfg| {
            // TLS first; the HTTP upgrade follows once it is established.
            st.tls = @import("tls.zig").Tls.create(self.allocator, self.s, st.client, cfg) catch {
                self.fail(.protocol);
                return;
            };
            // The client speaks first.
            if (st.client and self.tlsStep() != .pending) return;
            _ = self.inEvent();
            return;
        };
        if (st.client and !self.wsSendRequest()) return;
        // Speculative read.
        _ = self.inEvent();
    }

    /// Queues the client's upgrade request. False if the engine failed.
    fn wsSendRequest(self: *StreamEngine) bool {
        const st = self.ws.?;
        st.key = ws_handshake.newKey(@bitCast(random.int(u128)));
        const request = ws_handshake.writeRequest(&st.out, st.path, st.host, &st.key, ws_handshake.offered(self.wsMechanism())) catch {
            // A path too long for the request buffer.
            self.fail(.protocol);
            return false;
        };
        self.outpos = request.ptr;
        self.outsize = request.len;
        self.setPollout();
        return true;
    }

    const TlsProgress = enum { established, pending, failed };

    /// Advances the TLS handshake of wss://; once done, a client sends its
    /// upgrade request. `.failed`: the engine is gone.
    fn tlsStep(self: *StreamEngine) TlsProgress {
        if (!build_options.wss) unreachable;
        const st = self.ws.?;
        const step = st.tls.?.handshake() catch {
            self.socket.?.eventValue(c.ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL, self.endpoint, c.ZMQ_PROTOCOL_ERROR_WS_UNSPECIFIED);
            self.fail(.connection);
            return .failed;
        };
        switch (step) {
            .want_read => {
                self.resetPollout();
                return .pending;
            },
            .want_write => {
                self.setPollout();
                return .pending;
            },
            .done => {
                self.resetPollout();
                if (st.client and !self.wsSendRequest()) return .failed;
                return .established;
            },
        }
    }

    /// Reads the peer's upgrade request (server) or response (client).
    /// Returns false while it is incomplete, or if the engine failed.
    fn wsHandshake(self: *StreamEngine) bool {
        const st = self.ws.?;
        if (build_options.wss) if (st.tls) |t| if (!t.established) {
            if (self.tlsStep() != .established) return false;
        };
        // TLS may hold more than one read takes, which poll won't report:
        // read until the head is complete or nothing is left.
        const end = while (true) {
            if (st.in_len == st.in.len) return self.wsHandshakeFailed();
            const n = self.read(st.in[st.in_len..]) catch |e| {
                if (e != error.Again) self.fail(.connection);
                return false;
            };
            st.in_len += n;
            if (ws_handshake.headEnd(st.in[0..st.in_len])) |end| break end;
        };
        const head = st.in[0..end];
        const protocol = if (st.client)
            ws_handshake.parseResponse(head, &st.key, self.wsMechanism()) catch return self.wsHandshakeFailed()
        else blk: {
            const request = ws_handshake.parseRequest(head, self.wsMechanism()) catch return self.wsHandshakeFailed();
            const response = ws_handshake.writeResponse(&st.out, &ws_handshake.acceptKey(request.key), request.protocol) catch unreachable;
            self.outpos = response.ptr;
            self.outsize = response.len;
            break :blk request.protocol;
        };

        // Bytes after the head are the peer's first frames.
        self.inpos = st.in[end..].ptr;
        self.insize = st.in_len - end;
        self.encoder = zmtp.Encoder.init(self.allocator, if (st.client) .ws_masked else .ws, @intCast(self.options.out_batch_size)) catch @panic("out of memory");
        self.decoder = zmtp.Decoder.init(self.allocator, if (st.client) .ws else .ws_masked, @intCast(self.options.in_batch_size), self.options.maxmsgsize, self.options.zero_copy) catch @panic("out of memory");

        if (protocol == .zws) {
            // No mechanism: each side sends its routing id first.
            self.next_msg = .routing_id_msg;
            self.process_msg = .process_routing_id_msg;
            if (self.options.heartbeat_interval > 0 and !self.has_heartbeat_timer) {
                self.addTimer(self.options.heartbeat_interval, heartbeat_ivl_timer_id);
                self.has_heartbeat_timer = true;
            }
            self.socket.?.eventValue(c.ZMQ_EVENT_HANDSHAKE_SUCCEEDED, self.endpoint, 0);
        } else {
            // Subscriptions as 0x01/0x00 + topic data, as over WebSocket
            // without CURVE. libzmq's CURVE sends them as SUBSCRIBE commands
            // here, which its own WebSocket engine never recognises: its XPUB
            // misses its SUB's subscriptions. Every XPUB takes the data form.
            self.initMechanism(true);
        }
        self.setPollout();
        return true;
    }

    /// Where outbound messages come from after a WebSocket ping or pong:
    /// through the mechanism, or straight from the session with bare ZWS2.0
    /// (libzmq's ws engine assumes a mechanism here).
    fn wsNextAfterControl(self: *const StreamEngine) NextMsg {
        return if (self.mechanism == null) .pull_msg_from_session else .pull_and_encode;
    }

    fn wsHandshakeFailed(self: *StreamEngine) bool {
        self.socket.?.eventValue(c.ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL, self.endpoint, c.ZMQ_PROTOCOL_ERROR_WS_UNSPECIFIED);
        self.fail(.protocol);
        return false;
    }

    /// A ping is answered with a pong; a close frame is echoed, then the
    /// connection closes.
    fn wsProcessControl(self: *StreamEngine, msg: *Msg) void {
        // restartOutput, not outEvent: the close takes a second writable
        // event (echo, then close the connection), and writability may not
        // be polled while there is nothing to send.
        if (msg.isPing()) {
            self.next_msg = .produce_pong_message;
            self.restartOutput();
        } else if (msg.isCloseCmd()) {
            const st = self.ws.?;
            st.close_msg.copy(msg) catch unreachable;
            self.next_msg = .produce_close_message;
            self.restartOutput();
        }
    }

    /// Pre-3.0 peers send their routing id as the first frame.
    fn processRoutingIdMsg(self: *StreamEngine, msg: *Msg) err.Error!void {
        if (self.options.recv_routing_id) {
            msg.setFlags(Flags.routing_id);
            self.session.?.pushMsg(msg) catch unreachable;
        } else {
            msg.close() catch unreachable;
            msg.init();
        }

        if (self.subscription_required) {
            // Old-style subscribe-to-everything: a one-byte 0x01 message.
            var subscription: Msg = undefined;
            subscription.initBuffer(&.{1}) catch @panic("out of memory");
            self.session.?.pushMsg(&subscription) catch unreachable;
        }

        self.process_msg = .push_msg_to_session;
    }

    fn producePingMessage(self: *StreamEngine, msg: *Msg) err.Error!void {
        if (self.kind == .ws) {
            msg.init();
            msg.setFlags(Flags.command | Flags.ping);
            self.next_msg = self.wsNextAfterControl();
            if (!self.has_timeout_timer and self.heartbeat_timeout > 0) {
                self.addTimer(self.heartbeat_timeout, heartbeat_timeout_timer_id);
                self.has_timeout_timer = true;
            }
            return;
        }
        // "\x04PING" + 2-byte TTL in deciseconds (+ no context).
        try msg.initSize(msg_.ping_cmd_name_size + 2);
        msg.setFlags(Flags.command);
        const data = msg.slice();
        @memcpy(data[0..msg_.ping_cmd_name_size], "\x04PING");
        std.mem.writeInt(u16, data[msg_.ping_cmd_name_size..][0..2], self.options.heartbeat_ttl, .big);
        const result = self.mechanism.?.encode(msg);
        self.next_msg = .pull_and_encode;
        if (!self.has_timeout_timer and self.heartbeat_timeout > 0) {
            self.addTimer(self.heartbeat_timeout, heartbeat_timeout_timer_id);
            self.has_timeout_timer = true;
        }
        return result;
    }

    fn producePongMessage(self: *StreamEngine, msg: *Msg) err.Error!void {
        if (self.kind == .ws) {
            // An empty WebSocket pong, outside the mechanism.
            msg.init();
            msg.setFlags(Flags.command | Flags.pong);
            self.next_msg = self.wsNextAfterControl();
            return;
        }
        msg.move(&self.pong_msg) catch unreachable;
        const result = self.mechanism.?.encode(msg);
        self.next_msg = .pull_and_encode;
        return result;
    }

    /// Answers a PING with a PONG echoing up to 16 bytes of its context,
    /// and arms the TTL timer the peer asked for.
    fn processHeartbeatMessage(self: *StreamEngine, msg: *Msg) err.Error!void {
        if (!msg.isPing()) return;
        const ping_ttl_len = msg_.ping_cmd_name_size + 2;
        const ping_max_ctx_len = 16;
        const data = msg.slice();
        // libzmq reads past the end of a short PING; we ignore it.
        if (data.len < ping_ttl_len) return;

        // Deciseconds on the wire.
        const remote_ttl: i32 = @as(i32, std.mem.readInt(u16, data[msg_.ping_cmd_name_size..][0..2], .big)) * 100;
        if (!self.has_ttl_timer and remote_ttl > 0) {
            self.addTimer(remote_ttl, heartbeat_ttl_timer_id);
            self.has_ttl_timer = true;
        }

        const context = data[ping_ttl_len..][0..@min(data.len - ping_ttl_len, ping_max_ctx_len)];
        self.pong_msg.close() catch {};
        try self.pong_msg.initSize(msg_.ping_cmd_name_size + context.len);
        self.pong_msg.setFlags(Flags.command);
        const pong = self.pong_msg.slice();
        @memcpy(pong[0..msg_.ping_cmd_name_size], "\x04PONG");
        @memcpy(pong[msg_.ping_cmd_name_size..], context);
        self.next_msg = .produce_pong_message;
        self.outEvent();
    }

    /// Tags known ZMTP 3.1 commands with their message flags.
    fn processCommandMessage(self: *StreamEngine, msg: *Msg) err.Error!void {
        const data = msg.slice();
        if (data.len == 0) return error.Proto;
        const name_size = data[0];
        if (data.len < @as(usize, name_size) + 1) return error.Proto;
        const name = data[1 .. 1 + name_size];
        if (std.mem.eql(u8, name, "PING")) msg.setFlags(Flags.ping);
        if (std.mem.eql(u8, name, "PONG")) msg.setFlags(Flags.pong);
        if (std.mem.eql(u8, name, "SUBSCRIBE")) msg.setFlags(Flags.subscribe);
        if (std.mem.eql(u8, name, "CANCEL")) msg.setFlags(Flags.cancel);
        if (msg.isPing() or msg.isPong()) return self.processHeartbeatMessage(msg);
    }
};
