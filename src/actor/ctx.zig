// SPDX-License-Identifier: MPL-2.0
//! The context: owns io threads, the reaper and the mailbox slot table
//! (slot = thread id used to route commands), keeps the inproc endpoint
//! registry, and implements zmq_ctx_term / zmq_ctx_shutdown.
//!
//! Slots: 0 = term mailbox (zmq_ctx_term waits on it), 1 = reaper,
//! 2.. = io threads, then one slot per socket.
//! Diagrams: src/actor/README.md.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const sync = @import("../os/sync.zig");
const os_thread = @import("../os/thread.zig");
const Mailbox = @import("../core/mailbox.zig").Mailbox;
const Msg = @import("../core/msg.zig").Msg;
const Command = @import("command.zig").Command;
const IoThread = @import("io_thread.zig").IoThread;
const Reaper = @import("reaper.zig").Reaper;
const SocketBase = @import("../sock/socket_base.zig").SocketBase;
const Options = @import("../sock/options.zig").Options;
const pipe_ = @import("../pipe/pipe.zig");
const Pipe = pipe_.Pipe;

pub const Endpoint = struct {
    socket: *SocketBase,
    options: Options,
};

const PendingConnection = struct {
    /// Owned copy of the inproc address.
    address: []u8,
    endpoint: Endpoint,
    connect_pipe: *Pipe,
    bind_pipe: *Pipe,
};

const tag_good: u32 = 0xabadcafe;
const tag_bad: u32 = 0xdeadbeef;

/// Where commands for a thread id go.
const Slot = union(enum) {
    mailbox: *Mailbox(Command),
    socket: *SocketBase,
};

pub const Ctx = struct {
    pub const term_tid: u32 = 0;
    pub const reaper_tid: u32 = 1;

    allocator: std.mem.Allocator,
    tag: u32 = tag_good,

    /// Threads are started lazily by the first zmq_socket call.
    starting: bool = true,
    terminating: bool = false,
    /// Guards sockets, slots, empty_slots and the flags above.
    slot_sync: sync.Mutex = .{},
    sockets: std.ArrayList(*SocketBase) = .empty,
    empty_slots: std.ArrayList(u32) = .empty,
    slots: []?Slot = &.{},
    term_mailbox: Mailbox(Command),
    reaper: ?*Reaper = null,
    io_threads: std.ArrayList(*IoThread) = .empty,

    endpoints_sync: sync.Mutex = .{},
    /// Inproc address (owned) -> bound socket.
    endpoints: std.StringHashMapUnmanaged(Endpoint) = .empty,
    /// Inproc connects that happened before the matching bind.
    pending: std.ArrayList(PendingConnection) = .empty,

    opt_sync: sync.Mutex = .{},
    max_sockets: i32 = c.ZMQ_MAX_SOCKETS_DFLT,
    io_thread_count: i32 = c.ZMQ_IO_THREADS_DFLT,
    ipv6: bool = false,
    blocky: bool = true,
    zero_copy: bool = true,
    max_msgsz: i32 = std.math.maxInt(i32),
    /// ZMQ_THREAD_* options, applied to threads started afterwards.
    thread_params: os_thread.Params = .{},

    pub fn create(allocator: std.mem.Allocator) err.Error!*Ctx {
        const self = allocator.create(Ctx) catch return error.NoMem;
        errdefer allocator.destroy(self);
        self.* = .{ .allocator = allocator, .term_mailbox = undefined };
        try self.term_mailbox.init(allocator);
        return self;
    }

    fn destroy(self: *Ctx) void {
        std.debug.assert(self.sockets.items.len == 0);
        const a = self.allocator;
        for (self.io_threads.items) |t| t.stop();
        for (self.io_threads.items) |t| t.destroy();
        self.io_threads.deinit(a);
        if (self.reaper) |r| r.destroy();
        self.term_mailbox.deinit();
        a.free(self.slots);
        self.empty_slots.deinit(a);
        self.sockets.deinit(a);
        var it = self.endpoints.keyIterator();
        while (it.next()) |k| a.free(k.*);
        self.endpoints.deinit(a);
        self.pending.deinit(a);
        self.tag = tag_bad;
        a.destroy(self);
    }

    pub fn checkTag(self: *const Ctx) bool {
        return self.tag == tag_good;
    }

    /// zmq_ctx_term: blocks until all sockets are closed, then frees the
    /// context. Returns error.Intr if interrupted (may be called again).
    pub fn terminate(self: *Ctx) err.Error!void {
        self.slot_sync.lock();

        // Connect pending inproc connections to a throwaway socket so their
        // pipes get terminated properly.
        const save_terminating = self.terminating;
        self.terminating = false;
        while (self.pending.items.len > 0) {
            const address = self.allocator.dupe(u8, self.pending.items[0].address) catch @panic("out of memory");
            defer self.allocator.free(address);
            const s = self.createSocketLocked(c.ZMQ_PAIR) catch unreachable;
            // Binding completes (and removes) all pending entries for the address.
            s.bind(address) catch {
                const stale = self.pending.orderedRemove(0);
                self.allocator.free(stale.address);
            };
            s.close();
        }
        self.terminating = save_terminating;

        if (!self.starting) {
            const restarted = self.terminating;
            self.terminating = true;
            // First attempt: interrupt blocking calls on all sockets.
            if (!restarted) {
                for (self.sockets.items) |s| s.own.object.sendStop();
                if (self.sockets.items.len == 0) self.reaper.?.stop();
            }
            self.slot_sync.unlock();

            // Wait for the reaper to report that all sockets are gone.
            const cmd = self.term_mailbox.recv(-1) catch |e| switch (e) {
                error.Intr => return error.Intr,
                else => unreachable,
            };
            std.debug.assert(cmd.args == .done);

            self.slot_sync.lock();
            std.debug.assert(self.sockets.items.len == 0);
        }
        self.slot_sync.unlock();
        self.destroy();
    }

    /// zmq_ctx_shutdown: makes blocking calls return ETERM, without waiting.
    pub fn shutdown(self: *Ctx) void {
        self.slot_sync.lock();
        defer self.slot_sync.unlock();
        if (self.terminating) return;
        self.terminating = true;
        if (!self.starting) {
            for (self.sockets.items) |s| s.own.object.sendStop();
            if (self.sockets.items.len == 0) self.reaper.?.stop();
        }
    }

    /// zmq_ctx_set / zmq_ctx_set_ext. Most options are ints; only
    /// ZMQ_THREAD_NAME_PREFIX also accepts a string (1..16 bytes).
    pub fn set(self: *Ctx, option: c_int, optval: []const u8) err.Error!void {
        const int: ?c_int = if (optval.len == @sizeOf(c_int)) std.mem.bytesToValue(c_int, optval[0..@sizeOf(c_int)]) else null;
        self.opt_sync.lock();
        defer self.opt_sync.unlock();
        const tp = &self.thread_params;
        switch (option) {
            c.ZMQ_MAX_SOCKETS => {
                const value = int orelse return error.Inval;
                if (value < 1) return error.Inval;
                self.max_sockets = value;
            },
            c.ZMQ_IO_THREADS => self.io_thread_count = try nonNegative(int),
            c.ZMQ_IPV6 => self.ipv6 = try nonNegative(int) != 0,
            c.ZMQ_BLOCKY => self.blocky = try nonNegative(int) != 0,
            c.ZMQ_ZERO_COPY_RECV => self.zero_copy = try nonNegative(int) != 0,
            c.ZMQ_MAX_MSGSZ => self.max_msgsz = try nonNegative(int),
            c.ZMQ_THREAD_SCHED_POLICY => tp.sched_policy = try nonNegative(int),
            c.ZMQ_THREAD_PRIORITY => tp.priority = try nonNegative(int),
            c.ZMQ_THREAD_AFFINITY_CPU_ADD => tp.affinity.set(try cpuIndex(int)),
            c.ZMQ_THREAD_AFFINITY_CPU_REMOVE => {
                const cpu = try cpuIndex(int);
                if (!tp.affinity.isSet(cpu)) return error.Inval;
                tp.affinity.unset(cpu);
            },
            c.ZMQ_THREAD_NAME_PREFIX => if (int) |value| {
                var buf: [os_thread.name_max]u8 = undefined;
                tp.setNamePrefix(std.fmt.bufPrint(&buf, "{d}", .{value}) catch unreachable);
            } else {
                if (optval.len == 0 or optval.len > os_thread.name_max) return error.Inval;
                tp.setNamePrefix(optval);
            },
            else => return error.Inval,
        }
    }

    fn nonNegative(v: ?c_int) err.Error!c_int {
        const value = v orelse return error.Inval;
        if (value < 0) return error.Inval;
        return value;
    }

    fn cpuIndex(v: ?c_int) err.Error!usize {
        const value = try nonNegative(v);
        if (value >= os_thread.max_cpus) return error.Inval;
        return @intCast(value);
    }

    /// zmq_ctx_get / zmq_ctx_get_ext. Int options need an int-sized
    /// `optval`; ZMQ_THREAD_NAME_PREFIX is also readable as a string (copied
    /// without a terminator, as libzmq does).
    pub fn get(self: *Ctx, option: c_int, optval: []u8) err.Error!void {
        self.opt_sync.lock();
        defer self.opt_sync.unlock();
        const is_int = optval.len == @sizeOf(c_int);
        const value: c_int = switch (option) {
            c.ZMQ_MAX_SOCKETS => self.max_sockets,
            c.ZMQ_SOCKET_LIMIT => 65535,
            c.ZMQ_IO_THREADS => self.io_thread_count,
            c.ZMQ_IPV6 => @intFromBool(self.ipv6),
            c.ZMQ_BLOCKY => @intFromBool(self.blocky),
            c.ZMQ_MAX_MSGSZ => self.max_msgsz,
            c.ZMQ_MSG_T_SIZE => @sizeOf(c.zmq_msg_t),
            c.ZMQ_ZERO_COPY_RECV => @intFromBool(self.zero_copy),
            c.ZMQ_THREAD_SCHED_POLICY => self.thread_params.sched_policy,
            c.ZMQ_THREAD_NAME_PREFIX => blk: {
                const prefix = self.thread_params.namePrefix();
                if (is_int) break :blk atoi(prefix);
                if (optval.len < prefix.len) return error.Inval;
                @memcpy(optval[0..prefix.len], prefix);
                return;
            },
            else => return error.Inval,
        };
        if (!is_int) return error.Inval;
        @memcpy(optval[0..@sizeOf(c_int)], std.mem.asBytes(&value));
    }

    /// C atoi: optional sign and leading digits; 0 if there are none.
    fn atoi(s: []const u8) c_int {
        var i: usize = 0;
        while (i < s.len and std.ascii.isWhitespace(s[i])) i += 1;
        const negative = i < s.len and s[i] == '-';
        if (i < s.len and (s[i] == '-' or s[i] == '+')) i += 1;
        var value: c_int = 0;
        while (i < s.len and std.ascii.isDigit(s[i])) : (i += 1)
            value = value *% 10 +% @as(c_int, s[i] - '0');
        return if (negative) -%value else value;
    }

    fn start(self: *Ctx) err.Error!void {
        self.opt_sync.lock();
        const max_sockets: u32 = @intCast(self.max_sockets);
        const ios: u32 = @intCast(self.io_thread_count);
        const thread_params = self.thread_params;
        self.opt_sync.unlock();

        const slot_count = max_sockets + ios + 2;
        self.slots = self.allocator.alloc(?Slot, slot_count) catch return error.NoMem;
        @memset(self.slots, null);
        self.slots[term_tid] = .{ .mailbox = &self.term_mailbox };

        const reaper = try Reaper.create(self, reaper_tid);
        self.reaper = reaper;
        self.slots[reaper_tid] = .{ .mailbox = &reaper.mailbox };
        try reaper.start(thread_params);

        var tid: u32 = 2;
        while (tid < ios + 2) : (tid += 1) {
            const t = try IoThread.create(self, tid);
            self.io_threads.append(self.allocator, t) catch return error.NoMem;
            self.slots[tid] = .{ .mailbox = &t.mailbox };
            try t.start(thread_params);
        }

        // Socket slots, popped from the back (lowest first).
        var slot = slot_count;
        while (slot > ios + 2) {
            slot -= 1;
            self.empty_slots.append(self.allocator, slot) catch return error.NoMem;
        }
        self.starting = false;
    }

    pub fn createSocket(self: *Ctx, socket_type: c_int) err.Error!*SocketBase {
        self.slot_sync.lock();
        defer self.slot_sync.unlock();
        return self.createSocketLocked(socket_type);
    }

    fn createSocketLocked(self: *Ctx, socket_type: c_int) err.Error!*SocketBase {
        if (self.terminating) return error.Term;
        if (self.starting) try self.start();

        const slot = self.empty_slots.pop() orelse return error.MFile;
        errdefer self.empty_slots.append(self.allocator, slot) catch unreachable;

        const s = try SocketBase.create(self, socket_type, slot);
        self.sockets.append(self.allocator, s) catch return error.NoMem;
        self.slots[slot] = .{ .socket = s };
        return s;
    }

    /// Called by the reaper once a socket has fully terminated.
    pub fn destroySocket(self: *Ctx, socket: *SocketBase) void {
        self.slot_sync.lock();
        defer self.slot_sync.unlock();
        const tid = socket.own.object.tid;
        self.empty_slots.append(self.allocator, tid) catch @panic("out of memory");
        self.slots[tid] = null;
        if (std.mem.indexOfScalar(*SocketBase, self.sockets.items, socket)) |i| _ = self.sockets.swapRemove(i);
        if (self.terminating and self.sockets.items.len == 0) self.reaper.?.stop();
    }

    /// The least loaded io thread allowed by `affinity` (a bitmask of io
    /// thread indices; 0 = any), or null if there are none.
    pub fn chooseIoThread(self: *Ctx, affinity: u64) ?*IoThread {
        var selected: ?*IoThread = null;
        var min_load: i32 = 0;
        for (self.io_threads.items, 0..) |t, i| {
            if (affinity != 0 and (i >= 64 or affinity & (@as(u64, 1) << @intCast(i)) == 0)) continue;
            const load = t.getLoad();
            if (selected == null or load < min_load) {
                selected = t;
                min_load = load;
            }
        }
        return selected;
    }

    pub fn sendCommand(self: *Ctx, tid: u32, cmd: Command) void {
        const result = switch (self.slots[tid].?) {
            .mailbox => |m| m.send(cmd),
            .socket => |s| s.sendCommand(cmd),
        };
        result catch @panic("out of memory");
    }

    // --- inproc endpoints ---------------------------------------------------

    pub fn registerEndpoint(self: *Ctx, address: []const u8, endpoint: Endpoint) err.Error!void {
        self.endpoints_sync.lock();
        defer self.endpoints_sync.unlock();
        const gop = self.endpoints.getOrPut(self.allocator, address) catch return error.NoMem;
        if (gop.found_existing) return error.AddrInUse;
        gop.key_ptr.* = self.allocator.dupe(u8, address) catch {
            self.endpoints.removeByPtr(gop.key_ptr);
            return error.NoMem;
        };
        gop.value_ptr.* = endpoint;
    }

    pub fn unregisterEndpoints(self: *Ctx, socket: *SocketBase) void {
        self.endpoints_sync.lock();
        defer self.endpoints_sync.unlock();
        var it = self.endpoints.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.socket == socket) {
                const key = entry.key_ptr.*;
                self.endpoints.removeByPtr(entry.key_ptr);
                self.allocator.free(key);
                it = self.endpoints.iterator(); // restart after mutation
            }
        }
    }

    /// zmq_unbind of an inproc address: only `socket`'s own binding can be
    /// removed. Existing connections are left alone.
    pub fn unregisterEndpoint(self: *Ctx, address: []const u8, socket: *SocketBase) err.Error!void {
        self.endpoints_sync.lock();
        defer self.endpoints_sync.unlock();
        const entry = self.endpoints.getEntry(address) orelse return error.NoEnt;
        if (entry.value_ptr.socket != socket) return error.NoEnt;
        const key = entry.key_ptr.*;
        self.endpoints.removeByPtr(entry.key_ptr);
        self.allocator.free(key);
    }

    /// Looks up a bound inproc endpoint. The returned socket's seqnum is
    /// incremented: the caller must send it a command (bind).
    pub fn findEndpoint(self: *Ctx, address: []const u8) ?Endpoint {
        self.endpoints_sync.lock();
        defer self.endpoints_sync.unlock();
        const endpoint = self.endpoints.get(address) orelse return null;
        endpoint.socket.own.incSeqnum();
        return endpoint;
    }

    /// Records a connect to an address nobody has bound yet, or completes
    /// it if the bind happened in the meantime.
    pub fn pendConnection(self: *Ctx, address: []const u8, endpoint: Endpoint, pipes: [2]*Pipe) err.Error!void {
        self.endpoints_sync.lock();
        defer self.endpoints_sync.unlock();
        const pending: PendingConnection = .{
            .address = &.{},
            .endpoint = endpoint,
            .connect_pipe = pipes[0],
            .bind_pipe = pipes[1],
        };
        if (self.endpoints.get(address)) |bound| {
            self.connectInprocSockets(bound.socket, &bound.options, pending, .connect_side);
            return;
        }
        var owned = pending;
        owned.address = self.allocator.dupe(u8, address) catch return error.NoMem;
        self.pending.append(self.allocator, owned) catch {
            self.allocator.free(owned.address);
            return error.NoMem;
        };
        // Nothing can fail from here on. The connecting socket will receive
        // `inproc_connected` later; until then its pipe holds commands back.
        endpoint.socket.own.incSeqnum();
        pipes[0].peer_pending = true;
    }

    /// Completes pending connections to `address`, which `bind_socket` just bound.
    pub fn connectPending(self: *Ctx, address: []const u8, bind_socket: *SocketBase) void {
        self.endpoints_sync.lock();
        defer self.endpoints_sync.unlock();
        const bound = self.endpoints.get(address).?;
        var i: usize = 0;
        while (i < self.pending.items.len) {
            const p = self.pending.items[i];
            if (std.mem.eql(u8, p.address, address)) {
                self.connectInprocSockets(bind_socket, &bound.options, p, .bind_side);
                self.allocator.free(p.address);
                _ = self.pending.orderedRemove(i);
            } else {
                i += 1;
            }
        }
    }

    const Side = enum { connect_side, bind_side };

    fn connectInprocSockets(self: *Ctx, bind_socket: *SocketBase, bind_options: *const Options, p: PendingConnection, side: Side) void {
        _ = self;
        bind_socket.own.incSeqnum();
        p.bind_pipe.setTid(bind_socket.own.object.tid);

        // The connecting side always sent its routing id; drop it if the
        // bind side doesn't want it.
        if (!bind_options.recv_routing_id) {
            var m: Msg = .empty();
            const ok = p.bind_pipe.read(&m);
            std.debug.assert(ok);
            m.close() catch unreachable;
        }

        const connect_options = &p.endpoint.options;
        const no_hwm: Pipe.Hwms = .{ .in_boost = -1, .out_boost = -1, .inhwm = -1, .outhwm = -1 };
        const conflate = connect_options.effectiveConflate();
        const connect_hwms: Pipe.Hwms = if (conflate) no_hwm else .{
            .in_boost = bind_options.sndhwm,
            .out_boost = bind_options.rcvhwm,
            .inhwm = connect_options.rcvhwm,
            .outhwm = connect_options.sndhwm,
        };
        p.bind_pipe.applyHwms(if (conflate) no_hwm else .{
            .in_boost = connect_options.sndhwm,
            .out_boost = connect_options.rcvhwm,
            .inhwm = bind_options.rcvhwm,
            .outhwm = bind_options.sndhwm,
        });

        // Read before `inproc_connected`: once that is processed, a closed
        // connecting socket may be freed by the reaper.
        const send_routing_id = connect_options.recv_routing_id and p.endpoint.socket.checkTag();

        // The connecting socket gets the bind socket's disconnect message.
        var disconnect_msg: Msg = .empty();
        if (bind_options.can_recv_disconnect_msg and bind_options.disconnect_msg_size > 0)
            disconnect_msg.initBuffer(bind_options.disconnectMsg()) catch @panic("out of memory");

        switch (side) {
            .bind_side => {
                // We are in the binding socket's thread: attach directly. The
                // connecting pipe belongs to the other thread, so its HWMs
                // travel in the command.
                bind_socket.processCommand(.{ .destination = &bind_socket.own.object, .args = .{ .bind = p.bind_pipe } });
                bind_socket.own.object.sendInprocConnected(p.endpoint.socket, p.connect_pipe, connect_hwms, disconnect_msg);
            },
            .connect_side => {
                // We are in the connecting socket's thread.
                p.connect_pipe.applyHwms(connect_hwms);
                if (disconnect_msg.size() > 0) {
                    p.connect_pipe.disconnect_msg.close() catch unreachable;
                    p.connect_pipe.disconnect_msg = disconnect_msg;
                }
                p.connect_pipe.object.sendBind(&bind_socket.own, p.bind_pipe, false);
            },
        }

        // A routing-id-aware connecting socket expects the bind side's id.
        if (send_routing_id) pipe_.sendRoutingId(p.bind_pipe, bind_options);
        // The bind side's hello message goes to the connecting socket.
        if (bind_options.can_send_hello_msg and bind_options.hello_msg_size > 0) pipe_.sendHelloMsg(p.bind_pipe, bind_options);
    }
};
