// SPDX-License-Identifier: MPL-2.0
//! zmq_msg_t. The in-memory layout is ours (zmq_msg_t is opaque to users),
//! but it must fit in the 64 bytes / alignment that zmq.h reserves.
//!
//! Variants (`kind`):
//!  - vsm:       very small message, payload stored inline (<= max_vsm_size)
//!  - lmsg:      large message, heap `Content` with optional user free fn
//!  - zclmsg:    zero-copy large message whose `Content` lives in a
//!               caller-provided buffer (used by decoders)
//!  - cmsg:      constant message, borrowed data never freed
//!  - delimiter, join, leave: control messages without payload
//! lmsg/zclmsg contents are shared on copy via an atomic refcount.
//! Diagrams: src/core/README.md.

const std = @import("std");
const c = @import("zmq_h");
const Metadata = @import("metadata.zig");

/// Allocator for message contents. Messages cross contexts and threads and
/// carry no allocator of their own; tests may swap this for leak checking.
pub var allocator: std.mem.Allocator = std.heap.c_allocator;

pub const FreeFn = c.zmq_free_fn;

pub const Flags = struct {
    pub const more: u8 = 1;
    pub const command: u8 = 2;
    pub const ping: u8 = 4;
    pub const pong: u8 = 8;
    pub const subscribe: u8 = 12;
    pub const cancel: u8 = 16;
    pub const close_cmd: u8 = 20;
    pub const credential: u8 = 32;
    pub const routing_id: u8 = 64;
    pub const shared: u8 = 128;
    /// Bits holding the command type (ping/pong/subscribe/cancel/close).
    pub const cmd_type_mask: u8 = 0x1c;
};

pub const ping_cmd_name_size = 5; // "\x04PING"
pub const cancel_cmd_name_size = 7; // "\x06CANCEL"
pub const sub_cmd_name_size = 10; // "\x09SUBSCRIBE"

pub const group_max_length = c.ZMQ_GROUP_MAX_LENGTH;

pub const Content = struct {
    data: ?*anyopaque,
    size: usize,
    ffn: ?*const FreeFn,
    /// For an inline (init_size) block, which has no `ffn`, the bytes
    /// allocated. Reusing the field keeps the header at libzmq's 40 bytes
    /// (3-11% more inproc throughput at 64-256 B on Linux).
    hint: ?*anyopaque,
    ref_count: std.atomic.Value(u32),
};

const Kind = enum(u8) {
    // Zero marks a closed message; valid kinds start at 101 like libzmq so
    // that uninitialised memory is unlikely to pass `check`.
    closed = 0,
    vsm = 101,
    lmsg = 102,
    delimiter = 103,
    cmsg = 104,
    zclmsg = 105,
    join = 106,
    leave = 107,
    _,
};

const LongGroup = struct {
    group: [group_max_length + 1]u8,
    ref_count: std.atomic.Value(u32),
};

const Group = extern union {
    kind: GroupKind,
    short: extern struct { kind: GroupKind, name: [15]u8 },
    long: extern struct { kind: GroupKind, content: *LongGroup },
};

const GroupKind = enum(u8) { short = 0, long = 1, _ };

const Body = extern union {
    vsm: extern struct { data: [max_vsm_size]u8, size: u8 },
    content: extern struct { ptr: *Content align(1) },
    cmsg: extern struct { data: ?*anyopaque align(1), size: usize align(1) },
};

pub const max_vsm_size = 64 - (@sizeOf(?*Metadata) + 3 + @sizeOf(Group) + @sizeOf(u32));

pub const Msg = extern struct {
    metadata: ?*Metadata,
    body: Body,
    kind: Kind,
    flags: u8,
    routing_id: u32,
    group: Group,

    comptime {
        std.debug.assert(@sizeOf(Msg) == @sizeOf(c.zmq_msg_t));
        std.debug.assert(@alignOf(Msg) <= @alignOf(c.zmq_msg_t));
        std.debug.assert(max_vsm_size == 33);
    }

    pub const Error = error{ NoMem, Fault, Inval };

    pub fn fromC(m: *c.zmq_msg_t) *Msg {
        return @ptrCast(m);
    }

    pub fn fromConstC(m: *const c.zmq_msg_t) *const Msg {
        return @ptrCast(m);
    }

    fn initBase(self: *Msg, kind: Kind) void {
        self.metadata = null;
        self.kind = kind;
        self.flags = 0;
        self.routing_id = 0;
        self.group = .{ .short = .{ .kind = .short, .name = @splat(0) } };
    }

    /// Initialises an empty message.
    pub fn init(self: *Msg) void {
        self.initBase(.vsm);
        self.body.vsm.size = 0;
    }

    pub fn empty() Msg {
        var m: Msg = undefined;
        m.init();
        return m;
    }

    /// Initialises a message with an uninitialised payload of `size` bytes.
    pub fn initSize(self: *Msg, len: usize) error{NoMem}!void {
        if (len <= max_vsm_size) {
            self.initBase(.vsm);
            self.body.vsm.size = @intCast(len);
            return;
        }
        const alloc_len = std.math.add(usize, @sizeOf(Content), len) catch return error.NoMem;
        const block = allocator.alignedAlloc(u8, .of(Content), alloc_len) catch return error.NoMem;
        const content: *Content = @ptrCast(block.ptr);
        content.* = .{
            .data = block.ptr + @sizeOf(Content),
            .size = len,
            .ffn = null,
            .hint = @ptrFromInt(alloc_len),
            .ref_count = .init(0),
        };
        self.initBase(.lmsg);
        self.body = .{ .content = .{ .ptr = content } };
    }

    /// Initialises a message holding a copy of `buf`.
    pub fn initBuffer(self: *Msg, buf: []const u8) error{NoMem}!void {
        try self.initSize(buf.len);
        if (buf.len > 0) @memcpy(self.slice(), buf);
    }

    /// Takes ownership of `data`; `ffn(data, hint)` is called once the last
    /// reference is closed. Without `ffn` the data is borrowed (cmsg).
    pub fn initData(self: *Msg, ptr: ?*anyopaque, len: usize, ffn: ?*const FreeFn, hint: ?*anyopaque) error{NoMem}!void {
        std.debug.assert(ptr != null or len == 0);
        if (ffn == null) {
            self.initBase(.cmsg);
            self.body = .{ .cmsg = .{ .data = ptr, .size = len } };
            return;
        }
        const content = allocator.create(Content) catch return error.NoMem;
        content.* = .{ .data = ptr, .size = len, .ffn = ffn, .hint = hint, .ref_count = .init(0) };
        self.initBase(.lmsg);
        self.body = .{ .content = .{ .ptr = content } };
    }

    /// Zero-copy message whose `Content` lives in caller-owned storage;
    /// `ffn` is mandatory and releases that storage.
    pub fn initExternalStorage(self: *Msg, content: *Content, ptr: *anyopaque, len: usize, ffn: *const FreeFn, hint: ?*anyopaque) void {
        content.* = .{ .data = ptr, .size = len, .ffn = ffn, .hint = hint, .ref_count = .init(0) };
        self.initBase(.zclmsg);
        self.body = .{ .content = .{ .ptr = content } };
    }

    /// Copies small payloads inline; otherwise like initData/initExternalStorage.
    pub fn initFrom(self: *Msg, ptr: *anyopaque, len: usize, ffn: *const FreeFn, hint: ?*anyopaque, content: ?*Content) error{NoMem}!void {
        if (len <= max_vsm_size) {
            try self.initSize(len);
            @memcpy(self.slice(), @as([*]const u8, @ptrCast(ptr))[0..len]);
            return;
        }
        if (content) |ct| return self.initExternalStorage(ct, ptr, len, ffn, hint);
        return self.initData(ptr, len, ffn, hint);
    }

    pub fn initDelimiter(self: *Msg) void {
        self.initBase(.delimiter);
    }

    pub fn initJoin(self: *Msg) void {
        self.initBase(.join);
    }

    pub fn initLeave(self: *Msg) void {
        self.initBase(.leave);
    }

    pub fn initSubscribe(self: *Msg, topic: []const u8) error{NoMem}!void {
        try self.initBuffer(topic);
        self.setFlags(Flags.subscribe);
    }

    pub fn initCancel(self: *Msg, topic: []const u8) error{NoMem}!void {
        try self.initBuffer(topic);
        self.setFlags(Flags.cancel);
    }

    /// True if the message is initialised and not closed.
    pub fn check(self: *const Msg) bool {
        return @backingInt(self.kind) >= @backingInt(Kind.vsm) and
            @backingInt(self.kind) <= @backingInt(Kind.leave);
    }

    pub fn close(self: *Msg) error{Fault}!void {
        if (!self.check()) return error.Fault;

        switch (self.kind) {
            .lmsg, .zclmsg => {
                const content = self.body.content.ptr;
                if (self.flags & Flags.shared == 0 or content.ref_count.fetchSub(1, .acq_rel) == 1)
                    releaseContent(self.kind, content);
            },
            else => {},
        }
        if (self.metadata) |md| {
            md.release();
            self.metadata = null;
        }
        if (self.group.kind == .long) {
            const lg = self.group.long.content;
            if (lg.ref_count.fetchSub(1, .acq_rel) == 1) allocator.destroy(lg);
        }
        self.kind = .closed;
    }

    fn releaseContent(kind: Kind, content: *Content) void {
        if (content.ffn) |ffn| {
            ffn(content.data, content.hint);
            if (kind == .lmsg) allocator.destroy(content); // zclmsg content is owned by the caller
        } else {
            const block: [*]align(@alignOf(Content)) u8 = @ptrCast(content);
            allocator.free(block[0..@intFromPtr(content.hint)]);
        }
    }

    /// Closes self and takes over `src`, which is reset to an empty message.
    pub fn move(self: *Msg, src: *Msg) error{Fault}!void {
        if (!src.check()) return error.Fault;
        try self.close();
        self.* = src.*;
        src.init();
    }

    /// Closes self and makes it share `src`'s payload, metadata and group.
    pub fn copy(self: *Msg, src: *Msg) error{Fault}!void {
        if (!src.check()) return error.Fault;
        try self.close();

        switch (src.kind) {
            .lmsg, .zclmsg => {
                const rc = &src.body.content.ptr.ref_count;
                if (src.flags & Flags.shared != 0) {
                    _ = rc.fetchAdd(1, .monotonic);
                } else {
                    src.flags |= Flags.shared;
                    rc.store(2, .monotonic);
                }
            },
            else => {},
        }
        if (src.metadata) |md| md.addRef();
        if (src.group.kind == .long) _ = src.group.long.content.ref_count.fetchAdd(1, .monotonic);
        self.* = src.*;
    }

    pub fn data(self: *Msg) ?*anyopaque {
        std.debug.assert(self.check());
        return switch (self.kind) {
            .vsm => &self.body.vsm.data,
            .lmsg, .zclmsg => self.body.content.ptr.data,
            .cmsg => self.body.cmsg.data,
            else => unreachable,
        };
    }

    pub fn size(self: *const Msg) usize {
        std.debug.assert(self.check());
        return switch (self.kind) {
            .vsm => self.body.vsm.size,
            .lmsg, .zclmsg => self.body.content.ptr.size,
            .cmsg => self.body.cmsg.size,
            else => unreachable,
        };
    }

    pub fn slice(self: *Msg) []u8 {
        const n = self.size();
        if (n == 0) return &.{};
        return @as([*]u8, @ptrCast(self.data().?))[0..n];
    }

    pub fn shrink(self: *Msg, new_size: usize) void {
        std.debug.assert(new_size <= self.size());
        switch (self.kind) {
            .vsm => self.body.vsm.size = @intCast(new_size),
            .lmsg, .zclmsg => self.body.content.ptr.size = new_size,
            .cmsg => self.body.cmsg.size = new_size,
            else => unreachable,
        }
    }

    pub fn setFlags(self: *Msg, flags: u8) void {
        self.flags |= flags;
    }

    pub fn resetFlags(self: *Msg, flags: u8) void {
        self.flags &= ~flags;
    }

    pub fn hasMore(self: *const Msg) bool {
        return self.flags & Flags.more != 0;
    }

    pub fn isShared(self: *const Msg) bool {
        return self.kind == .cmsg or self.flags & Flags.shared != 0;
    }

    pub fn setMetadata(self: *Msg, md: *Metadata) void {
        std.debug.assert(self.metadata == null);
        md.addRef();
        self.metadata = md;
    }

    pub fn resetMetadata(self: *Msg) void {
        if (self.metadata) |md| {
            md.release();
            self.metadata = null;
        }
    }

    pub fn isRoutingId(self: *const Msg) bool {
        return self.flags & Flags.routing_id != 0;
    }
    pub fn isCredential(self: *const Msg) bool {
        return self.flags & Flags.credential != 0;
    }
    pub fn isDelimiter(self: *const Msg) bool {
        return self.kind == .delimiter;
    }
    pub fn isJoin(self: *const Msg) bool {
        return self.kind == .join;
    }
    pub fn isLeave(self: *const Msg) bool {
        return self.kind == .leave;
    }
    pub fn isVsm(self: *const Msg) bool {
        return self.kind == .vsm;
    }
    pub fn isCmsg(self: *const Msg) bool {
        return self.kind == .cmsg;
    }
    pub fn isLmsg(self: *const Msg) bool {
        return self.kind == .lmsg;
    }
    pub fn isZcmsg(self: *const Msg) bool {
        return self.kind == .zclmsg;
    }

    fn cmdType(self: *const Msg) u8 {
        return self.flags & Flags.cmd_type_mask;
    }
    pub fn isPing(self: *const Msg) bool {
        return self.cmdType() == Flags.ping;
    }
    pub fn isPong(self: *const Msg) bool {
        return self.cmdType() == Flags.pong;
    }
    pub fn isCloseCmd(self: *const Msg) bool {
        return self.cmdType() == Flags.close_cmd;
    }
    pub fn isSubscribe(self: *const Msg) bool {
        return self.cmdType() == Flags.subscribe;
    }
    pub fn isCancel(self: *const Msg) bool {
        return self.cmdType() == Flags.cancel;
    }

    /// Payload of a command message after its name, or the whole payload of
    /// a plain subscribe/cancel message.
    pub fn commandBody(self: *Msg) []u8 {
        const offset: usize = if (self.isPing() or self.isPong())
            ping_cmd_name_size
        else if (self.flags & Flags.command == 0 and (self.isSubscribe() or self.isCancel()))
            0
        else if (self.isSubscribe())
            sub_cmd_name_size
        else if (self.isCancel())
            cancel_cmd_name_size
        else
            return &.{};
        return self.slice()[offset..];
    }

    /// Adds `refs` references to the payload and the group (used when one
    /// message is fanned out to several pipes). Unlike libzmq's add_refs,
    /// this counts a long group too: every copy closes it.
    pub fn addRefs(self: *Msg, refs: u32) void {
        std.debug.assert(self.metadata == null);
        if (refs == 0) return;
        if (self.group.kind == .long) _ = self.group.long.content.ref_count.fetchAdd(refs, .monotonic);
        switch (self.kind) {
            .lmsg, .zclmsg => {
                const rc = &self.body.content.ptr.ref_count;
                if (self.flags & Flags.shared != 0) {
                    _ = rc.fetchAdd(refs, .monotonic);
                } else {
                    rc.store(refs + 1, .monotonic);
                    self.flags |= Flags.shared;
                }
            },
            else => {},
        }
    }

    /// Drops `refs` references. Returns false if the message was released
    /// (and must not be used), true if references remain.
    pub fn rmRefs(self: *Msg, refs: u32) bool {
        std.debug.assert(self.metadata == null);
        if (refs == 0) return true;
        var released = false;
        if (self.group.kind == .long) {
            const lg = self.group.long.content;
            if (lg.ref_count.fetchSub(refs, .acq_rel) == refs) {
                allocator.destroy(lg);
                released = true;
            }
        }
        const shared_content = (self.kind == .lmsg or self.kind == .zclmsg) and self.flags & Flags.shared != 0;
        if (!shared_content) {
            // The payload is not reference counted: these were its last
            // references (the group, if any, was dropped above).
            if (self.kind == .lmsg or self.kind == .zclmsg) releaseContent(self.kind, self.body.content.ptr);
            self.kind = .closed;
            return false;
        }
        const content = self.body.content.ptr;
        if (content.ref_count.fetchSub(refs, .acq_rel) == refs) {
            releaseContent(self.kind, content);
            return false;
        }
        return !released;
    }

    pub fn routingId(self: *const Msg) u32 {
        return self.routing_id;
    }

    pub fn setRoutingId(self: *Msg, id: u32) error{Inval}!void {
        if (id == 0) return error.Inval;
        self.routing_id = id;
    }

    pub fn resetRoutingId(self: *Msg) void {
        self.routing_id = 0;
    }

    pub fn groupName(self: *const Msg) [*:0]const u8 {
        return switch (self.group.kind) {
            .long => @ptrCast(&self.group.long.content.group),
            else => @ptrCast(&self.group.short.name),
        };
    }

    pub fn setGroup(self: *Msg, name: []const u8) error{ Inval, NoMem }!void {
        if (name.len > group_max_length) return error.Inval;
        if (name.len > 14) {
            const lg = allocator.create(LongGroup) catch return error.NoMem;
            lg.ref_count = .init(1);
            @memcpy(lg.group[0..name.len], name);
            lg.group[name.len] = 0;
            self.group = .{ .long = .{ .kind = .long, .content = lg } };
        } else {
            @memcpy(self.group.short.name[0..name.len], name);
            self.group.short.name[name.len] = 0;
        }
    }
};

const testing = std.testing;

fn withTestAllocator() std.mem.Allocator {
    const prev = allocator;
    allocator = testing.allocator;
    return prev;
}

test "layout fits zmq_msg_t" {
    try testing.expectEqual(@as(usize, 64), @sizeOf(Msg));
    try testing.expectEqual(@as(usize, 41), @offsetOf(Msg, "body") + @offsetOf(@FieldType(Body, "vsm"), "size"));
    try testing.expectEqual(@as(usize, 42), @offsetOf(Msg, "kind"));
    try testing.expectEqual(@as(usize, 48), @offsetOf(Msg, "group"));
}

test "vsm and lmsg" {
    const prev = withTestAllocator();
    defer allocator = prev;

    var small: Msg = undefined;
    try small.initBuffer("hello");
    try testing.expect(small.isVsm());
    try testing.expectEqualStrings("hello", small.slice());
    try small.close();
    try testing.expectError(error.Fault, small.close());

    var big: Msg = undefined;
    try big.initSize(1000);
    try testing.expect(big.isLmsg());
    @memset(big.slice(), 'x');
    var copy: Msg = .empty();
    try copy.copy(&big);
    try testing.expect(big.isShared() and copy.isShared());
    try testing.expectEqual(big.data(), copy.data());
    try big.close();
    try testing.expectEqual(@as(u8, 'x'), copy.slice()[999]);
    try copy.close();
}

var freed: usize = 0;
fn countingFree(data: ?*anyopaque, hint: ?*anyopaque) callconv(.c) void {
    _ = .{ data, hint };
    freed += 1;
}

test "init data calls free fn once after last close" {
    const prev = withTestAllocator();
    defer allocator = prev;
    freed = 0;

    var buf: [100]u8 = undefined;
    var a: Msg = undefined;
    try a.initData(&buf, buf.len, countingFree, null);
    var b: Msg = .empty();
    try b.copy(&a);
    a.addRefs(2);
    try testing.expect(a.rmRefs(2));
    try a.close();
    try testing.expectEqual(@as(usize, 0), freed);
    try b.close();
    try testing.expectEqual(@as(usize, 1), freed);
}

test "move resets source" {
    var a: Msg = undefined;
    try a.initBuffer("abc");
    var b: Msg = .empty();
    try b.move(&a);
    try testing.expectEqual(@as(usize, 0), a.size());
    try testing.expectEqualStrings("abc", b.slice());
    try a.close();
    try b.close();
}

test "groups" {
    const prev = withTestAllocator();
    defer allocator = prev;

    var m: Msg = .empty();
    try m.setGroup("short");
    try testing.expectEqualStrings("short", std.mem.span(m.groupName()));
    var long: Msg = .empty();
    try long.setGroup("a-group-name-longer-than-14");
    var copy: Msg = .empty();
    try copy.copy(&long);
    try long.close();
    try testing.expectEqualStrings("a-group-name-longer-than-14", std.mem.span(copy.groupName()));
    try copy.close();

    // Fanned out to three pipes, one of which was full.
    var fan: Msg = .empty();
    try fan.setGroup("a-group-name-longer-than-14");
    fan.addRefs(2);
    try testing.expectEqual(@as(u32, 3), fan.group.long.content.ref_count.load(.monotonic));
    var copies: [2]Msg = .{ fan, fan };
    _ = fan.rmRefs(1);
    for (&copies) |*m2| try m2.close();

    try m.close();
    const too_long: [256]u8 = @splat('x');
    try testing.expectError(error.Inval, m.setGroup(&too_long));
}
