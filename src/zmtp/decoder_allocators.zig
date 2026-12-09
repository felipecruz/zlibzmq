// SPDX-License-Identifier: MPL-2.0
//! Receive buffers for the ZMTP decoders (decoder_allocators.cpp).
//!
//!  - SingleAllocator (c_single_allocator): one fixed buffer, reused for
//!    every read. Message bodies are always copied out of it.
//!  - SharedAllocator (shared_message_memory_allocator): a refcounted block
//!    that decoded messages may point into (zero-copy). Each such message
//!    holds one reference via its free fn; the decoder holds one more while
//!    it still reads into the block. Layout of one block:
//!
//!        [Header | data: max_size bytes | pad | Content × max_counters]
//!
//!    The `Content` slots back the zero-copy messages (`Msg.initFrom` with
//!    caller storage), so they need no separate allocation.

const std = @import("std");
const msg_mod = @import("../core/msg.zig");
const Content = msg_mod.Content;

pub const SingleAllocator = struct {
    gpa: std.mem.Allocator,
    buf: []u8,

    pub fn init(gpa: std.mem.Allocator, bufsize: usize) error{NoMem}!SingleAllocator {
        return .{ .gpa = gpa, .buf = gpa.alloc(u8, bufsize) catch return error.NoMem };
    }

    pub fn deinit(self: *SingleAllocator) void {
        self.gpa.free(self.buf);
    }

    pub fn allocate(self: *SingleAllocator) [*]u8 {
        return self.buf.ptr;
    }

    pub fn deallocate(self: *SingleAllocator) void {
        _ = self;
    }

    pub fn size(self: *const SingleAllocator) usize {
        return self.buf.len;
    }

    pub fn resize(self: *SingleAllocator, new_size: usize) void {
        _ = .{ self, new_size };
    }
};

/// Lives at the start of every shared block. The free callback only gets
/// the block pointer, so the block must describe how to free itself.
const Header = struct {
    ref_count: std.atomic.Value(u32),
    alloc_len: usize,
    gpa: std.mem.Allocator,
};

const data_offset = std.mem.alignForward(usize, @sizeOf(Header), @alignOf(Content));
const BlockPtr = [*]align(@alignOf(Header)) u8;

pub const SharedAllocator = struct {
    gpa: std.mem.Allocator,
    /// Current block, or null after `release`/`deallocate`.
    block: ?*Header = null,
    /// Usable bytes in the current block; `resize` may lower it.
    buf_size: usize = 0,
    max_size: usize,
    /// Next free `Content` slot in the current block.
    msg_content: ?[*]Content = null,
    max_counters: usize,

    /// One content slot per possible zero-copy message: those are all
    /// larger than max_vsm_size, so at most max_size / max_vsm_size fit.
    pub fn init(gpa: std.mem.Allocator, bufsize: usize) SharedAllocator {
        return initMax(gpa, bufsize, (bufsize + msg_mod.max_vsm_size - 1) / msg_mod.max_vsm_size);
    }

    pub fn initMax(gpa: std.mem.Allocator, bufsize: usize, max_messages: usize) SharedAllocator {
        return .{ .gpa = gpa, .max_size = bufsize, .max_counters = max_messages };
    }

    pub fn deinit(self: *SharedAllocator) void {
        self.deallocate();
    }

    fn contentsOffset(self: *const SharedAllocator) usize {
        return std.mem.alignForward(usize, data_offset + self.max_size, @alignOf(Content));
    }

    /// Returns the buffer to read into. Panics on OOM, like libzmq's
    /// alloc_assert; see `tryAllocate`.
    pub fn allocate(self: *SharedAllocator) [*]u8 {
        return self.tryAllocate() catch @panic("out of memory");
    }

    pub fn tryAllocate(self: *SharedAllocator) error{NoMem}![*]u8 {
        if (self.block) |h| {
            // Drop the decoder's reference. If messages still point into
            // the block, leave it to them and start a fresh one.
            if (h.ref_count.fetchSub(1, .acq_rel) != 1) _ = self.release();
        }

        if (self.block) |h| {
            // Nobody else referenced it: reuse.
            h.ref_count.store(1, .monotonic);
        } else {
            const alloc_len = self.contentsOffset() + self.max_counters * @sizeOf(Content);
            const raw = self.gpa.alignedAlloc(u8, .of(Header), alloc_len) catch return error.NoMem;
            const h: *Header = @ptrCast(raw.ptr);
            h.* = .{ .ref_count = .init(1), .alloc_len = alloc_len, .gpa = self.gpa };
            self.block = h;
        }

        self.buf_size = self.max_size;
        self.msg_content = @ptrCast(@alignCast(self.blockBytes() + self.contentsOffset()));
        return self.data().?;
    }

    pub fn deallocate(self: *SharedAllocator) void {
        if (self.block) |h| {
            if (h.ref_count.fetchSub(1, .acq_rel) == 1) freeBlock(h);
        }
        self.clear();
    }

    /// Forgets the current block without dropping the reference: whoever
    /// took it (e.g. the raw decoder's message) now owns that reference.
    pub fn release(self: *SharedAllocator) ?*anyopaque {
        const b = self.block;
        self.clear();
        return b;
    }

    fn clear(self: *SharedAllocator) void {
        self.block = null;
        self.buf_size = 0;
        self.msg_content = null;
    }

    pub fn incRef(self: *SharedAllocator) void {
        _ = self.block.?.ref_count.fetchAdd(1, .monotonic);
    }

    /// zmq_free_fn of zero-copy messages; `hint` is the block.
    pub fn callDecRef(_: ?*anyopaque, hint: ?*anyopaque) callconv(.c) void {
        const h: *Header = @ptrCast(@alignCast(hint.?));
        if (h.ref_count.fetchSub(1, .acq_rel) == 1) freeBlock(h);
    }

    /// References held on a block (`buffer()`), for tests and debugging.
    pub fn blockRefCount(block: *anyopaque) u32 {
        const h: *Header = @ptrCast(@alignCast(block));
        return h.ref_count.load(.acquire);
    }

    fn freeBlock(h: *Header) void {
        const gpa = h.gpa;
        const bytes: BlockPtr = @ptrCast(h);
        gpa.free(bytes[0..h.alloc_len]);
    }

    pub fn size(self: *const SharedAllocator) usize {
        return self.buf_size;
    }

    fn blockBytes(self: *const SharedAllocator) BlockPtr {
        return @ptrCast(self.block.?);
    }

    /// Start of the read buffer, or null without a current block.
    pub fn data(self: *const SharedAllocator) ?[*]u8 {
        if (self.block == null) return null;
        return self.blockBytes() + data_offset;
    }

    /// The block itself: the free-fn hint for zero-copy messages.
    pub fn buffer(self: *const SharedAllocator) ?*anyopaque {
        return self.block;
    }

    pub fn resize(self: *SharedAllocator, new_size: usize) void {
        self.buf_size = new_size;
    }

    pub fn provideContent(self: *SharedAllocator) *Content {
        const first = @intFromPtr(self.blockBytes() + self.contentsOffset());
        std.debug.assert((@intFromPtr(self.msg_content.?) - first) / @sizeOf(Content) < self.max_counters);
        return &self.msg_content.?[0];
    }

    pub fn advanceContent(self: *SharedAllocator) void {
        self.msg_content.? += 1;
    }

    /// Bytes from `p` to the end of the usable buffer, or null if `p` is
    /// not inside it. libzmq assumes the engine always decodes from the
    /// buffer it got; checking keeps arbitrary input from aliasing a block.
    pub fn remainingFrom(self: *const SharedAllocator, p: [*]const u8) ?usize {
        const start = @intFromPtr(self.data() orelse return null);
        const addr = @intFromPtr(p);
        if (addr < start or addr > start + self.buf_size) return null;
        return start + self.buf_size - addr;
    }
};

const testing = std.testing;

test "shared allocator reuses an unreferenced block" {
    var a = SharedAllocator.init(testing.allocator, 128);
    defer a.deinit();
    const first = a.allocate();
    try testing.expectEqual(first, a.allocate());
    a.resize(10);
    try testing.expectEqual(@as(usize, 10), a.size());
    _ = a.allocate();
    try testing.expectEqual(@as(usize, 128), a.size());
}

test "shared allocator hands a referenced block to its holders" {
    var a = SharedAllocator.init(testing.allocator, 128);
    defer a.deinit();
    _ = a.allocate();
    const hint = a.buffer();
    a.incRef(); // a message now points into the block
    _ = a.allocate();
    try testing.expect(a.buffer() != hint);
    SharedAllocator.callDecRef(null, hint); // last reference: freed
}
