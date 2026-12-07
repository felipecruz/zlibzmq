// SPDX-License-Identifier: MPL-2.0
//! Subscription prefix trie, port of libzmq src/trie.cpp (`trie_t` plus the
//! `trie_with_size_t` prefix counter). SUB/XSUB use it to filter incoming
//! messages: a message matches if any subscribed prefix is a prefix of it.
//!
//! `Node` is the byte-indexed node shared with mtrie.zig. A node has no
//! child, one child (`count == 1`, kept in `node`) or a table covering the
//! bytes [min, min + count). Tables are kept compact: after a prune the
//! first and last slots are live.
//!
//! Unlike libzmq, nothing here recurses (prefixes come from peers, so depth
//! is attacker-controlled), and allocation failure returns error.NoMem with
//! the trie unchanged.
//! Diagrams: src/sub/README.md.

const std = @import("std");
const Allocator = std.mem.Allocator;

/// Trie node holding a `Payload`, which must default-initialise with `.{}`
/// and provide `isEmpty(*const Payload) bool` and
/// `deinit(*Payload, Allocator) void`.
pub fn Node(comptime Payload: type) type {
    return struct {
        const Self = @This();

        payload: Payload = .{},
        min: u8 = 0,
        count: u16 = 0,
        live_nodes: u16 = 0,
        /// The child when count == 1.
        node: ?*Self = null,
        /// The child table when count > 1. The allocation may be longer
        /// than `count` when an in-place shrink was refused.
        table: []?*Self = &.{},

        pub fn children(self: *Self) []?*Self {
            return switch (self.count) {
                0 => &.{},
                1 => (&self.node)[0..1],
                else => self.table[0..self.count],
            };
        }

        pub fn isRedundant(self: *const Self) bool {
            return self.payload.isEmpty() and self.live_nodes == 0;
        }

        pub fn child(self: *const Self, c: u8) ?*Self {
            if (c < self.min or c >= @as(u16, self.min) + self.count) return null;
            return if (self.count == 1) self.node else self.table[c - self.min];
        }

        pub const AddResult = struct { node: *Self, created: bool };

        /// Returns the child for `c`, creating it (and extending the table)
        /// if needed. On failure the node is unchanged.
        pub fn addChild(self: *Self, allocator: Allocator, c: u8) error{NoMem}!AddResult {
            if (self.child(c)) |n| return .{ .node = n, .created = false };
            const n = allocator.create(Self) catch return error.NoMem;
            n.* = .{};
            self.extend(allocator, c) catch {
                allocator.destroy(n);
                return error.NoMem;
            };
            if (self.count == 1) self.node = n else self.table[c - self.min] = n;
            self.live_nodes += 1;
            return .{ .node = n, .created = true };
        }

        /// Widens [min, min + count) to include `c`.
        fn extend(self: *Self, allocator: Allocator, c: u8) error{NoMem}!void {
            const lo: u16 = self.min;
            const hi: u16 = lo + self.count;
            if (c >= lo and c < hi) return;
            if (self.count == 0) {
                self.min = c;
                self.count = 1;
                self.node = null;
                return;
            }
            const new_min: u8 = @min(self.min, c);
            const new_count: u16 = @max(hi, @as(u16, c) + 1) - new_min;
            const shift: u16 = self.min - new_min;
            if (self.count == 1) {
                const table = allocator.alloc(?*Self, new_count) catch return error.NoMem;
                @memset(table, null);
                table[shift] = self.node;
                self.node = null;
                self.table = table;
            } else {
                if (new_count > self.table.len) {
                    self.table = allocator.realloc(self.table, new_count) catch return error.NoMem;
                }
                const t = self.table;
                std.mem.copyBackwards(?*Self, t[shift..][0..self.count], t[0..self.count]);
                @memset(t[0..shift], null);
                @memset(t[shift + self.count .. new_count], null);
            }
            self.min = new_min;
            self.count = new_count;
        }

        /// Destroys the subtree under child `c` and compacts the table.
        pub fn removeChild(self: *Self, allocator: Allocator, c: u8) void {
            if (self.count == 1) {
                std.debug.assert(c == self.min);
                destroyTree(allocator, self.node.?);
                self.node = null;
                self.count = 0;
                self.live_nodes -= 1;
                return;
            }
            self.dropChildAt(allocator, c - self.min);
            self.compact(allocator);
        }

        /// Destroys the subtree in table slot `i` without compacting, so
        /// table indices stay valid. Call `compact` afterwards.
        pub fn dropChildAt(self: *Self, allocator: Allocator, i: usize) void {
            std.debug.assert(self.count > 1);
            destroyTree(allocator, self.table[i].?);
            self.table[i] = null;
            self.live_nodes -= 1;
        }

        /// Shrinks a table to its live range, switching to the single-child
        /// or childless representation when possible. Never allocates.
        pub fn compact(self: *Self, allocator: Allocator) void {
            if (self.count <= 1) return;
            if (self.live_nodes == 0) {
                allocator.free(self.table);
                self.table = &.{};
                self.count = 0;
                return;
            }
            const t = self.table[0..self.count];
            var first: usize = 0;
            while (t[first] == null) first += 1;
            var last: usize = t.len - 1;
            while (t[last] == null) last -= 1;
            if (self.live_nodes == 1) {
                std.debug.assert(first == last);
                self.node = t[first];
                allocator.free(self.table);
                self.table = &.{};
                self.min += @intCast(first);
                self.count = 1;
                return;
            }
            if (first == 0 and last == t.len - 1) return;
            const new_count = last - first + 1;
            std.mem.copyForwards(?*Self, t[0..new_count], t[first .. last + 1]);
            self.min += @intCast(first);
            self.count = @intCast(new_count);
            if (allocator.resize(self.table, new_count)) self.table = self.table[0..new_count];
        }

        /// Frees this node's own storage (payload and table), not children.
        fn deinitOwn(self: *Self, allocator: Allocator) void {
            self.payload.deinit(allocator);
            if (self.count > 1) allocator.free(self.table);
            self.* = .{};
        }

        /// Frees the children of `root` (an embedded root node) and its own
        /// storage, leaving it empty.
        pub fn deinitRoot(root: *Self, allocator: Allocator) void {
            for (root.children()) |c| if (c) |n| destroyTree(allocator, n);
            root.deinitOwn(allocator);
        }

        /// Frees `top` and all its descendants without recursion or
        /// allocation. The way back up is stored in the child slot being
        /// visited (pointer reversal); `live_nodes`, no longer needed,
        /// counts the slots left to visit.
        fn destroyTree(allocator: Allocator, top: *Self) void {
            var parent: ?*Self = null;
            var cur = top;
            cur.live_nodes = cur.count;
            while (true) {
                const kids = cur.children();
                while (cur.live_nodes > 0 and kids[cur.live_nodes - 1] == null) cur.live_nodes -= 1;
                if (cur.live_nodes > 0) {
                    const slot = &kids[cur.live_nodes - 1];
                    const next = slot.*.?;
                    slot.* = parent;
                    parent = cur;
                    cur = next;
                    cur.live_nodes = cur.count;
                    continue;
                }
                const up = parent;
                cur.deinitOwn(allocator);
                allocator.destroy(cur);
                cur = up orelse return;
                parent = cur.children()[cur.live_nodes - 1];
                cur.live_nodes -= 1;
            }
        }
    };
}

/// Where a removal prunes: the child of `parent` at byte `c`.
fn Cut(comptime N: type) type {
    return struct { parent: *N, c: u8 };
}

pub const Trie = struct {
    const Refcnt = struct {
        refcnt: u32 = 0,

        pub fn isEmpty(self: *const Refcnt) bool {
            return self.refcnt == 0;
        }

        pub fn deinit(self: *Refcnt, allocator: Allocator) void {
            _ = self;
            _ = allocator;
        }
    };
    const TrieNode = Node(Refcnt);

    allocator: Allocator,
    root: TrieNode = .{},
    /// Distinct subscribed prefixes (added - removed). Atomic because
    /// ZMQ_TOPICS_COUNT may read it from another thread.
    num_prefixes: std.atomic.Value(u32) = .init(0),

    pub fn init(allocator: Allocator) Trie {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *Trie) void {
        self.root.deinitRoot(self.allocator);
    }

    /// Adds a reference to `prefix`. Returns true if it was not subscribed.
    pub fn add(self: *Trie, prefix: []const u8) error{NoMem}!bool {
        var it = &self.root;
        var cut: ?Cut(TrieNode) = null;
        for (prefix) |c| {
            const r = it.addChild(self.allocator, c) catch {
                // Drop the chain of nodes created so far.
                if (cut) |k| k.parent.removeChild(self.allocator, k.c);
                return error.NoMem;
            };
            if (r.created and cut == null) cut = .{ .parent = it, .c = c };
            it = r.node;
        }
        it.payload.refcnt += 1;
        if (it.payload.refcnt != 1) return false;
        _ = self.num_prefixes.fetchAdd(1, .monotonic);
        return true;
    }

    /// Drops a reference to `prefix`. Returns true if it was the last one.
    pub fn rm(self: *Trie, prefix: []const u8) bool {
        // libzmq prunes redundant nodes bottom-up on the way back from the
        // recursion. Equivalently, find on the way down the highest node
        // below which the path is a chain that becomes redundant once the
        // final node does, and cut there.
        var it = &self.root;
        var cut: ?Cut(TrieNode) = null;
        for (prefix, 0..) |c, i| {
            const next = it.child(c) orelse return false;
            if (cut == null) cut = .{ .parent = it, .c = c };
            it = next;
            const last = i + 1 == prefix.len;
            if (!last and !(it.payload.refcnt == 0 and it.live_nodes == 1)) cut = null;
        }
        if (it.payload.refcnt == 0) return false;
        it.payload.refcnt -= 1;
        if (it.payload.refcnt != 0) return false;
        _ = self.num_prefixes.fetchSub(1, .monotonic);
        if (it.isRedundant()) {
            if (cut) |k| k.parent.removeChild(self.allocator, k.c);
        }
        return true;
    }

    /// True if some subscribed prefix is a prefix of `data`.
    pub fn check(self: *const Trie, data: []const u8) bool {
        var cur: *const TrieNode = &self.root;
        var rest = data;
        while (true) {
            if (cur.payload.refcnt != 0) return true;
            if (rest.len == 0) return false;
            cur = cur.child(rest[0]) orelse return false;
            rest = rest[1..];
        }
    }

    /// Calls `f(ctx, prefix)` for each subscribed prefix, parents before
    /// children and children in byte order. `f` must not modify the trie.
    /// error.NoMem may be returned after some prefixes were reported.
    pub fn apply(
        self: *Trie,
        ctx: anytype,
        comptime f: fn (@TypeOf(ctx), []const u8) void,
    ) error{NoMem}!void {
        const Frame = struct { node: *TrieNode, next: u16 = 0 };
        var stack: std.ArrayList(Frame) = .empty;
        defer stack.deinit(self.allocator);
        var buff: std.ArrayList(u8) = .empty;
        defer buff.deinit(self.allocator);

        if (self.root.payload.refcnt != 0) f(ctx, "");
        stack.append(self.allocator, .{ .node = &self.root }) catch return error.NoMem;
        // Invariant: buff.items.len == stack.items.len - 1.
        while (stack.items.len > 0) {
            const top = &stack.items[stack.items.len - 1];
            const kids = top.node.children();
            if (top.next == kids.len) {
                _ = stack.pop();
                buff.shrinkRetainingCapacity(stack.items.len -| 1);
                continue;
            }
            const i = top.next;
            top.next += 1;
            const kid = kids[i] orelse continue;
            const c: u8 = @intCast(top.node.min + i);
            buff.append(self.allocator, c) catch return error.NoMem;
            stack.append(self.allocator, .{ .node = kid }) catch return error.NoMem;
            if (kid.payload.refcnt != 0) f(ctx, buff.items);
        }
    }

    pub fn numPrefixes(self: *const Trie) u32 {
        return self.num_prefixes.load(.monotonic);
    }
};

// ---------------------------------------------------------------------------
// Tests

const testing = std.testing;

/// Test helper (also used by mtrie.zig): checks the structural invariants of
/// the subtree under `root` and returns
/// the number of nodes with a non-empty payload. Iterative, so it copes with
/// deep tries.
pub fn validate(comptime N: type, root: *N) !usize {
    var stack: std.ArrayList(*N) = .empty;
    defer stack.deinit(testing.allocator);
    try stack.append(testing.allocator, root);
    var payloads: usize = 0;
    while (stack.pop()) |n| {
        if (!n.payload.isEmpty()) payloads += 1;
        if (n != root) try testing.expect(!n.isRedundant());
        var live: u16 = 0;
        const kids = n.children();
        for (kids) |k| if (k) |kn| {
            live += 1;
            try stack.append(testing.allocator, kn);
        };
        try testing.expectEqual(live, n.live_nodes);
        if (n.count == 1) try testing.expect(n.node != null);
        if (n.count > 1) {
            try testing.expect(n.table.len >= n.count);
            try testing.expect(live >= 2);
            try testing.expect(kids[0] != null and kids[kids.len - 1] != null);
        }
        try testing.expect(@as(u16, n.min) + n.count <= 256);
    }
    return payloads;
}

const Collect = struct {
    list: std.ArrayList([]u8) = .empty,

    fn push(self: *Collect, data: []const u8) void {
        const copy = testing.allocator.dupe(u8, data) catch unreachable;
        self.list.append(testing.allocator, copy) catch unreachable;
    }

    fn deinit(self: *Collect) void {
        for (self.list.items) |s| testing.allocator.free(s);
        self.list.deinit(testing.allocator);
    }
};

test "add and rm are refcounted" {
    var t = Trie.init(testing.allocator);
    defer t.deinit();
    try testing.expect(try t.add("foo"));
    try testing.expect(!try t.add("foo"));
    try testing.expectEqual(1, t.numPrefixes());
    try testing.expect(!t.rm("foo"));
    try testing.expect(t.check("foobar"));
    try testing.expect(t.rm("foo"));
    try testing.expect(!t.rm("foo"));
    try testing.expect(!t.check("foobar"));
    try testing.expectEqual(0, t.numPrefixes());
    try testing.expectEqual(0, t.root.count);
}

test "check matches prefixes only" {
    var t = Trie.init(testing.allocator);
    defer t.deinit();
    try testing.expect(!t.check("foo"));
    try testing.expect(!t.check(""));
    _ = try t.add("foo");
    try testing.expect(t.check("foo"));
    try testing.expect(t.check("foobar"));
    try testing.expect(!t.check("fo"));
    try testing.expect(!t.check("bar"));
    try testing.expect(!t.check(""));
}

test "empty prefix matches everything" {
    var t = Trie.init(testing.allocator);
    defer t.deinit();
    try testing.expect(try t.add(""));
    try testing.expect(t.check(""));
    try testing.expect(t.check("anything"));
    try testing.expect(!try t.add(""));
    try testing.expect(!t.rm(""));
    try testing.expect(t.rm(""));
    try testing.expect(!t.rm(""));
    try testing.expect(!t.check("anything"));
}

test "rm of missing or partial prefix" {
    var t = Trie.init(testing.allocator);
    defer t.deinit();
    try testing.expect(!t.rm("foo"));
    _ = try t.add("foobar");
    try testing.expect(!t.rm("foo"));
    try testing.expect(!t.rm("foobarbaz"));
    try testing.expect(!t.rm("fox"));
    try testing.expect(t.check("foobar"));
    try testing.expectEqual(1, try validate(Trie.TrieNode, &t.root));
}

test "rm keeps shared prefixes and prunes the rest" {
    var t = Trie.init(testing.allocator);
    defer t.deinit();
    _ = try t.add("foo");
    _ = try t.add("foobar");
    _ = try t.add("foobaz");
    try testing.expect(t.rm("foobar"));
    try testing.expectEqual(2, try validate(Trie.TrieNode, &t.root));
    try testing.expect(t.check("foobaz"));
    try testing.expect(t.rm("foo"));
    try testing.expect(t.check("foobaz"));
    try testing.expect(!t.check("foo"));
    try testing.expect(t.rm("foobaz"));
    try testing.expectEqual(0, t.root.count);
}

test "table extends both ways and compacts on removal" {
    var t = Trie.init(testing.allocator);
    defer t.deinit();
    const keys = [_][]const u8{ "m", "p", "a", "z", "\x00", "\xff", "q" };
    for (keys) |k| try testing.expect(try t.add(k));
    try testing.expectEqual(0, t.root.min);
    try testing.expectEqual(256, t.root.count);
    _ = try validate(Trie.TrieNode, &t.root);
    for (keys) |k| try testing.expect(t.check(k));
    try testing.expect(!t.check("b"));
    // Remove from the edges and the middle, validating each time.
    const order = [_][]const u8{ "\x00", "\xff", "p", "a", "z", "q" };
    for (order) |k| {
        try testing.expect(t.rm(k));
        try testing.expect(!t.check(k));
        _ = try validate(Trie.TrieNode, &t.root);
    }
    try testing.expectEqual(1, t.root.count);
    try testing.expectEqual('m', t.root.min);
    try testing.expect(t.check("m"));
}

test "apply reports every prefix in order" {
    var t = Trie.init(testing.allocator);
    defer t.deinit();
    const keys = [_][]const u8{ "foo", "", "fo", "bar", "foobar", "foz" };
    for (keys) |k| _ = try t.add(k);
    _ = try t.add("foo");
    var c: Collect = .{};
    defer c.deinit();
    try t.apply(&c, Collect.push);
    const want = [_][]const u8{ "", "bar", "fo", "foo", "foobar", "foz" };
    try testing.expectEqual(want.len, c.list.items.len);
    for (want, c.list.items) |w, got| try testing.expectEqualStrings(w, got);
}

test "apply on empty trie" {
    var t = Trie.init(testing.allocator);
    defer t.deinit();
    var c: Collect = .{};
    defer c.deinit();
    try t.apply(&c, Collect.push);
    try testing.expectEqual(0, c.list.items.len);
}

test "deep prefix does not recurse" {
    const deep = try testing.allocator.alloc(u8, 200_000);
    defer testing.allocator.free(deep);
    for (deep, 0..) |*b, i| b.* = @truncate(i *% 7);
    // One node per byte: testing.allocator's per-allocation stack traces make
    // this take minutes under TSan. Leaks are covered by the other tests.
    var t = Trie.init(std.heap.smp_allocator);
    defer t.deinit();
    _ = try t.add(deep);
    _ = try t.add(deep[0 .. deep.len / 2]);
    try testing.expect(t.check(deep));
    var c: Collect = .{};
    defer c.deinit();
    try t.apply(&c, Collect.push);
    try testing.expectEqual(2, c.list.items.len);
    try testing.expect(t.rm(deep));
    // deinit frees the remaining 100k-deep chain.
}

fn oomScenario(allocator: Allocator) !void {
    var t = Trie.init(allocator);
    defer t.deinit();
    const keys = [_][]const u8{ "abc", "abd", "a", "", "zz", "\x01\x02", "abcdef", "m" };
    for (keys, 0..) |k, i| {
        _ = t.add(k) catch |err| {
            // A failed add leaves the trie as it was.
            try testing.expectEqual(i, try validate(Trie.TrieNode, &t.root));
            return err;
        };
        try testing.expectEqual(i + 1, try validate(Trie.TrieNode, &t.root));
    }
    var c: Collect = .{};
    defer c.deinit();
    try t.apply(&c, Collect.push);
    try testing.expectEqual(keys.len, c.list.items.len);
    for (keys) |k| try testing.expect(t.rm(k));
    try testing.expectEqual(0, try validate(Trie.TrieNode, &t.root));
}

fn oomWrapper(allocator: Allocator) !void {
    oomScenario(allocator) catch |err| switch (err) {
        error.NoMem => return error.OutOfMemory,
        else => return err,
    };
}

test "allocation failure leaves the trie consistent" {
    try testing.checkAllAllocationFailures(testing.allocator, oomWrapper, .{});
}

test "failed add rolls back created nodes" {
    var fa = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 3 });
    var t = Trie.init(fa.allocator());
    defer t.deinit();
    _ = try t.add("a");
    // Nodes 'b' and 'c' are allocated, the one for 'd' fails.
    try testing.expectError(error.NoMem, t.add("abcd"));
    try testing.expectEqual(1, try validate(Trie.TrieNode, &t.root));
    try testing.expectEqual(0, t.root.node.?.count);
    try testing.expect(t.check("a"));
    try testing.expectEqual(1, t.numPrefixes());
}

test "random operations against a model" {
    // Keys: all strings of length <= 3 over a few bytes, including the
    // extremes so tables span the whole byte range.
    const alphabet = "ab\x00\xff";
    var keys: std.ArrayList([]const u8) = .empty;
    defer {
        for (keys.items) |k| testing.allocator.free(k);
        keys.deinit(testing.allocator);
    }
    try keys.append(testing.allocator, try testing.allocator.dupe(u8, ""));
    var lo: usize = 0;
    for (0..3) |_| {
        const hi = keys.items.len;
        for (lo..hi) |ki| for (alphabet) |ch| {
            const nk = try std.mem.concat(testing.allocator, u8, &.{ keys.items[ki], &.{ch} });
            try keys.append(testing.allocator, nk);
        };
        lo = hi;
    }
    const counts = try testing.allocator.alloc(u32, keys.items.len);
    defer testing.allocator.free(counts);
    @memset(counts, 0);

    var prng = std.Random.DefaultPrng.init(0x5eed);
    const rand = prng.random();
    var t = Trie.init(testing.allocator);
    defer t.deinit();
    for (0..4000) |_| {
        const k = rand.uintLessThan(usize, keys.items.len);
        if (rand.boolean()) {
            try testing.expectEqual(counts[k] == 0, try t.add(keys.items[k]));
            counts[k] += 1;
        } else {
            try testing.expectEqual(counts[k] == 1, t.rm(keys.items[k]));
            if (counts[k] > 0) counts[k] -= 1;
        }
        var live: u32 = 0;
        for (counts) |n| live += @intFromBool(n > 0);
        try testing.expectEqual(live, try validate(Trie.TrieNode, &t.root));
        try testing.expectEqual(live, t.numPrefixes());
        const probe = keys.items[rand.uintLessThan(usize, keys.items.len)];
        var want = false;
        for (keys.items, counts) |kk, n| {
            if (n > 0 and std.mem.startsWith(u8, probe, kk)) want = true;
        }
        try testing.expectEqual(want, t.check(probe));
    }
}
