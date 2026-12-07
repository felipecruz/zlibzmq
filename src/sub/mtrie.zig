// SPDX-License-Identifier: MPL-2.0
//! Multi-trie, port of libzmq src/generic_mtrie.hpp and
//! src/generic_mtrie_impl.hpp (`generic_mtrie_t<T>`). XPUB keeps one entry
//! per (prefix, pipe): each node holds the set of values subscribed to the
//! prefix that leads to it, and `match` reports every value subscribed to
//! any prefix of a message.
//!
//! Nodes are trie.zig's `Node`. Removal and matching never recurse, since
//! prefix lengths are controlled by peers. Allocation failure returns
//! error.NoMem with the trie unchanged.
//! Diagrams: src/sub/README.md.

const std = @import("std");
const Allocator = std.mem.Allocator;
const trie = @import("trie.zig");

pub fn Mtrie(comptime T: type) type {
    return struct {
        const Self = @This();

        pub const RmResult = enum { not_found, last_value_removed, values_remain };

        const Values = struct {
            set: std.AutoArrayHashMapUnmanaged(T, void) = .empty,

            pub fn isEmpty(self: *const Values) bool {
                return self.set.count() == 0;
            }

            pub fn deinit(self: *Values, allocator: Allocator) void {
                self.set.deinit(allocator);
                self.set = .empty;
            }
        };
        const MNode = trie.Node(Values);

        allocator: Allocator,
        root: MNode = .{},
        /// Prefixes with at least one value. Atomic because
        /// ZMQ_TOPICS_COUNT may read it from another thread.
        num_prefixes: std.atomic.Value(u32) = .init(0),

        pub fn init(allocator: Allocator) Self {
            return .{ .allocator = allocator };
        }

        pub fn deinit(self: *Self) void {
            self.root.deinitRoot(self.allocator);
        }

        /// Subscribes `value` to `prefix`. Returns true if no value was
        /// subscribed to `prefix` before.
        pub fn add(self: *Self, prefix: []const u8, value: T) error{NoMem}!bool {
            var it = &self.root;
            var cut: ?Cut = null;
            for (prefix) |c| {
                const r = it.addChild(self.allocator, c) catch {
                    self.prune(cut);
                    return error.NoMem;
                };
                if (r.created and cut == null) cut = .{ .parent = it, .c = c };
                it = r.node;
            }
            const is_new = it.payload.isEmpty();
            it.payload.set.put(self.allocator, value, {}) catch {
                if (it.isRedundant()) self.prune(cut);
                return error.NoMem;
            };
            if (is_new) _ = self.num_prefixes.fetchAdd(1, .monotonic);
            return is_new;
        }

        /// Unsubscribes `value` from `prefix`.
        pub fn rm(self: *Self, prefix: []const u8, value: T) RmResult {
            // libzmq walks down with an explicit stack and prunes redundant
            // nodes on the way back. Equivalently, and without allocating,
            // track on the way down the highest node below which the path
            // is a chain that becomes redundant once the final node does.
            var it = &self.root;
            var cut: ?Cut = null;
            for (prefix, 0..) |c, i| {
                const next = it.child(c) orelse return .not_found;
                if (cut == null) cut = .{ .parent = it, .c = c };
                it = next;
                const last = i + 1 == prefix.len;
                if (!last and !(it.payload.isEmpty() and it.live_nodes == 1)) cut = null;
            }
            if (it.payload.isEmpty()) return .not_found;
            const erased = it.payload.set.swapRemove(value);
            if (!it.payload.isEmpty()) return if (erased) .values_remain else .not_found;

            std.debug.assert(erased);
            it.payload.deinit(self.allocator);
            std.debug.assert(self.num_prefixes.load(.monotonic) > 0);
            _ = self.num_prefixes.fetchSub(1, .monotonic);
            if (it.isRedundant()) self.prune(cut);
            return .last_value_removed;
        }

        /// Removes `value` from every prefix (libzmq's
        /// `rm (value, func, arg, call_on_uniq)`). `f(ctx, prefix)` is called
        /// for each prefix `value` was removed from, or, if `call_on_uniq`,
        /// only for prefixes left with no value. Prefixes are reported
        /// parents first, children in byte order. `f` must not modify the
        /// trie. On error.NoMem nothing was removed.
        pub fn rmAll(
            self: *Self,
            value: T,
            ctx: anytype,
            comptime f: fn (@TypeOf(ctx), []const u8) void,
            call_on_uniq: bool,
        ) error{NoMem}!void {
            var stack: std.ArrayList(Frame) = .empty;
            defer stack.deinit(self.allocator);
            var buff: std.ArrayList(u8) = .empty;
            defer buff.deinit(self.allocator);
            // Size the stack and the prefix buffer up front, so the removal
            // pass cannot fail half-way.
            try self.reserve(&stack, &buff);

            // libzmq's algorithm: simulate the non-tail recursion with a
            // stack, visiting a node again after each of its children
            // (`processed`) to prune them.
            stack.appendAssumeCapacity(.{ .node = &self.root, .size = 0 });
            while (stack.pop()) |frame| {
                var it = frame;
                const node = it.node;
                if (!it.processed) {
                    if (node.payload.set.swapRemove(value)) {
                        const now_empty = node.payload.isEmpty();
                        if (!call_on_uniq or now_empty) f(ctx, buff.items[0..it.size]);
                        if (now_empty) {
                            node.payload.deinit(self.allocator);
                            _ = self.num_prefixes.fetchSub(1, .monotonic);
                        }
                    }
                    switch (node.count) {
                        0 => {},
                        1 => {
                            buff.items[it.size] = node.min;
                            it.processed = true;
                            stack.appendAssumeCapacity(it);
                            stack.appendAssumeCapacity(.{ .node = node.node.?, .size = it.size + 1 });
                        },
                        else => {
                            buff.items[it.size] = @intCast(node.min + it.current_child);
                            it.processed = true;
                            stack.appendAssumeCapacity(it);
                            if (node.table[it.current_child]) |kid| {
                                stack.appendAssumeCapacity(.{ .node = kid, .size = it.size + 1 });
                            }
                        },
                    }
                } else {
                    it.processed = false;
                    switch (node.count) {
                        0 => {},
                        1 => if (node.node.?.isRedundant()) node.removeChild(self.allocator, node.min),
                        else => {
                            if (node.table[it.current_child]) |kid| {
                                if (kid.isRedundant()) node.dropChildAt(self.allocator, it.current_child);
                            }
                            it.current_child += 1;
                            if (it.current_child < node.count) {
                                stack.appendAssumeCapacity(it);
                                continue;
                            }
                            // All children visited: shrink or free the table.
                            node.compact(self.allocator);
                        },
                    }
                }
            }
        }

        /// Calls `f(ctx, value)` for every value subscribed to `data` or to
        /// a prefix of it. `f` must not modify the trie.
        pub fn match(
            self: *Self,
            data: []const u8,
            ctx: anytype,
            comptime f: fn (@TypeOf(ctx), T) void,
        ) void {
            var cur: ?*MNode = &self.root;
            var rest = data;
            while (cur) |node| {
                for (node.payload.set.keys()) |v| f(ctx, v);
                if (rest.len == 0) break;
                cur = node.child(rest[0]);
                rest = rest[1..];
            }
        }

        pub fn numPrefixes(self: *const Self) u32 {
            return self.num_prefixes.load(.monotonic);
        }

        const Cut = struct { parent: *MNode, c: u8 };

        fn prune(self: *Self, cut: ?Cut) void {
            if (cut) |k| k.parent.removeChild(self.allocator, k.c);
        }

        /// libzmq's `iter`. new_min/new_max are not tracked: `compact`
        /// finds the live range by scanning instead.
        const Frame = struct {
            node: *MNode,
            size: usize,
            current_child: u16 = 0,
            processed: bool = false,
        };

        /// Read-only pass that grows `stack` to the trie's depth + 1 frames
        /// and `buff` to depth + 1 bytes, the most `rmAll` will use.
        fn reserve(self: *Self, stack: *std.ArrayList(Frame), buff: *std.ArrayList(u8)) error{NoMem}!void {
            stack.append(self.allocator, .{ .node = &self.root, .size = 0 }) catch return error.NoMem;
            var depth: usize = 0;
            while (stack.items.len > 0) {
                const top = &stack.items[stack.items.len - 1];
                depth = @max(depth, top.size);
                const kids = top.node.children();
                if (top.current_child == kids.len) {
                    _ = stack.pop();
                    continue;
                }
                const kid = kids[top.current_child];
                top.current_child += 1;
                const size = top.size + 1;
                if (kid) |k| stack.append(self.allocator, .{ .node = k, .size = size }) catch return error.NoMem;
            }
            buff.resize(self.allocator, depth + 1) catch return error.NoMem;
        }
    };
}

// ---------------------------------------------------------------------------
// Tests, ported from libzmq unittests/unittest_mtrie.cpp (values are *i32,
// as libzmq's tests use generic_mtrie_t<int>).

const testing = std.testing;
const IntMtrie = Mtrie(*i32);

fn mtrieCount(count: *usize, value: *i32) void {
    _ = value;
    count.* += 1;
}

fn matchCount(m: *IntMtrie, data: []const u8) usize {
    var count: usize = 0;
    m.match(data, &count, mtrieCount);
    return count;
}

fn validate(m: *IntMtrie) !void {
    const payloads = try trie.validate(IntMtrie.MNode, &m.root);
    try testing.expectEqual(m.numPrefixes(), payloads);
}

test "create" {
    var m = IntMtrie.init(testing.allocator);
    m.deinit();
}

test "check empty match nonempty data" {
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try testing.expectEqual(0, matchCount(&m, "foo"));
}

test "check empty match empty data" {
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try testing.expectEqual(0, matchCount(&m, ""));
}

test "add single entry match exact" {
    var pipe: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try testing.expect(try m.add("foo", &pipe));
    try testing.expectEqual(1, m.numPrefixes());
    try testing.expectEqual(1, matchCount(&m, "foo"));
}

test "add single entry twice match exact" {
    var pipe: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try testing.expect(try m.add("foo", &pipe));
    try testing.expectEqual(1, m.numPrefixes());
    try testing.expect(!try m.add("foo", &pipe));
    try testing.expectEqual(1, m.numPrefixes());
    try testing.expectEqual(1, matchCount(&m, "foo"));
}

test "add rm single entry match exact" {
    var pipe: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    _ = try m.add("foo", &pipe);
    try testing.expectEqual(1, m.numPrefixes());
    try testing.expectEqual(.last_value_removed, m.rm("foo", &pipe));
    try testing.expectEqual(0, m.numPrefixes());
    try testing.expectEqual(0, matchCount(&m, "foo"));
}

test "add two entries match prefix and exact" {
    var pipe_1: i32 = 0;
    var pipe_2: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try testing.expect(try m.add("foo", &pipe_1));
    try testing.expectEqual(1, m.numPrefixes());
    try testing.expect(try m.add("foobar", &pipe_2));
    try testing.expectEqual(2, m.numPrefixes());
    try testing.expectEqual(2, matchCount(&m, "foobar"));
}

test "add two entries with same name match exact" {
    var pipe_1: i32 = 0;
    var pipe_2: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try testing.expect(try m.add("foo", &pipe_1));
    try testing.expectEqual(1, m.numPrefixes());
    try testing.expect(!try m.add("foo", &pipe_2));
    try testing.expectEqual(1, m.numPrefixes());
    try testing.expectEqual(2, matchCount(&m, "foo"));
}

test "rm nonexistent 0 size empty" {
    var pipe: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try testing.expectEqual(.not_found, m.rm("", &pipe));
    try testing.expectEqual(0, m.numPrefixes());
}

test "rm nonexistent empty" {
    var pipe: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try testing.expectEqual(.not_found, m.rm("foo", &pipe));
    try testing.expectEqual(0, m.numPrefixes());
    try testing.expectEqual(0, matchCount(&m, "foo"));
}

fn addAndRmOther(add_name: []const u8, rm_name: []const u8) !void {
    var addpipe: i32 = 0;
    var rmpipe: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    _ = try m.add(add_name, &addpipe);
    try testing.expectEqual(1, m.numPrefixes());
    try testing.expectEqual(.not_found, m.rm(rm_name, &rmpipe));
    try testing.expectEqual(1, m.numPrefixes());
    try testing.expectEqual(1, matchCount(&m, add_name));
    // rm_name matches iff add_name is a prefix of it.
    if (!std.mem.startsWith(u8, rm_name, add_name)) {
        try testing.expectEqual(0, matchCount(&m, rm_name));
    }
    try validate(&m);
}

test "rm nonexistent nonempty samename" {
    try addAndRmOther("foo", "foo");
}

test "rm nonexistent nonempty differentname" {
    try addAndRmOther("foo", "bar");
}

test "rm nonexistent nonempty prefix" {
    try addAndRmOther("foobar", "foo");
}

test "rm nonexistent nonempty prefixed" {
    try addAndRmOther("foo", "foobar");
}

fn addIndexedExpectUnique(m: *IntMtrie, pipes: []i32, names: []const []const u8, i: usize) !void {
    try testing.expect(try m.add(names[i], &pipes[i]));
}

test "rm nonexistent between" {
    var pipes: [3]i32 = @splat(0);
    const names = [_][]const u8{ "foo1", "foo2", "foo3" };
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try addIndexedExpectUnique(&m, &pipes, &names, 0);
    try addIndexedExpectUnique(&m, &pipes, &names, 2);
    try testing.expectEqual(2, m.numPrefixes());
    try testing.expectEqual(.not_found, m.rm(names[1], &pipes[1]));
    try testing.expectEqual(2, m.numPrefixes());
}

fn addEntries(m: *IntMtrie, pipes: []i32, names: []const []const u8) !void {
    for (0..names.len) |i| try addIndexedExpectUnique(m, pipes, names, i);
    try testing.expectEqual(names.len, m.numPrefixes());
}

test "add multiple" {
    var pipes: [3]i32 = @splat(0);
    const names = [_][]const u8{ "foo1", "foo2", "foo3" };
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try addEntries(&m, &pipes, &names);
    for (names) |name| try testing.expectEqual(1, matchCount(&m, name));
}

test "add multiple reverse" {
    var pipes: [3]i32 = @splat(0);
    const names = [_][]const u8{ "foo1", "foo2", "foo3" };
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    var i: usize = 3;
    while (i > 0) {
        i -= 1;
        try addIndexedExpectUnique(&m, &pipes, &names, i);
    }
    try testing.expectEqual(3, m.numPrefixes());
    for (names) |name| try testing.expectEqual(1, matchCount(&m, name));
}

fn addAndRmEntries(names: []const []const u8) !void {
    var pipes: [8]i32 = @splat(0);
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try addEntries(&m, &pipes, names);
    for (names, 0..) |name, i| {
        try testing.expectEqual(.last_value_removed, m.rm(name, &pipes[i]));
        try validate(&m);
    }
    try testing.expectEqual(0, m.numPrefixes());
    try testing.expectEqual(0, m.root.count);
}

test "rm multiple in order" {
    try addAndRmEntries(&.{ "foo1", "foo2", "foo3" });
}

test "rm multiple reverse order" {
    try addAndRmEntries(&.{ "foo3", "foo2", "foo1" });
}

fn checkName(name: []const u8, data: []const u8) void {
    testing.expectEqualStrings(name, data) catch @panic("unexpected prefix");
}

fn addEntriesRmPipesUnique(names: []const []const u8) !void {
    var pipes: [8]i32 = @splat(0);
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try addEntries(&m, &pipes, names);
    for (names, 0..) |name, i| {
        try m.rmAll(&pipes[i], name, checkName, false);
        try validate(&m);
    }
    try testing.expectEqual(0, m.numPrefixes());
    try testing.expectEqual(0, m.root.count);
}

test "rm with callback multiple in order" {
    try addEntriesRmPipesUnique(&.{ "foo1", "foo2", "foo3" });
}

test "rm with callback multiple reverse order" {
    try addEntriesRmPipesUnique(&.{ "foo3", "foo2", "foo1" });
}

fn checkCount(count: *i32, data: []const u8) void {
    _ = data;
    count.* -= 1;
    if (count.* < 0) @panic("callback called too often");
}

fn addDuplicateEntry(m: *IntMtrie, pipes: *[2]i32) !void {
    try testing.expect(try m.add("foo", &pipes[0]));
    try testing.expectEqual(1, m.numPrefixes());
    try testing.expect(!try m.add("foo", &pipes[1]));
    try testing.expectEqual(1, m.numPrefixes());
}

test "rm with callback duplicate" {
    var pipes: [2]i32 = @splat(0);
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try addDuplicateEntry(&m, &pipes);
    var count: i32 = 1;
    try m.rmAll(&pipes[0], &count, checkCount, false);
    try testing.expectEqual(0, count);
    count = 1;
    try m.rmAll(&pipes[1], &count, checkCount, false);
    try testing.expectEqual(0, count);
}

test "rm with callback duplicate uniq only" {
    var pipes: [2]i32 = @splat(0);
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    try addDuplicateEntry(&m, &pipes);
    var count: i32 = 0;
    try m.rmAll(&pipes[0], &count, checkCount, true);
    count = 1;
    try m.rmAll(&pipes[1], &count, checkCount, true);
    try testing.expectEqual(0, count);
}

// Tests beyond libzmq's.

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

test "rmAll reports prefixes parents first and prunes" {
    var a: i32 = 0;
    var b: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    const names = [_][]const u8{ "foo", "", "z", "fo", "foobar", "a", "foz" };
    for (names) |n| _ = try m.add(n, &a);
    _ = try m.add("foo", &b);
    _ = try m.add("q", &b);

    var c: Collect = .{};
    defer c.deinit();
    try m.rmAll(&a, &c, Collect.push, true);
    // "foo" still has b, so it is not reported with call_on_uniq.
    const want = [_][]const u8{ "", "a", "fo", "foobar", "foz", "z" };
    try testing.expectEqual(want.len, c.list.items.len);
    for (want, c.list.items) |w, got| try testing.expectEqualStrings(w, got);
    try testing.expectEqual(2, m.numPrefixes());
    try validate(&m);
    try testing.expectEqual(1, matchCount(&m, "foobar"));
    try testing.expectEqual(1, matchCount(&m, "q"));
    try testing.expectEqual(0, matchCount(&m, "a"));

    try m.rmAll(&b, &c, Collect.push, false);
    try testing.expectEqual(0, m.numPrefixes());
    try testing.expectEqual(0, m.root.count);
}

test "rmAll of unknown value is a no-op" {
    var a: i32 = 0;
    var b: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    _ = try m.add("abc", &a);
    _ = try m.add("abd", &a);
    var count: i32 = 0;
    try m.rmAll(&b, &count, checkCount, false);
    try testing.expectEqual(2, m.numPrefixes());
    try validate(&m);
}

test "match reports values of every matching prefix" {
    var a: i32 = 0;
    var b: i32 = 0;
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    _ = try m.add("", &a);
    _ = try m.add("f", &b);
    _ = try m.add("foo", &a);
    _ = try m.add("foo", &b);
    _ = try m.add("g", &a);
    try testing.expectEqual(4, matchCount(&m, "foobar"));
    try testing.expectEqual(2, matchCount(&m, "fo"));
    try testing.expectEqual(1, matchCount(&m, "x"));
    try testing.expectEqual(.values_remain, m.rm("foo", &a));
    try testing.expectEqual(.not_found, m.rm("foo", &a));
    try testing.expectEqual(.last_value_removed, m.rm("foo", &b));
    try testing.expectEqual(2, matchCount(&m, "foobar"));
}

test "deep prefixes do not recurse" {
    const deep = try testing.allocator.alloc(u8, 100_000);
    defer testing.allocator.free(deep);
    for (deep, 0..) |*x, i| x.* = @truncate(i *% 13);
    var a: i32 = 0;
    var b: i32 = 0;
    // One node per byte: testing.allocator's per-allocation stack traces make
    // this take minutes under TSan. Leaks are covered by the other tests.
    var m = IntMtrie.init(std.heap.smp_allocator);
    defer m.deinit();
    _ = try m.add(deep, &a);
    _ = try m.add(deep[0..50_000], &b);
    try testing.expectEqual(2, matchCount(&m, deep));
    var c: Collect = .{};
    defer c.deinit();
    try m.rmAll(&a, &c, Collect.push, false);
    try testing.expectEqual(1, c.list.items.len);
    try testing.expectEqualSlices(u8, deep, c.list.items[0]);
    try validate(&m);
    try testing.expectEqual(.last_value_removed, m.rm(deep[0..50_000], &b));
    try testing.expectEqual(0, m.root.count);
    _ = try m.add(deep, &a);
    // deinit frees the 100k-deep chain.
}

test "random operations against a model" {
    var prng = std.Random.DefaultPrng.init(0x5eed);
    const rand = prng.random();
    var values: [3]i32 = @splat(0);
    var m = IntMtrie.init(testing.allocator);
    defer m.deinit();
    // model[v][k]: value v subscribed to key k, keys are all strings of
    // length <= 3 over "ab" plus two out-of-range bytes.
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
    const model = try testing.allocator.alloc([3]bool, keys.items.len);
    defer testing.allocator.free(model);
    @memset(model, @splat(false));

    for (0..4000) |_| {
        const k = rand.uintLessThan(usize, keys.items.len);
        const v = rand.uintLessThan(usize, 3);
        const key = keys.items[k];
        const others = @as(u2, @intFromBool(model[k][0])) + @intFromBool(model[k][1]) + @intFromBool(model[k][2]) - @intFromBool(model[k][v]);
        switch (rand.uintLessThan(u8, 10)) {
            0...4 => {
                const was_new = try m.add(key, &values[v]);
                try testing.expectEqual(!(model[k][0] or model[k][1] or model[k][2]), was_new);
                model[k][v] = true;
            },
            5...8 => {
                const res = m.rm(key, &values[v]);
                const want: IntMtrie.RmResult = if (!model[k][v]) .not_found else if (others == 0) .last_value_removed else .values_remain;
                try testing.expectEqual(want, res);
                model[k][v] = false;
            },
            else => {
                var count: i32 = 0;
                for (model) |e| count += @intFromBool(e[v]);
                try m.rmAll(&values[v], &count, checkCount, false);
                try testing.expectEqual(0, count);
                for (model) |*e| e[v] = false;
            },
        }
        try validate(&m);
        // Check match on a random key against the model.
        const probe = keys.items[rand.uintLessThan(usize, keys.items.len)];
        var want: usize = 0;
        for (keys.items, model) |kk, e| {
            if (std.mem.startsWith(u8, probe, kk)) {
                for (e) |x| want += @intFromBool(x);
            }
        }
        try testing.expectEqual(want, matchCount(&m, probe));
    }
}

fn oomScenario(allocator: Allocator) !void {
    var a: i32 = 0;
    var b: i32 = 0;
    var m = IntMtrie.init(allocator);
    defer m.deinit();
    const names = [_][]const u8{ "abc", "abd", "a", "", "zz", "\x01\x02", "abcdef", "m" };
    for (names, 0..) |n, i| {
        _ = m.add(n, &a) catch |err| {
            try testing.expectEqual(i, m.numPrefixes());
            try validate(&m);
            return err;
        };
        try validate(&m);
    }
    _ = try m.add("abc", &b);
    var count: i32 = names.len;
    m.rmAll(&a, &count, checkCount, false) catch |err| {
        // Nothing was removed.
        try testing.expectEqual(@as(i32, names.len), count);
        try testing.expectEqual(2, matchCount(&m, "m"));
        try validate(&m);
        return err;
    };
    try testing.expectEqual(0, count);
    try testing.expectEqual(1, m.numPrefixes());
    try validate(&m);
}

fn oomWrapper(allocator: Allocator) !void {
    oomScenario(allocator) catch |err| switch (err) {
        error.NoMem => return error.OutOfMemory,
        else => return err,
    };
}

test "allocation failure leaves the mtrie consistent" {
    try testing.checkAllAllocationFailures(testing.allocator, oomWrapper, .{});
}
