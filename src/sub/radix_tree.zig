// SPDX-License-Identifier: MPL-2.0
//! Radix tree of subscriptions, port of libzmq src/radix_tree.cpp
//! (`radix_tree_t`). Same job as trie.zig's `Trie`, used by SUB/XSUB when
//! libzmq is built with ZMQ_USE_RADIX_TREE; chains of single-child nodes
//! are merged, so each node holds a multi-byte prefix.
//!
//! As in libzmq, each node is one allocation laid out as
//!
//!     refcount | prefix_length | edgecount | capacity   (u32 each)
//!     prefix bytes | first byte of each child | child pointers
//!
//! `capacity` (not in libzmq) is the allocation size, so a node can shrink
//! in place without the allocator and removals never fail. Traversals
//! never recurse.
//! Diagrams: src/sub/README.md.

const std = @import("std");
const Allocator = std.mem.Allocator;

const header_size = 4 * @sizeOf(u32);
const ptr_size = @sizeOf(usize);

fn nodeSize(prefix_length: usize, edgecount: usize) usize {
    return header_size + prefix_length + edgecount * (1 + ptr_size);
}

/// Handle to a node's data block, libzmq's `node_t`.
const Node = struct {
    data: [*]u8,

    fn get(self: Node, comptime i: usize) u32 {
        return std.mem.readInt(u32, self.data[i * 4 ..][0..4], .native);
    }

    fn set(self: Node, comptime i: usize, v: usize) void {
        std.mem.writeInt(u32, self.data[i * 4 ..][0..4], @intCast(v), .native);
    }

    fn refcount(self: Node) u32 {
        return self.get(0);
    }

    fn setRefcount(self: Node, v: usize) void {
        self.set(0, v);
    }

    fn prefixLength(self: Node) u32 {
        return self.get(1);
    }

    fn edgecount(self: Node) u32 {
        return self.get(2);
    }

    fn capacity(self: Node) u32 {
        return self.get(3);
    }

    fn prefix(self: Node) []u8 {
        return self.data[header_size..][0..self.prefixLength()];
    }

    fn firstBytes(self: Node) []u8 {
        return self.data[header_size + self.prefixLength() ..][0..self.edgecount()];
    }

    /// Child pointers, unaligned, as raw bytes.
    fn nodePointers(self: Node) []u8 {
        const off = header_size + self.prefixLength() + self.edgecount();
        return self.data[off..][0 .. self.edgecount() * ptr_size];
    }

    fn nodeAt(self: Node, i: usize) Node {
        std.debug.assert(i < self.edgecount());
        const p = std.mem.readInt(usize, self.nodePointers()[i * ptr_size ..][0..ptr_size], .native);
        return .{ .data = @ptrFromInt(p) };
    }

    fn setNodeAt(self: Node, i: usize, n: Node) void {
        std.debug.assert(i < self.edgecount());
        std.mem.writeInt(usize, self.nodePointers()[i * ptr_size ..][0..ptr_size], @intFromPtr(n.data), .native);
    }

    fn setEdgeAt(self: Node, i: usize, first_byte: u8, n: Node) void {
        self.firstBytes()[i] = first_byte;
        self.setNodeAt(i, n);
    }

    /// Like libzmq's `resize`: keeps the header and the leading bytes of
    /// the block, updates prefix_length and edgecount. Only growing past
    /// the capacity allocates, so shrinking never fails.
    fn resize(self: *Node, allocator: Allocator, prefix_length: usize, edges: usize) error{NoMem}!void {
        const size = nodeSize(prefix_length, edges);
        const cap = self.capacity();
        if (size > cap) {
            const block = allocator.realloc(self.data[0..cap], size) catch return error.NoMem;
            self.data = block.ptr;
            self.set(3, size);
        } else if (size < cap and allocator.resize(self.data[0..cap], size)) {
            self.set(3, size);
        }
        self.set(1, prefix_length);
        self.set(2, edges);
    }

    fn make(allocator: Allocator, refcnt: usize, prefix_length: usize, edges: usize) error{NoMem}!Node {
        const size = nodeSize(prefix_length, edges);
        const block = allocator.alloc(u8, size) catch return error.NoMem;
        const n: Node = .{ .data = block.ptr };
        n.setRefcount(refcnt);
        n.set(1, prefix_length);
        n.set(2, edges);
        n.set(3, size);
        return n;
    }

    fn free(self: Node, allocator: Allocator) void {
        allocator.free(self.data[0..self.capacity()]);
    }

    fn eql(self: Node, other: Node) bool {
        return self.data == other.data;
    }
};

const MatchResult = struct {
    key_bytes_matched: usize,
    prefix_bytes_matched: usize,
    edge_index: usize,
    parent_edge_index: usize,
    current: Node,
    parent: Node,
    grandparent: Node,
};

pub const RadixTree = struct {
    allocator: Allocator,
    root: Node,
    /// Total references held (every add counts, as in libzmq). Atomic
    /// because ZMQ_TOPICS_COUNT may read it from another thread.
    size_: std.atomic.Value(usize) = .init(0),

    pub fn init(allocator: Allocator) error{NoMem}!RadixTree {
        return .{ .allocator = allocator, .root = try Node.make(allocator, 0, 0, 0) };
    }

    /// Frees every node without recursion. The way back up is stored in the
    /// child slot being visited (pointer reversal); the refcount field, no
    /// longer needed, counts the children left to visit.
    pub fn deinit(self: *RadixTree) void {
        var parent: ?Node = null;
        var cur = self.root;
        cur.setRefcount(cur.edgecount());
        while (true) {
            const left = cur.refcount();
            if (left > 0) {
                const next = cur.nodeAt(left - 1);
                // The root's slot gets a null pointer, marking the top.
                std.mem.writeInt(usize, cur.nodePointers()[(left - 1) * ptr_size ..][0..ptr_size], if (parent) |p| @intFromPtr(p.data) else 0, .native);
                parent = cur;
                cur = next;
                cur.setRefcount(cur.edgecount());
                continue;
            }
            cur.free(self.allocator);
            const up = parent orelse break;
            const i = up.refcount() - 1;
            const back = std.mem.readInt(usize, up.nodePointers()[i * ptr_size ..][0..ptr_size], .native);
            parent = if (back == 0) null else Node{ .data = @ptrFromInt(back) };
            up.setRefcount(i);
            cur = up;
        }
        self.* = undefined;
    }

    fn match(self: *const RadixTree, key: []const u8, is_lookup: bool) MatchResult {
        // Node we're currently at in the traversal and its predecessors.
        var current = self.root;
        var parent = current;
        var grandparent = current;
        // Index of the next byte to match in the key.
        var key_byte_index: usize = 0;
        // Index of the next byte to match in the current node's prefix.
        var prefix_byte_index: usize = 0;
        // Index of the edge from parent to current node.
        var edge_index: usize = 0;
        // Index of the edge from grandparent to parent.
        var parent_edge_index: usize = 0;

        while (current.prefixLength() > 0 or current.edgecount() > 0) {
            const pfx = current.prefix();
            prefix_byte_index = 0;
            while (prefix_byte_index < pfx.len and key_byte_index < key.len) : ({
                prefix_byte_index += 1;
                key_byte_index += 1;
            }) {
                if (pfx[prefix_byte_index] != key[key_byte_index]) break;
            }

            // Even if a prefix of the key matches and we're doing a
            // lookup, this means we've found a matching subscription.
            if (is_lookup and prefix_byte_index == pfx.len and current.refcount() > 0) {
                key_byte_index = key.len;
                break;
            }

            // There was a mismatch or we've matched the whole key, so
            // there's nothing more to do.
            if (prefix_byte_index != pfx.len or key_byte_index == key.len) break;

            // We need to match the rest of the key. Check if there's an
            // outgoing edge from this node.
            const i = std.mem.indexOfScalar(u8, current.firstBytes(), key[key_byte_index]) orelse break;
            parent_edge_index = edge_index;
            edge_index = i;
            grandparent = parent;
            parent = current;
            current = current.nodeAt(i);
        }

        return .{
            .key_bytes_matched = key_byte_index,
            .prefix_bytes_matched = prefix_byte_index,
            .edge_index = edge_index,
            .parent_edge_index = parent_edge_index,
            .current = current,
            .parent = parent,
            .grandparent = grandparent,
        };
    }

    /// Adds a reference to `key`. Returns true if it was not in the tree.
    pub fn add(self: *RadixTree, key: []const u8) error{NoMem}!bool {
        const m = self.match(key, false);
        const key_bytes_matched = m.key_bytes_matched;
        const prefix_bytes_matched = m.prefix_bytes_matched;
        const edge_index = m.edge_index;
        var current = m.current;
        const parent = m.parent;

        if (key_bytes_matched != key.len) {
            // Not all characters match, we might have to split the node.
            if (prefix_bytes_matched == current.prefixLength()) {
                // The mismatch is at one of the outgoing edges, so we
                // create an edge from the current node to a new leaf node
                // that has the rest of the key as the prefix.
                const key_node = try Node.make(self.allocator, 1, key.len - key_bytes_matched, 0);
                @memcpy(key_node.prefix(), key[key_bytes_matched..]);

                // Reallocate for one more edge.
                current.resize(self.allocator, current.prefixLength(), current.edgecount() + 1) catch {
                    key_node.free(self.allocator);
                    return error.NoMem;
                };

                // Make room for the new edge: the pointers chunk starts
                // one byte further right now that there is one more first
                // byte. The regions overlap.
                const ptrs = current.nodePointers();
                const old_ptrs = (ptrs.ptr - 1)[0 .. ptrs.len - ptr_size];
                std.mem.copyBackwards(u8, ptrs[0 .. ptrs.len - ptr_size], old_ptrs);

                // Add an edge to the new node.
                current.setEdgeAt(current.edgecount() - 1, key[key_bytes_matched], key_node);

                // Update the pointer to the current node, which resize()
                // may have moved.
                if (current.prefixLength() == 0) {
                    self.root = current;
                } else {
                    parent.setNodeAt(edge_index, current);
                }
                _ = self.size_.fetchAdd(1, .monotonic);
                return true;
            }

            // There was a mismatch, so we need to split this node.
            //
            // Create two nodes that will be reachable from the parent.
            // One node will have the rest of the characters from the key,
            // and the other node will have the rest of the characters
            // from the current node's prefix.
            const key_node = try Node.make(self.allocator, 1, key.len - key_bytes_matched, 0);
            const split_node = Node.make(
                self.allocator,
                current.refcount(),
                current.prefixLength() - prefix_bytes_matched,
                current.edgecount(),
            ) catch {
                key_node.free(self.allocator);
                return error.NoMem;
            };

            // Copy the prefix chunks to the new nodes.
            @memcpy(key_node.prefix(), key[key_bytes_matched..]);
            @memcpy(split_node.prefix(), current.prefix()[prefix_bytes_matched..]);

            // Copy the current node's edges to the new node.
            @memcpy(split_node.firstBytes(), current.firstBytes());
            @memcpy(split_node.nodePointers(), current.nodePointers());

            // Resize the current node to accommodate a prefix comprising
            // the matched characters and 2 outgoing edges to the above
            // nodes. Set the refcount to 0 since this node doesn't hold a
            // key.
            current.resize(self.allocator, prefix_bytes_matched, 2) catch {
                key_node.free(self.allocator);
                split_node.free(self.allocator);
                return error.NoMem;
            };
            current.setRefcount(0);

            // Add links to the new nodes. We don't need to copy the
            // prefix since resize() retains it in the current node.
            current.setEdgeAt(0, key_node.prefix()[0], key_node);
            current.setEdgeAt(1, split_node.prefix()[0], split_node);

            _ = self.size_.fetchAdd(1, .monotonic);
            parent.setNodeAt(edge_index, current);
            return true;
        }

        // All characters in the key match, but we still might need to split.
        if (prefix_bytes_matched != current.prefixLength()) {
            // All characters in the key match, but not all characters
            // from the current node's prefix match.

            // Create a node that contains the rest of the characters from
            // the current node's prefix and the outgoing edges from the
            // current node.
            const split_node = try Node.make(
                self.allocator,
                current.refcount(),
                current.prefixLength() - prefix_bytes_matched,
                current.edgecount(),
            );
            @memcpy(split_node.prefix(), current.prefix()[prefix_bytes_matched..]);
            @memcpy(split_node.firstBytes(), current.firstBytes());
            @memcpy(split_node.nodePointers(), current.nodePointers());

            // Resize the current node to hold only the matched characters
            // from its prefix and one edge to the new node.
            current.resize(self.allocator, prefix_bytes_matched, 1) catch {
                split_node.free(self.allocator);
                return error.NoMem;
            };

            // Add an edge to the split node and set the refcount to 1
            // since this key wasn't inserted earlier. We don't need to
            // set the prefix because the first `prefix_bytes_matched` bytes
            // in the prefix are preserved by resize().
            current.setEdgeAt(0, split_node.prefix()[0], split_node);
            current.setRefcount(1);

            _ = self.size_.fetchAdd(1, .monotonic);
            parent.setNodeAt(edge_index, current);
            return true;
        }

        std.debug.assert(key_bytes_matched == key.len);
        std.debug.assert(prefix_bytes_matched == current.prefixLength());

        _ = self.size_.fetchAdd(1, .monotonic);
        current.setRefcount(current.refcount() + 1);
        return current.refcount() == 1;
    }

    /// Drops a reference to `key`. Returns true if it was the last one.
    /// Never fails: if merging nodes would need memory that is not
    /// available, the nodes are left unmerged, which is still a valid tree.
    pub fn rm(self: *RadixTree, key: []const u8) bool {
        const m = self.match(key, false);
        const edge_index = m.edge_index;
        const parent_edge_index = m.parent_edge_index;
        var current = m.current;
        var parent = m.parent;
        const grandparent = m.grandparent;

        if (m.key_bytes_matched != key.len or
            m.prefix_bytes_matched != current.prefixLength() or
            current.refcount() == 0)
            return false;

        current.setRefcount(current.refcount() - 1);
        _ = self.size_.fetchSub(1, .monotonic);
        if (current.refcount() > 0) return false;

        // Don't delete the root node.
        if (current.eql(self.root)) return true;

        const outgoing_edges = current.edgecount();
        if (outgoing_edges > 1) {
            // This node can't be merged with any other node, so there's
            // nothing more to do.
            return true;
        }

        if (outgoing_edges == 1) {
            // Merge this node with the single child node.
            const child = current.nodeAt(0);
            const old_prefix_length = current.prefixLength();
            current.resize(self.allocator, old_prefix_length + child.prefixLength(), child.edgecount()) catch return true;

            // Append the child node's prefix to the current node.
            @memcpy(current.prefix()[old_prefix_length..], child.prefix());

            // Copy the rest of child node's data to the current node.
            @memcpy(current.firstBytes(), child.firstBytes());
            @memcpy(current.nodePointers(), child.nodePointers());
            current.setRefcount(child.refcount());

            child.free(self.allocator);
            parent.setNodeAt(edge_index, current);
            return true;
        }

        if (parent.edgecount() == 2 and parent.refcount() == 0 and !parent.eql(self.root)) merge: {
            // Removing this node leaves the parent with one child.
            // If the parent doesn't hold a key or if it isn't the root,
            // we can merge it with its single child node.
            std.debug.assert(edge_index < 2);
            const other_child = parent.nodeAt(1 - edge_index);
            const old_prefix_length = parent.prefixLength();
            // Out of memory: fall back to just removing the edge below.
            parent.resize(self.allocator, old_prefix_length + other_child.prefixLength(), other_child.edgecount()) catch break :merge;

            // Append the child node's prefix to the parent node.
            @memcpy(parent.prefix()[old_prefix_length..], other_child.prefix());

            // Copy the rest of child node's data to the parent node.
            @memcpy(parent.firstBytes(), other_child.firstBytes());
            @memcpy(parent.nodePointers(), other_child.nodePointers());
            parent.setRefcount(other_child.refcount());

            current.free(self.allocator);
            other_child.free(self.allocator);
            grandparent.setNodeAt(parent_edge_index, parent);
            return true;
        }

        // This is a leaf node that doesn't leave its parent with one
        // outgoing edge. Remove the outgoing edge to this node from the
        // parent.
        std.debug.assert(outgoing_edges == 0);

        // Replace the edge to the current node with the last edge.
        const last_index = parent.edgecount() - 1;
        parent.setEdgeAt(edge_index, parent.firstBytes()[last_index], parent.nodeAt(last_index));

        // Move the chunk of pointers one byte to the left, effectively
        // deleting the last byte in the region of first bytes by
        // overwriting it.
        const ptrs = parent.nodePointers();
        std.mem.copyForwards(u8, (ptrs.ptr - 1)[0..ptrs.len], ptrs);

        // Shrink the parent node to the new size, which "deletes" the
        // last pointer in the chunk of node pointers. Shrinking never
        // allocates.
        parent.resize(self.allocator, parent.prefixLength(), parent.edgecount() - 1) catch unreachable;

        // Nothing points to this node now, so we can reclaim it.
        current.free(self.allocator);

        if (parent.prefixLength() == 0) {
            self.root = parent;
        } else {
            grandparent.setNodeAt(parent_edge_index, parent);
        }
        return true;
    }

    /// True if some key in the tree is a prefix of `key`.
    pub fn check(self: *const RadixTree, key: []const u8) bool {
        if (self.root.refcount() > 0) return true;
        const m = self.match(key, true);
        return m.key_bytes_matched == key.len and
            m.prefix_bytes_matched == m.current.prefixLength() and
            m.current.refcount() > 0;
    }

    /// Calls `f(ctx, key)` for each key, parents before children and
    /// children in edge order. `f` must not modify the tree. error.NoMem
    /// may be returned after some keys were reported.
    pub fn apply(
        self: *RadixTree,
        ctx: anytype,
        comptime f: fn (@TypeOf(ctx), []const u8) void,
    ) error{NoMem}!void {
        // Root node is always empty.
        if (self.root.refcount() > 0) f(ctx, "");

        const Frame = struct { node: Node, next: usize = 0 };
        var stack: std.ArrayList(Frame) = .empty;
        defer stack.deinit(self.allocator);
        var buffer: std.ArrayList(u8) = .empty;
        defer buffer.deinit(self.allocator);

        stack.append(self.allocator, .{ .node = self.root }) catch return error.NoMem;
        while (stack.items.len > 0) {
            const top = &stack.items[stack.items.len - 1];
            if (top.next == top.node.edgecount()) {
                buffer.shrinkRetainingCapacity(buffer.items.len - top.node.prefixLength());
                _ = stack.pop();
                continue;
            }
            const kid = top.node.nodeAt(top.next);
            top.next += 1;
            buffer.appendSlice(self.allocator, kid.prefix()) catch return error.NoMem;
            stack.append(self.allocator, .{ .node = kid }) catch {
                buffer.shrinkRetainingCapacity(buffer.items.len - kid.prefixLength());
                return error.NoMem;
            };
            if (kid.refcount() > 0) f(ctx, buffer.items);
        }
    }

    /// Total references held: every `add` counts, every successful `rm`
    /// uncounts (libzmq semantics, not the number of distinct keys).
    pub fn size(self: *const RadixTree) usize {
        return self.size_.load(.monotonic);
    }
};

// ---------------------------------------------------------------------------
// Tests, ported from libzmq unittests/unittest_radix_tree.cpp.

const testing = std.testing;

fn newTree() !RadixTree {
    return RadixTree.init(testing.allocator);
}

test "empty" {
    var tree = try newTree();
    defer tree.deinit();
    try testing.expect(tree.size() == 0);
}

test "add single entry" {
    var tree = try newTree();
    defer tree.deinit();
    try testing.expect(try tree.add("foo"));
}

test "add same entry twice" {
    var tree = try newTree();
    defer tree.deinit();
    try testing.expect(try tree.add("test"));
    try testing.expect(!try tree.add("test"));
}

test "rm when empty" {
    var tree = try newTree();
    defer tree.deinit();
    try testing.expect(!tree.rm("test"));
}

test "rm single entry" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("temporary");
    try testing.expect(tree.rm("temporary"));
}

test "rm unique entry twice" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("test");
    try testing.expect(tree.rm("test"));
    try testing.expect(!tree.rm("test"));
}

test "rm duplicate entry" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("test");
    _ = try tree.add("test");
    try testing.expect(!tree.rm("test"));
    try testing.expect(tree.rm("test"));
}

test "rm common prefix" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("checkpoint");
    _ = try tree.add("checklist");
    try testing.expect(!tree.rm("check"));
}

test "rm common prefix entry" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("checkpoint");
    _ = try tree.add("checklist");
    _ = try tree.add("check");
    try testing.expect(tree.rm("check"));
}

test "rm null entry" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("");
    try testing.expect(tree.rm(""));
}

test "check empty" {
    var tree = try newTree();
    defer tree.deinit();
    try testing.expect(!tree.check("foo"));
}

test "check added entry" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("entry");
    try testing.expect(tree.check("entry"));
}

test "check common prefix" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("introduce");
    _ = try tree.add("introspect");
    try testing.expect(!tree.check("intro"));
}

test "check prefix" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("toasted");
    try testing.expect(!tree.check("toast"));
    try testing.expect(!tree.check("toaste"));
    try testing.expect(!tree.check("toaster"));
}

test "check nonexistent entry" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("red");
    try testing.expect(!tree.check("blue"));
}

test "check query longer than entry" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("foo");
    try testing.expect(tree.check("foobar"));
}

test "check null entry added" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("");
    try testing.expect(tree.check("all queries return true"));
}

const wiki_keys = [_][]const u8{ "tester", "water", "slow", "slower", "test", "team", "toast" };

test "size" {
    var tree = try newTree();
    defer tree.deinit();
    for (wiki_keys) |k| try testing.expect(try tree.add(k));
    try testing.expect(tree.size() == wiki_keys.len);
    for (wiki_keys) |k| try testing.expect(!try tree.add(k));
    try testing.expect(tree.size() == 2 * wiki_keys.len);
    for (wiki_keys) |k| try testing.expect(!tree.rm(k));
    try testing.expect(tree.size() == wiki_keys.len);
    for (wiki_keys) |k| try testing.expect(tree.rm(k));
    try testing.expect(tree.size() == 0);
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

    fn sorted(self: *Collect) [][]u8 {
        std.mem.sort([]u8, self.list.items, {}, struct {
            fn lt(_: void, a: []u8, b: []u8) bool {
                return std.mem.lessThan(u8, a, b);
            }
        }.lt);
        return self.list.items;
    }
};

test "apply" {
    var tree = try newTree();
    defer tree.deinit();
    for (wiki_keys) |k| _ = try tree.add(k);
    var c: Collect = .{};
    defer c.deinit();
    try tree.apply(&c, Collect.push);
    // libzmq only checks that each reported key was added; check the
    // exact set.
    const want = [_][]const u8{ "slow", "slower", "team", "test", "tester", "toast", "water" };
    const got = c.sorted();
    try testing.expectEqual(want.len, got.len);
    for (want, got) |w, g| try testing.expectEqualStrings(w, g);
}

// Tests beyond libzmq's.

test "apply reports the empty key" {
    var tree = try newTree();
    defer tree.deinit();
    _ = try tree.add("");
    _ = try tree.add("a");
    var c: Collect = .{};
    defer c.deinit();
    try tree.apply(&c, Collect.push);
    try testing.expectEqual(2, c.list.items.len);
    try testing.expectEqualStrings("", c.list.items[0]);
    try testing.expectEqualStrings("a", c.list.items[1]);
}

test "deep keys do not recurse" {
    // testing.allocator's per-allocation stack traces are slow under TSan;
    // leaks are covered by the other tests.
    var tree = try RadixTree.init(std.heap.smp_allocator);
    defer tree.deinit();
    // Each key extends the previous one by a byte: a 4k-deep chain. Inserting
    // is quadratic in the depth, so it stays small enough for TSan builds.
    var key: [4_000]u8 = undefined;
    for (&key, 0..) |*b, i| b.* = @truncate(i);
    for (1..key.len + 1) |n| _ = try tree.add(key[0..n]);
    try testing.expect(tree.check(key[0..1]));
    var c: Collect = .{};
    defer c.deinit();
    try tree.apply(&c, Collect.push);
    try testing.expectEqual(key.len, c.list.items.len);
}

/// Checks the tree against a reference set of keys with refcounts.
fn expectMatchesModel(tree: *RadixTree, keys: []const []const u8, counts: []const u32) !void {
    var total: usize = 0;
    for (counts) |n| total += n;
    try testing.expectEqual(total, tree.size());
    var c: Collect = .{};
    defer c.deinit();
    try tree.apply(&c, Collect.push);
    var live: usize = 0;
    for (counts) |n| live += @intFromBool(n > 0);
    try testing.expectEqual(live, c.list.items.len);
    for (keys) |probe| {
        var want = false;
        for (keys, counts) |k, n| {
            if (n > 0 and std.mem.startsWith(u8, probe, k)) want = true;
        }
        try testing.expectEqual(want, tree.check(probe));
    }
}

fn allKeys(alphabet: []const u8, max_len: usize) !std.ArrayList([]const u8) {
    var keys: std.ArrayList([]const u8) = .empty;
    errdefer keys.deinit(testing.allocator);
    try keys.append(testing.allocator, try testing.allocator.dupe(u8, ""));
    var lo: usize = 0;
    for (0..max_len) |_| {
        const hi = keys.items.len;
        for (lo..hi) |ki| for (alphabet) |ch| {
            const nk = try std.mem.concat(testing.allocator, u8, &.{ keys.items[ki], &.{ch} });
            try keys.append(testing.allocator, nk);
        };
        lo = hi;
    }
    return keys;
}

fn freeKeys(keys: *std.ArrayList([]const u8)) void {
    for (keys.items) |k| testing.allocator.free(k);
    keys.deinit(testing.allocator);
}

test "random operations against a model" {
    var keys = try allKeys("ab\x00", 4);
    defer freeKeys(&keys);
    const counts = try testing.allocator.alloc(u32, keys.items.len);
    defer testing.allocator.free(counts);
    @memset(counts, 0);

    var prng = std.Random.DefaultPrng.init(0x5eed);
    const rand = prng.random();
    var tree = try newTree();
    defer tree.deinit();
    for (0..3000) |step| {
        const k = rand.uintLessThan(usize, keys.items.len);
        if (rand.boolean()) {
            try testing.expectEqual(counts[k] == 0, try tree.add(keys.items[k]));
            counts[k] += 1;
        } else {
            const want = counts[k] == 1;
            try testing.expectEqual(want, tree.rm(keys.items[k]));
            if (counts[k] > 0) counts[k] -= 1;
        }
        if (step % 50 == 0) try expectMatchesModel(&tree, keys.items, counts);
    }
    try expectMatchesModel(&tree, keys.items, counts);
}

fn oomScenario(allocator: Allocator, keys: []const []const u8) !void {
    var tree = try RadixTree.init(allocator);
    defer tree.deinit();
    const counts = try testing.allocator.alloc(u32, keys.len);
    defer testing.allocator.free(counts);
    @memset(counts, 0);
    for (keys, 0..) |k, i| {
        _ = tree.add(k) catch |err| {
            // A failed add leaves the tree as it was.
            try expectMatchesModel(&tree, keys, counts);
            return err;
        };
        counts[i] += 1;
    }
    try expectMatchesModel(&tree, keys, counts);
    // Removals may skip merges under memory pressure, never fail.
    for (keys, 0..) |k, i| {
        try testing.expect(tree.rm(k));
        counts[i] -= 1;
        try expectMatchesModel(&tree, keys, counts);
    }
}

fn oomWrapper(allocator: Allocator, keys: []const []const u8) !void {
    oomScenario(allocator, keys) catch |err| switch (err) {
        error.NoMem => return error.OutOfMemory,
        else => return err,
    };
}

test "allocation failure leaves the tree consistent" {
    const keys = [_][]const u8{ "tester", "water", "", "slow", "slower", "test", "team", "toast", "te", "t" };
    try testing.checkAllAllocationFailures(testing.allocator, oomWrapper, .{&keys});
}

test "removal without memory for merges keeps the tree valid" {
    const keys = [_][]const u8{ "abc", "abd", "ab", "abcde", "abcdf", "x" };
    // Every order of removal, with all allocations and resizes failing
    // after the adds.
    var keys_copy = keys;
    for (0..keys.len) |rot| {
        std.mem.rotate([]const u8, &keys_copy, 1);
        _ = rot;
        var fa = testing.FailingAllocator.init(testing.allocator, .{});
        var tree = try RadixTree.init(fa.allocator());
        defer tree.deinit();
        for (keys_copy) |k| _ = try tree.add(k);
        var counts: [keys.len]u32 = @splat(1);
        for (keys_copy, 0..) |k, i| {
            fa.fail_index = fa.alloc_index;
            fa.resize_fail_index = fa.resize_index;
            try testing.expect(tree.rm(k));
            // apply in the model check needs memory.
            fa.fail_index = std.math.maxInt(usize);
            fa.resize_fail_index = std.math.maxInt(usize);
            counts[i] = 0;
            try expectMatchesModel(&tree, &keys_copy, &counts);
        }
        // Re-adding still works.
        for (keys_copy) |k| try testing.expect(try tree.add(k));
        counts = @splat(1);
        try expectMatchesModel(&tree, &keys_copy, &counts);
    }
}
