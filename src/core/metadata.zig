// SPDX-License-Identifier: MPL-2.0
//! Reference-counted, immutable message properties (ZMTP metadata,
//! "Socket-Type", "Routing-Id", "User-Id", "Peer-Address", "__fd", ...).

const std = @import("std");

const Metadata = @This();

pub const Property = struct { name: []const u8, value: []const u8 };

allocator: std.mem.Allocator,
ref_count: std.atomic.Value(u32) = .init(1),
/// Names and values are owned and NUL-terminated (values are handed to C).
names: [][:0]const u8,
values: [][:0]const u8,

/// Creates metadata with a reference count of 1, copying all properties.
pub fn create(allocator: std.mem.Allocator, properties: []const Property) error{NoMem}!*Metadata {
    const self = allocator.create(Metadata) catch return error.NoMem;
    errdefer allocator.destroy(self);
    const names = allocator.alloc([:0]const u8, properties.len) catch return error.NoMem;
    errdefer allocator.free(names);
    const values = allocator.alloc([:0]const u8, properties.len) catch return error.NoMem;
    errdefer allocator.free(values);

    var done: usize = 0;
    errdefer for (names[0..done], values[0..done]) |n, v| {
        allocator.free(n);
        allocator.free(v);
    };
    for (properties, 0..) |p, i| {
        names[i] = allocator.dupeSentinel(u8, p.name, 0) catch return error.NoMem;
        values[i] = allocator.dupeSentinel(u8, p.value, 0) catch {
            allocator.free(names[i]);
            return error.NoMem;
        };
        done += 1;
    }
    self.* = .{ .allocator = allocator, .names = names, .values = values };
    return self;
}

pub fn addRef(self: *Metadata) void {
    _ = self.ref_count.fetchAdd(1, .monotonic);
}

/// Drops a reference and frees the metadata when it was the last one.
pub fn release(self: *Metadata) void {
    if (self.ref_count.fetchSub(1, .acq_rel) != 1) return;
    const allocator = self.allocator;
    for (self.names, self.values) |n, v| {
        allocator.free(n);
        allocator.free(v);
    }
    allocator.free(self.names);
    allocator.free(self.values);
    allocator.destroy(self);
}

pub fn get(self: *const Metadata, name: []const u8) ?[:0]const u8 {
    for (self.names, self.values) |n, v| {
        if (std.mem.eql(u8, n, name)) return v;
    }
    // Deprecated alias kept for compatibility with libzmq.
    if (std.mem.eql(u8, name, "Identity")) return self.get("Routing-Id");
    return null;
}

test "get and alias" {
    const md = try create(std.testing.allocator, &.{
        .{ .name = "Socket-Type", .value = "DEALER" },
        .{ .name = "Routing-Id", .value = "abc" },
    });
    defer md.release();
    md.addRef();
    md.release();
    try std.testing.expectEqualStrings("DEALER", md.get("Socket-Type").?);
    try std.testing.expectEqualStrings("abc", md.get("Identity").?);
    try std.testing.expect(md.get("User-Id") == null);
}
