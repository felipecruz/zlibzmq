// SPDX-License-Identifier: MPL-2.0
//! Z85 encoding (ZeroMQ RFC 32).

const std = @import("std");

const encoder = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

const decoder: [96]u8 = blk: {
    var table: [96]u8 = @splat(0xFF);
    for (encoder, 0..) |ch, i| table[ch - 32] = i;
    break :blk table;
};

pub fn encodedLen(size: usize) usize {
    return size * 5 / 4;
}

/// Encodes `data` (length must be a multiple of 4) into `dest`, which must
/// hold `encodedLen(data.len)` bytes. Returns the written slice.
pub fn encode(dest: []u8, data: []const u8) error{Inval}![]u8 {
    if (data.len % 4 != 0) return error.Inval;
    std.debug.assert(dest.len >= encodedLen(data.len));
    var out: usize = 0;
    var i: usize = 0;
    while (i < data.len) : (i += 4) {
        var value = std.mem.readInt(u32, data[i..][0..4], .big);
        var j: usize = 5;
        while (j > 0) {
            j -= 1;
            dest[out + j] = encoder[value % 85];
            value /= 85;
        }
        out += 5;
    }
    return dest[0..out];
}

/// Decodes `string` (length must be a non-zero multiple of 5) into `dest`,
/// which must hold `string.len * 4 / 5` bytes.
pub fn decode(dest: []u8, string: []const u8) error{Inval}![]u8 {
    if (string.len < 5 or string.len % 5 != 0) return error.Inval;
    std.debug.assert(dest.len >= string.len * 4 / 5);
    var out: usize = 0;
    var i: usize = 0;
    while (i < string.len) : (i += 5) {
        var value: u32 = 0;
        for (string[i..][0..5]) |ch| {
            if (ch < 32 or ch - 32 >= decoder.len) return error.Inval;
            const digit = decoder[ch - 32];
            if (digit == 0xFF) return error.Inval;
            value = std.math.mul(u32, value, 85) catch return error.Inval;
            value = std.math.add(u32, value, digit) catch return error.Inval;
        }
        std.mem.writeInt(u32, dest[out..][0..4], value, .big);
        out += 4;
    }
    return dest[0..out];
}

test "rfc 32 test vector" {
    const data = [_]u8{ 0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B };
    var buf: [10]u8 = undefined;
    try std.testing.expectEqualStrings("HelloWorld", try encode(&buf, &data));
    var back: [8]u8 = undefined;
    try std.testing.expectEqualSlices(u8, &data, try decode(&back, "HelloWorld"));
}

test "invalid input" {
    var buf: [16]u8 = undefined;
    try std.testing.expectError(error.Inval, encode(&buf, "abc"));
    try std.testing.expectError(error.Inval, decode(&buf, "abcd"));
    try std.testing.expectError(error.Inval, decode(&buf, "%%%%%")); // > 0xffffffff
    try std.testing.expectError(error.Inval, decode(&buf, "abcd\""));
}
