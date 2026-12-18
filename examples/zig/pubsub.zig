// SPDX-License-Identifier: MPL-2.0
//! Publish/subscribe with topics and multipart messages. The publisher is
//! an XPUB socket, which also receives subscriptions: it waits for the
//! subscriber's before publishing, so nothing is lost to the "slow joiner"
//! (a SUB only gets what is published after its subscription arrives).
//!
//!   zig build example-pubsub

const std = @import("std");
const zmq = @import("zmq");

pub fn main(init: std.process.Init) !void {
    const ctx = try zmq.Context.init(init.gpa);
    defer ctx.deinit();

    const publisher = try ctx.socket(.xpub);
    defer publisher.close();
    try publisher.bind("inproc://weather");

    const subscriber = try ctx.socket(.sub);
    defer subscriber.close();
    try subscriber.connect("inproc://weather");
    // Topics are prefixes of the first part: "temp." matches "temp.lisbon".
    try subscriber.set(.subscribe, "temp.");

    // A subscription arrives as a message: 1, then the topic.
    var sub_msg: [32]u8 = undefined;
    const n = try publisher.recv(&sub_msg, .{});
    std.debug.print("subscribed: {s}\n", .{sub_msg[1..n]});

    // Topic, then payload. Only the two "temp." ones get through.
    try publisher.sendMultipart(&.{ "temp.lisbon", "18C" }, .{});
    try publisher.sendMultipart(&.{ "wind.lisbon", "12 km/h" }, .{});
    try publisher.sendMultipart(&.{ "temp.porto", "15C" }, .{});

    for (0..2) |_| {
        const parts = try subscriber.recvMultipart(init.gpa, .{});
        defer zmq.freeMultipart(init.gpa, parts);
        std.debug.print("{s} = {s}\n", .{ parts[0].data(), parts[1].data() });
    }
}
