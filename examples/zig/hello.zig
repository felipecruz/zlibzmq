// SPDX-License-Identifier: MPL-2.0
//! Request/reply: a server thread answers "World" to each "Hello".
//!
//!   zig build example-hello

const std = @import("std");
const zmq = @import("zmq");

pub fn main(init: std.process.Init) !void {
    // The context runs the I/O threads; its allocator must be thread-safe.
    const ctx = try zmq.Context.init(init.gpa);
    defer ctx.deinit();

    // Bind to any free port and ask which one we got.
    const server = try ctx.socket(.rep);
    defer server.close();
    try server.bind("tcp://127.0.0.1:*");
    var endpoint_buf: [64]u8 = undefined;
    const endpoint = try server.lastEndpoint(&endpoint_buf);

    const thread = try std.Thread.spawn(.{}, serve, .{server});
    defer thread.join();

    const client = try ctx.socket(.req);
    defer client.close();
    try client.connect(endpoint);

    for (0..3) |i| {
        try client.send("Hello", .{});
        var reply: [16]u8 = undefined;
        const n = try client.recv(&reply, .{});
        std.debug.print("request {d}: {s}\n", .{ i, reply[0..n] });
    }
    try client.send("bye", .{});
    _ = try client.recv(&.{}, .{});
}

fn serve(server: zmq.Socket) void {
    serveOrError(server) catch |e| std.debug.panic("server: {t}", .{e});
}

fn serveOrError(server: zmq.Socket) !void {
    while (true) {
        var request: [16]u8 = undefined;
        const n = try server.recv(&request, .{});
        if (std.mem.eql(u8, request[0..n], "bye")) return server.send("", .{});
        try server.send("World", .{});
    }
}
