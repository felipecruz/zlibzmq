// SPDX-License-Identifier: MPL-2.0
//! A parallel pipeline: a ventilator PUSHes tasks to worker threads, which
//! PUSH results to a sink. The sink waits on results and on a control
//! socket at once with a Poller, and stops the workers when it is done.
//!
//!   zig build example-pipeline

const std = @import("std");
const zmq = @import("zmq");

const workers = 4;
const tasks = 20;

pub fn main(init: std.process.Init) !void {
    const ctx = try zmq.Context.init(init.gpa);
    defer ctx.deinit();

    const ventilator = try ctx.socket(.push);
    defer ventilator.close();
    try ventilator.bind("inproc://tasks");
    const sink = try ctx.socket(.pull);
    defer sink.close();
    try sink.bind("inproc://results");
    const control = try ctx.socket(.@"pub");
    defer control.close();
    try control.bind("inproc://control");
    const ready = try ctx.socket(.pull);
    defer ready.close();
    try ready.bind("inproc://ready");

    var threads: [workers]std.Thread = undefined;
    for (&threads, 0..) |*t, id| t.* = try std.Thread.spawn(.{}, worker, .{ ctx, id });
    defer for (threads) |t| t.join();

    // Wait until every worker is connected (and subscribed to control),
    // so PUSH spreads the tasks over all of them.
    for (0..workers) |_| _ = try ready.recv(&.{}, .{});

    for (1..tasks + 1) |n| {
        var task: [8]u8 = undefined;
        std.mem.writeInt(u64, &task, n, .little);
        try ventilator.send(&task, .{});
    }

    const poller = try zmq.Poller.init(init.gpa);
    defer poller.deinit();
    try poller.add(sink, .{ .in = true }, null);

    var events: [1]zmq.PollEvent = undefined;
    var sum: u64 = 0;
    var per_worker: [workers]usize = @splat(0);
    var received: usize = 0;
    while (received < tasks) {
        // Report progress if no result comes for a while.
        if ((try poller.wait(&events, 1000)).len == 0) {
            std.debug.print("waiting, {d}/{d} results\n", .{ received, tasks });
            continue;
        }
        var result: [16]u8 = undefined;
        _ = try sink.recv(&result, .{});
        sum += std.mem.readInt(u64, result[0..8], .little);
        per_worker[std.mem.readInt(u64, result[8..16], .little)] += 1;
        received += 1;
    }
    std.debug.print("sum of squares 1..{d} = {d}\n", .{ tasks, sum });
    std.debug.print("tasks per worker: {any}\n", .{per_worker});
    try control.send("stop", .{});
}

fn worker(ctx: zmq.Context, id: usize) void {
    workerOrError(ctx, id) catch |e| std.debug.panic("worker {d}: {t}", .{ id, e });
}

fn workerOrError(ctx: zmq.Context, id: usize) !void {
    const tasks_in = try ctx.socket(.pull);
    defer tasks_in.close();
    try tasks_in.connect("inproc://tasks");
    const results = try ctx.socket(.push);
    defer results.close();
    try results.connect("inproc://results");
    const control = try ctx.socket(.sub);
    defer control.close();
    try control.connect("inproc://control");
    try control.set(.subscribe, "");

    // Tell the sink we're here once the subscription has gone through: a
    // SUB socket's subscription travels with its connection.
    const ready = try ctx.socket(.push);
    defer ready.close();
    try ready.connect("inproc://ready");
    try ready.send("", .{});

    var items = [_]zmq.PollItem{
        .initSocket(tasks_in, .{ .in = true }),
        .initSocket(control, .{ .in = true }),
    };
    while (true) {
        _ = try zmq.poll(&items, null);
        if (items[1].revents.in) return;
        if (items[0].revents.in) {
            var task: [8]u8 = undefined;
            _ = try tasks_in.recv(&task, .{});
            const n = std.mem.readInt(u64, &task, .little);
            var result: [16]u8 = undefined;
            std.mem.writeInt(u64, result[0..8], n * n, .little);
            std.mem.writeInt(u64, result[8..16], id, .little);
            try results.send(&result, .{});
        }
    }
}
