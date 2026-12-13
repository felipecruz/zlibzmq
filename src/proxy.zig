// SPDX-License-Identifier: MPL-2.0
//! zmq_proxy / zmq_proxy_steerable: shuttle messages between a frontend and
//! a backend socket, optionally copying every part to a capture socket and
//! taking PAUSE / RESUME / TERMINATE / STATISTICS commands on a control
//! socket. Port of libzmq's proxy.cpp, in its zmq_poll-based form (libzmq's
//! socket-poller variant only changes how readiness is waited for).

const std = @import("std");
const c = @import("zmq_h");
const err = @import("core/err.zig");
const Msg = @import("core/msg.zig").Msg;
const SocketBase = @import("sock/socket_base.zig").SocketBase;
const zmq_poll = @import("poll/zmq_poll.zig");

/// Messages forwarded per direction before polling again (libzmq's
/// proxy_burst_size), so that one busy side can't starve the other.
const burst_size = 1000;

const State = enum { active, paused, terminated };

const SocketStats = struct { count: u64 = 0, bytes: u64 = 0 };
const EndpointStats = struct { send: SocketStats = .{}, recv: SocketStats = .{} };
const Stats = struct { frontend: EndpointStats = .{}, backend: EndpointStats = .{} };

/// Runs until the context is terminated (error.Term) or, with a control
/// socket, until it receives TERMINATE.
pub fn run(frontend: *SocketBase, backend: *SocketBase, capture: ?*SocketBase, control: ?*SocketBase) err.Error!void {
    var msg: Msg = .empty();
    defer msg.close() catch {};

    var items = [3]zmq_poll.Item{
        .{ .socket = frontend.cHandle(), .fd = 0, .events = c.ZMQ_POLLIN, .revents = 0 },
        .{ .socket = backend.cHandle(), .fd = 0, .events = c.ZMQ_POLLIN, .revents = 0 },
        .{ .socket = if (control) |s| s.cHandle() else null, .fd = 0, .events = c.ZMQ_POLLIN, .revents = 0 },
    };
    // POLLOUT is checked separately: combined with POLLIN it would return
    // immediately most of the time and spin.
    var items_out = [2]zmq_poll.Item{
        .{ .socket = frontend.cHandle(), .fd = 0, .events = c.ZMQ_POLLOUT, .revents = 0 },
        .{ .socket = backend.cHandle(), .fd = 0, .events = c.ZMQ_POLLOUT, .revents = 0 },
    };
    const nitems: c_int = if (control != null) 3 else 2;
    const same = frontend == backend;
    var stats: Stats = .{};
    var state: State = .active;

    while (state != .terminated) {
        _ = try zmq_poll.poll(&items, nitems, -1);

        if (control) |ctl| {
            if (items[2].revents & c.ZMQ_POLLIN != 0) try handleControl(ctl, &state, &stats);
        }
        if (!same) _ = try zmq_poll.poll(&items_out, 2, 0);

        // Requests: frontend -> backend.
        if (state == .active and items[0].revents & c.ZMQ_POLLIN != 0 and
            (same or items_out[1].revents & c.ZMQ_POLLOUT != 0))
            try forward(frontend, backend, capture, &msg, &stats.frontend.recv, &stats.backend.send);

        // Replies: backend -> frontend.
        if (state == .active and !same and items[1].revents & c.ZMQ_POLLIN != 0 and
            items_out[0].revents & c.ZMQ_POLLOUT != 0)
            try forward(backend, frontend, capture, &msg, &stats.backend.recv, &stats.frontend.send);
    }
}

/// Moves up to `burst_size` whole messages from `from` to `to`.
fn forward(from: *SocketBase, to: *SocketBase, capture: ?*SocketBase, msg: *Msg, recving: *SocketStats, sending: *SocketStats) err.Error!void {
    var i: usize = 0;
    while (i < burst_size) : (i += 1) {
        while (true) {
            from.recv(msg, c.ZMQ_DONTWAIT) catch |e| {
                // Running dry after the first message just ends the burst.
                if (e == error.Again and i > 0) return;
                return e;
            };
            const nbytes = msg.size();
            recving.count += 1;
            recving.bytes += nbytes;
            const more = from.rcvmore;
            if (capture) |cap| try copyTo(cap, msg, more);
            try to.send(msg, if (more) c.ZMQ_SNDMORE else 0);
            sending.count += 1;
            sending.bytes += nbytes;
            if (!more) break;
        }
    }
}

fn copyTo(capture: *SocketBase, msg: *Msg, more: bool) err.Error!void {
    var ctrl: Msg = .empty();
    ctrl.copy(msg) catch unreachable;
    capture.send(&ctrl, if (more) c.ZMQ_SNDMORE else 0) catch |e| {
        ctrl.close() catch {};
        return e;
    };
}

fn handleControl(control: *SocketBase, state: *State, stats: *const Stats) err.Error!void {
    var cmd: Msg = .empty();
    defer cmd.close() catch {};
    try control.recv(&cmd, c.ZMQ_DONTWAIT);
    const command = cmd.slice();

    if (std.mem.eql(u8, command, "STATISTICS")) {
        // Eight u64s: frontend recv/send then backend recv/send, each as
        // (messages, bytes).
        const values = [8]u64{
            stats.frontend.recv.count, stats.frontend.recv.bytes,
            stats.frontend.send.count, stats.frontend.send.bytes,
            stats.backend.recv.count,  stats.backend.recv.bytes,
            stats.backend.send.count,  stats.backend.send.bytes,
        };
        for (values, 0..) |v, i| {
            var part: Msg = undefined;
            try part.initBuffer(std.mem.asBytes(&v));
            control.send(&part, if (i < values.len - 1) c.ZMQ_SNDMORE else 0) catch |e| {
                part.close() catch {};
                return e;
            };
        }
        return;
    }

    if (std.mem.eql(u8, command, "PAUSE")) {
        state.* = .paused;
    } else if (std.mem.eql(u8, command, "RESUME")) {
        state.* = .active;
    } else if (std.mem.eql(u8, command, "TERMINATE")) {
        state.* = .terminated;
    }
    // A REP control socket must answer every request.
    if (control.own.options.type == c.ZMQ_REP) {
        var reply: Msg = .empty();
        control.send(&reply, 0) catch |e| {
            reply.close() catch {};
            return e;
        };
    }
}
