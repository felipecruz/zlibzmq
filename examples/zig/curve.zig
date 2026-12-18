// SPDX-License-Identifier: MPL-2.0
//! Encryption and authentication with CURVE, watched through a socket
//! monitor. The server has a key pair; the client knows the server's public
//! key and has a key pair of its own. Everything after the handshake is
//! encrypted; a client with the wrong server key never gets through.
//!
//!   zig build example-curve

const std = @import("std");
const zmq = @import("zmq");

pub fn main(init: std.process.Init) !void {
    const ctx = try zmq.Context.init(init.gpa);
    defer ctx.deinit();

    // Keys are 40-character Z85 text, ready to print or store.
    const server_keys = zmq.curve.keyPair();
    const client_keys = zmq.curve.keyPair();
    std.debug.print("server public key: {s}\n", .{&server_keys.public});

    const server = try ctx.socket(.rep);
    defer server.close();
    try server.set(.curve_server, true);
    try server.set(.curve_secretkey, &server_keys.secret);

    // Report the server's handshakes to a PAIR socket.
    try server.monitor("inproc://server-events", .{
        .accepted = true,
        .handshake_succeeded = true,
        .handshake_failed_protocol = true,
        .handshake_failed_no_detail = true,
    });
    const events = try ctx.socket(.pair);
    defer events.close();
    try events.connect("inproc://server-events");

    try server.bind("tcp://127.0.0.1:*");
    var endpoint_buf: [64]u8 = undefined;
    const endpoint = try server.lastEndpoint(&endpoint_buf);

    // A client that knows the server's key.
    const client = try ctx.socket(.req);
    defer client.close();
    try client.set(.curve_serverkey, &server_keys.public);
    try client.set(.curve_publickey, &client_keys.public);
    try client.set(.curve_secretkey, &client_keys.secret);
    try client.connect(endpoint);

    try printEvent(events); // accepted
    try printEvent(events); // handshake succeeded

    try client.send("attack at dawn", .{});
    var msg = zmq.Message.init();
    defer msg.deinit();
    try server.recvMsg(&msg, .{});
    std.debug.print("server got \"{s}\" over {t}\n", .{ msg.data(), try server.get(.mechanism) });
    try server.send("ok", .{});
    _ = try client.recv(&.{}, .{});

    // A client with the wrong idea of the server's key fails the handshake.
    const intruder = try ctx.socket(.req);
    defer intruder.close();
    const wrong = zmq.curve.keyPair();
    try intruder.set(.curve_serverkey, &wrong.public);
    try intruder.set(.curve_publickey, &client_keys.public);
    try intruder.set(.curve_secretkey, &client_keys.secret);
    try intruder.set(.linger, 0);
    try intruder.connect(endpoint);

    try printEvent(events); // accepted
    try printEvent(events); // handshake failed

    try server.monitor(null, .{});
}

fn printEvent(events: zmq.Socket) !void {
    var buf: [256]u8 = undefined;
    const ev = try zmq.MonitorEvent.recv(events, &buf, .{});
    const name = inline for (@typeInfo(zmq.MonitorEvents).@"struct".field_names) |field| {
        if (comptime field[0] == '_') continue;
        if (@field(ev.event, field)) break field;
    } else "unknown";
    std.debug.print("event: {s} (value {d}) {s} <- {s}\n", .{ name, ev.value(), ev.local, ev.remote });
}
