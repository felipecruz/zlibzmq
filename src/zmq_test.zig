// SPDX-License-Identifier: MPL-2.0
//! Tests of the native Zig API (src/zmq.zig), through the API only.

const std = @import("std");
const zmq = @import("zmq.zig");
const testing = std.testing;

fn newContext() !zmq.Context {
    return zmq.Context.init(testing.allocator);
}

test "REQ/REP over inproc" {
    const ctx = try newContext();
    defer ctx.deinit();
    const rep = try ctx.socket(.rep);
    defer rep.close();
    const req = try ctx.socket(.req);
    defer req.close();
    try rep.bind("inproc://reqrep");
    try req.connect("inproc://reqrep");

    try req.send("hello", .{});
    var buf: [16]u8 = undefined;
    const n = try rep.recv(&buf, .{});
    try testing.expectEqualStrings("hello", buf[0..n]);
    try rep.sendConst("world", .{});
    const reply = try req.recvAlloc(testing.allocator, .{});
    defer testing.allocator.free(reply);
    try testing.expectEqualStrings("world", reply);

    // REQ must wait for the reply before sending again.
    try req.send("one", .{});
    try testing.expectError(error.Fsm, req.send("two", .{}));
}

test "recv reports the full size of a truncated part" {
    const ctx = try newContext();
    defer ctx.deinit();
    const push = try ctx.socket(.push);
    defer push.close();
    const pull = try ctx.socket(.pull);
    defer pull.close();
    try pull.bind("inproc://truncate");
    try push.connect("inproc://truncate");
    try push.send("0123456789", .{});
    var buf: [4]u8 = undefined;
    try testing.expectEqual(@as(usize, 10), try pull.recv(&buf, .{}));
    try testing.expectEqualStrings("0123", &buf);
}

test "dontwait fails with error.Again" {
    const ctx = try newContext();
    defer ctx.deinit();
    const pull = try ctx.socket(.pull);
    defer pull.close();
    var buf: [1]u8 = undefined;
    try testing.expectError(error.Again, pull.recv(&buf, .{ .dontwait = true }));
}

test "TCP with a wildcard port, multipart messages" {
    const ctx = try newContext();
    defer ctx.deinit();
    const router = try ctx.socket(.router);
    defer router.close();
    const dealer = try ctx.socket(.dealer);
    defer dealer.close();
    try router.bind("tcp://127.0.0.1:*");
    var ep_buf: [64]u8 = undefined;
    const endpoint = try router.lastEndpoint(&ep_buf);
    try testing.expect(std.mem.startsWith(u8, endpoint, "tcp://127.0.0.1:"));
    try dealer.set(.routing_id, "D1");
    try dealer.connect(endpoint);

    try dealer.sendMultipart(&.{ "a", "", "ccc" }, .{});
    const parts = try router.recvMultipart(testing.allocator, .{});
    defer zmq.freeMultipart(testing.allocator, parts);
    try testing.expectEqual(@as(usize, 4), parts.len);
    try testing.expectEqualStrings("D1", parts[0].data());
    try testing.expectEqualStrings("a", parts[1].data());
    try testing.expectEqualStrings("", parts[2].data());
    try testing.expectEqualStrings("ccc", parts[3].data());
    try testing.expect(parts[0].more() and !parts[3].more());
    try testing.expectEqualStrings("DEALER", parts[1].property("Socket-Type").?);
    try testing.expect(parts[1].property("Peer-Address") != null);

    // Route a reply back by the routing id.
    try router.send("D1", .{ .more = true });
    try router.send("back", .{});
    var buf: [8]u8 = undefined;
    const n = try dealer.recv(&buf, .{});
    try testing.expectEqualStrings("back", buf[0..n]);
    try testing.expect(!try dealer.more());
}

test "typed socket options" {
    const ctx = try newContext();
    defer ctx.deinit();
    const s = try ctx.socket(.sub);
    defer s.close();

    try s.set(.linger, 0);
    try testing.expectEqual(@as(c_int, 0), try s.get(.linger));
    try s.set(.rcvhwm, 42);
    try testing.expectEqual(@as(c_int, 42), try s.get(.rcvhwm));
    try s.set(.affinity, 3);
    try testing.expectEqual(@as(u64, 3), try s.get(.affinity));
    try s.set(.maxmsgsize, 1 << 20);
    try testing.expectEqual(@as(i64, 1 << 20), try s.get(.maxmsgsize));
    try s.set(.ipv6, true);
    try testing.expect(try s.get(.ipv6));
    try testing.expectEqual(zmq.SocketType.sub, try s.get(.type));
    try testing.expectEqual(zmq.Mechanism.null, try s.get(.mechanism));
    try testing.expect(!try s.get(.thread_safe));
    try testing.expectEqual(zmq.PollEvents.none, try s.get(.events));
    try s.set(.subscribe, "topic");
    try testing.expectError(error.Inval, s.set(.rcvhwm, -1));

    try s.set(.plain_username, "admin");
    try testing.expectEqual(zmq.Mechanism.plain, try s.get(.mechanism));
    var buf: [16]u8 = undefined;
    try testing.expectEqualStrings("admin\x00", try s.getBytes(.plain_username, &buf));
}

test "context options" {
    const ctx = try newContext();
    defer ctx.deinit();
    try ctx.set(.io_threads, 2);
    try testing.expectEqual(@as(c_int, 2), try ctx.get(.io_threads));
    try testing.expectEqual(@as(c_int, 1023), try ctx.get(.max_sockets));
    try testing.expectError(error.Inval, ctx.set(.max_sockets, 0));
    try ctx.setThreadNamePrefix("test");
}

test "shutdown interrupts a blocking recv" {
    const ctx = try newContext();
    defer ctx.deinit();
    const pull = try ctx.socket(.pull);
    defer pull.close();
    const t = try std.Thread.spawn(.{}, struct {
        fn run(cx: zmq.Context) void {
            cx.shutdown();
        }
    }.run, .{ctx});
    var buf: [1]u8 = undefined;
    try testing.expectError(error.Term, pull.recv(&buf, .{}));
    t.join();
}

test "messages: copy, clone, sizes" {
    var a = try zmq.Message.initCopy("payload larger than a very small message");
    defer a.deinit();
    var b = try a.clone();
    defer b.deinit();
    try testing.expectEqualStrings(a.data(), b.data());
    try testing.expectEqual(a.data().ptr, b.data().ptr);

    var sized = try zmq.Message.initSize(3);
    defer sized.deinit();
    @memcpy(sized.data(), "abc");
    try testing.expectEqual(@as(usize, 3), sized.size());

    var empty = zmq.Message.init();
    defer empty.deinit();
    try testing.expectEqual(@as(usize, 0), empty.size());
    try testing.expect(empty.property("Socket-Type") == null);
}

test "sendMsg empties the message" {
    const ctx = try newContext();
    defer ctx.deinit();
    const a = try ctx.socket(.pair);
    defer a.close();
    const b = try ctx.socket(.pair);
    defer b.close();
    try a.bind("inproc://sendmsg");
    try b.connect("inproc://sendmsg");

    const xs: [100]u8 = @splat('x');
    var msg = try zmq.Message.initCopy(&xs);
    defer msg.deinit();
    try a.sendMsg(&msg, .{});
    try testing.expectEqual(@as(usize, 0), msg.size());
    var in = zmq.Message.init();
    defer in.deinit();
    try b.recvMsg(&in, .{});
    try testing.expectEqualStrings(&xs, in.data());
}

test "Poller and poll" {
    const ctx = try newContext();
    defer ctx.deinit();
    const pull1 = try ctx.socket(.pull);
    defer pull1.close();
    const pull2 = try ctx.socket(.pull);
    defer pull2.close();
    const push = try ctx.socket(.push);
    defer push.close();
    try pull1.bind("inproc://p1");
    try pull2.bind("inproc://p2");
    try push.connect("inproc://p2");

    const poller = try zmq.Poller.init(testing.allocator);
    defer poller.deinit();
    var tag1: u8 = 1;
    var tag2: u8 = 2;
    try poller.add(pull1, .{ .in = true }, &tag1);
    try poller.add(pull2, .{ .in = true }, &tag2);
    try testing.expectEqual(@as(usize, 2), poller.size());

    var events: [4]zmq.PollEvent = undefined;
    try testing.expectEqual(@as(usize, 0), (try poller.wait(&events, 0)).len);

    try push.send("ping", .{});
    const ready = try poller.wait(&events, null);
    try testing.expectEqual(@as(usize, 1), ready.len);
    try testing.expect(ready[0].events.in);
    try testing.expectEqual(@as(?*anyopaque, &tag2), ready[0].user_data);
    try testing.expectEqual(pull2.impl, ready[0].socket().?.impl);

    var items = [_]zmq.PollItem{
        .initSocket(pull1, .{ .in = true }),
        .initSocket(pull2, .{ .in = true }),
    };
    try testing.expectEqual(@as(usize, 1), try zmq.poll(&items, 1000));
    try testing.expect(!items[0].revents.in);
    try testing.expect(items[1].revents.in);

    try poller.remove(pull2);
    try testing.expectEqual(@as(usize, 1), poller.size());
}

test "monitor events" {
    const ctx = try newContext();
    defer ctx.deinit();
    const server = try ctx.socket(.rep);
    defer server.close();
    try server.monitor("inproc://monitor", .{ .listening = true, .accepted = true, .handshake_succeeded = true });
    const mon = try ctx.socket(.pair);
    defer mon.close();
    try mon.connect("inproc://monitor");

    try server.bind("tcp://127.0.0.1:*");
    var buf: [128]u8 = undefined;
    var ev = try zmq.MonitorEvent.recv(mon, &buf, .{});
    try testing.expect(ev.event.listening);
    try testing.expect(std.mem.startsWith(u8, ev.local, "tcp://127.0.0.1:"));

    var ep_buf: [64]u8 = undefined;
    const client = try ctx.socket(.req);
    defer client.close();
    try client.connect(try server.lastEndpoint(&ep_buf));
    ev = try zmq.MonitorEvent.recv(mon, &buf, .{});
    try testing.expect(ev.event.accepted);
    ev = try zmq.MonitorEvent.recv(mon, &buf, .{});
    try testing.expect(ev.event.handshake_succeeded);
    try testing.expect(ev.remote.len > 0);
    try server.monitor(null, .{});
}

test "CURVE between a server and a client" {
    const ctx = try newContext();
    defer ctx.deinit();
    const server_keys = zmq.curve.keyPair();
    const client_keys = zmq.curve.keyPair();
    try testing.expectEqual(server_keys.public, try zmq.curve.publicKey(&server_keys.secret));

    const server = try ctx.socket(.rep);
    defer server.close();
    try server.set(.curve_server, true);
    try server.set(.curve_secretkey, &server_keys.secret);
    try server.bind("tcp://127.0.0.1:*");
    try testing.expectEqual(zmq.Mechanism.curve, try server.get(.mechanism));

    const client = try ctx.socket(.req);
    defer client.close();
    try client.set(.curve_serverkey, &server_keys.public);
    try client.set(.curve_publickey, &client_keys.public);
    try client.set(.curve_secretkey, &client_keys.secret);
    var ep_buf: [64]u8 = undefined;
    try client.connect(try server.lastEndpoint(&ep_buf));

    try client.send("secret", .{});
    var buf: [16]u8 = undefined;
    const n = try server.recv(&buf, .{});
    try testing.expectEqualStrings("secret", buf[0..n]);

    var key: [41]u8 = undefined;
    try testing.expectEqualStrings(&server_keys.secret, (try server.getBytes(.curve_secretkey, &key))[0..40]);
}

test "Z85" {
    const data = [_]u8{ 0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B };
    var text: [10]u8 = undefined;
    try testing.expectEqualStrings("HelloWorld", try zmq.z85.encode(&text, &data));
    var back: [8]u8 = undefined;
    try testing.expectEqualSlices(u8, &data, try zmq.z85.decode(&back, "HelloWorld"));
    try testing.expectError(error.Inval, zmq.z85.encode(&text, data[0..3]));
}

test "steerable proxy" {
    const ctx = try newContext();
    defer ctx.deinit();
    const frontend = try ctx.socket(.pull);
    defer frontend.close();
    const backend = try ctx.socket(.push);
    defer backend.close();
    const control = try ctx.socket(.pair);
    defer control.close();
    try frontend.bind("inproc://front");
    try backend.bind("inproc://back");
    try control.bind("inproc://control");

    const t = try std.Thread.spawn(.{}, struct {
        fn run(f: zmq.Socket, b: zmq.Socket, ctl: zmq.Socket) void {
            zmq.proxySteerable(f, b, null, ctl) catch |e| std.debug.panic("proxy: {t}", .{e});
        }
    }.run, .{ frontend, backend, control });

    const in = try ctx.socket(.push);
    defer in.close();
    const out = try ctx.socket(.pull);
    defer out.close();
    const steer = try ctx.socket(.pair);
    defer steer.close();
    try in.connect("inproc://front");
    try out.connect("inproc://back");
    try steer.connect("inproc://control");

    try in.send("through", .{});
    var buf: [16]u8 = undefined;
    const n = try out.recv(&buf, .{});
    try testing.expectEqualStrings("through", buf[0..n]);
    try steer.send("TERMINATE", .{});
    t.join();
}

test "SERVER and CLIENT routing ids" {
    const ctx = try newContext();
    defer ctx.deinit();
    const server = try ctx.socket(.server);
    defer server.close();
    const client = try ctx.socket(.client);
    defer client.close();
    try testing.expect(try server.get(.thread_safe));
    try server.bind("inproc://server");
    try client.connect("inproc://server");

    try client.send("hi", .{});
    var msg = zmq.Message.init();
    defer msg.deinit();
    try server.recvMsg(&msg, .{});
    const id = msg.routingId();
    try testing.expect(id != 0);

    var reply = try zmq.Message.initCopy("hello");
    defer reply.deinit();
    try reply.setRoutingId(id);
    try server.sendMsg(&reply, .{});
    var buf: [8]u8 = undefined;
    const n = try client.recv(&buf, .{});
    try testing.expectEqualStrings("hello", buf[0..n]);
}

test "RADIO and DISH groups" {
    const ctx = try newContext();
    defer ctx.deinit();
    const radio = try ctx.socket(.radio);
    defer radio.close();
    const dish = try ctx.socket(.dish);
    defer dish.close();
    try dish.bind("inproc://radio");
    try dish.join("weather");
    try radio.connect("inproc://radio");

    // The join travels to the radio asynchronously: send until it arrives.
    var msg = zmq.Message.init();
    defer msg.deinit();
    var tries: usize = 0;
    while (true) : (tries += 1) {
        var out = try zmq.Message.initCopy("sunny");
        defer out.deinit();
        try out.setGroup("weather");
        try radio.sendMsg(&out, .{});
        var items = [_]zmq.PollItem{.initSocket(dish, .{ .in = true })};
        if (try zmq.poll(&items, 10) > 0) break;
        try testing.expect(tries < 500);
    }
    try dish.recvMsg(&msg, .{});
    try testing.expectEqualStrings("weather", msg.group());
    try testing.expectEqualStrings("sunny", msg.data());
}

test "has and version" {
    try testing.expect(zmq.has("curve"));
    try testing.expect(!zmq.has("pgm"));
    try testing.expectEqual(@as(usize, 4), zmq.version.major);
}

// ---------------------------------------------------------------------------
// The examples in the doc comments of src/zmq.zig, kept compiling and
// working here. Update both together.

fn handle(_: []const u8) void {}

fn docWorker(ctx: zmq.Context) !void {
    const pull = try ctx.socket(.pull);
    defer pull.close();
    try pull.connect("inproc://jobs");
    var buf: [64]u8 = undefined;
    while (true) {
        const n = pull.recv(&buf, .{}) catch |e| switch (e) {
            error.Term => return, // the context is going away
            else => return e,
        };
        handle(buf[0..@min(n, buf.len)]);
    }
}

test "doc: Context" {
    const ctx = try zmq.Context.init(std.heap.smp_allocator);
    defer ctx.deinit();

    try ctx.set(.io_threads, 2);
    const push = try ctx.socket(.push);
    defer push.close();
    try push.bind("inproc://jobs");

    const t = try std.Thread.spawn(.{}, docWorker, .{ctx});
    try push.send("job", .{});
    ctx.shutdown(); // as deinit would, without waiting
    t.join();
}

test "doc: ContextOption" {
    const ctx = try newContext();
    defer ctx.deinit();
    try ctx.set(.io_threads, 4);
    try ctx.set(.max_sockets, 4096);
    try ctx.setThreadNamePrefix("myapp");
    try testing.expectEqual(@as(c_int, 4096), try ctx.get(.max_sockets));
}

fn docSocketRecv(sub: zmq.Socket) !?usize {
    var buf: [256]u8 = undefined;
    const n = sub.recv(&buf, .{}) catch |e| switch (e) {
        error.Again => return null, // nothing within a second
        else => return e,
    };
    return n;
}

test "doc: Socket and SocketType" {
    const ctx = try newContext();
    defer ctx.deinit();
    const publisher = try ctx.socket(.@"pub");
    defer publisher.close();
    try publisher.bind("tcp://127.0.0.1:*");
    var ep: [64]u8 = undefined;

    const sub = try ctx.socket(.sub);
    defer sub.close();
    try sub.set(.subscribe, "weather.");
    try sub.set(.rcvtimeo, 100);
    try sub.connect(try publisher.lastEndpoint(&ep));
    try testing.expectEqual(@as(?usize, null), try docSocketRecv(sub));

    // The subscription has arrived when a published message gets through.
    while (true) {
        try publisher.sendMultipart(&.{ "weather.lisbon", "18C" }, .{});
        var items = [_]zmq.PollItem{.initSocket(sub, .{ .in = true })};
        if (try zmq.poll(&items, 10) > 0) break;
    }
    const parts = try sub.recvMultipart(testing.allocator, .{});
    defer zmq.freeMultipart(testing.allocator, parts);
    try testing.expectEqualStrings("weather.lisbon", parts[0].data());
    try testing.expectEqualStrings("18C", parts[1].data());

    const server = try ctx.socket(.server);
    defer server.close();
}

test "doc: SocketOption" {
    const ctx = try newContext();
    defer ctx.deinit();
    const socket = try ctx.socket(.dealer);
    defer socket.close();
    try socket.set(.linger, 0);
    try socket.set(.sndhwm, 10_000);
    try socket.set(.routing_id, "worker-1");
    try socket.set(.immediate, true);
    try socket.set(.maxmsgsize, 1 << 20);
    try testing.expectEqual(zmq.SocketType.dealer, try socket.get(.type));
    try testing.expect((try socket.get(.events)).out == false);
    var buf: [256]u8 = undefined;
    try testing.expectEqualStrings("worker-1", try socket.getBytes(.routing_id, &buf));
    try testing.expectError(error.Inval, socket.set(.subscribe, "x"));
}

test "doc: Message and PollEvents" {
    const ctx = try newContext();
    defer ctx.deinit();
    const socket = try ctx.socket(.pair);
    defer socket.close();
    const peer = try ctx.socket(.pair);
    defer peer.close();
    try socket.bind("inproc://doc-message");
    try peer.connect("inproc://doc-message");

    var out = try zmq.Message.initSize(1024);
    defer out.deinit();
    @memset(out.data(), 0);
    try socket.sendMsg(&out, .{});
    try testing.expectEqual(@as(usize, 0), out.size());

    const now = try peer.get(.events);
    try testing.expect(now.in);
    var msg = zmq.Message.init();
    defer msg.deinit();
    try peer.recvMsg(&msg, .{});
    try testing.expectEqual(@as(usize, 1024), msg.size());
    // No metadata over inproc, as in libzmq: it comes from the handshake.
    try testing.expectEqualStrings("?", msg.property("Socket-Type") orelse "?");
}

test "doc: Poller and PollItem" {
    const ctx = try newContext();
    defer ctx.deinit();
    const jobs = try ctx.socket(.pull);
    defer jobs.close();
    const control = try ctx.socket(.pull);
    defer control.close();
    try jobs.bind("inproc://doc-jobs");
    try control.bind("inproc://doc-control");
    const jobs_in = try ctx.socket(.push);
    defer jobs_in.close();
    const control_in = try ctx.socket(.push);
    defer control_in.close();
    try jobs_in.connect("inproc://doc-jobs");
    try control_in.connect("inproc://doc-control");
    try jobs_in.send("job", .{});

    const poller = try zmq.Poller.init(testing.allocator);
    defer poller.deinit();
    try poller.add(jobs, .{ .in = true }, null);
    try poller.add(control, .{ .in = true }, null);

    var handled: usize = 0;
    var events: [2]zmq.PollEvent = undefined;
    loop: while (true) {
        const ready = try poller.wait(&events, 1000);
        if (ready.len == 0) continue;
        for (ready) |ev| {
            const s = ev.socket().?;
            if (s.eql(control)) break :loop;
            var buf: [256]u8 = undefined;
            const n = try s.recv(&buf, .{});
            handle(buf[0..@min(n, buf.len)]);
            handled += 1;
            try control_in.send("stop", .{});
        }
    }
    try testing.expectEqual(@as(usize, 1), handled);

    var items = [_]zmq.PollItem{
        .initSocket(jobs, .{ .in = true }),
        .initSocket(control, .{ .in = true }),
    };
    try testing.expectEqual(@as(usize, 1), try zmq.poll(&items, 100));
    try testing.expect(!items[0].revents.in and items[1].revents.in);
}

test "doc: MonitorEvent and MonitorEvents" {
    const ctx = try newContext();
    defer ctx.deinit();
    const server = try ctx.socket(.rep);
    defer server.close();
    try server.monitor("inproc://server-events", .{
        .accepted = true,
        .handshake_succeeded = true,
        .disconnected = true,
    });
    const events = try ctx.socket(.pair);
    defer events.close();
    try events.connect("inproc://server-events");
    try server.bind("tcp://127.0.0.1:*");
    var ep: [64]u8 = undefined;
    const client = try ctx.socket(.req);
    defer client.close();
    try client.connect(try server.lastEndpoint(&ep));

    var buf: [256]u8 = undefined;
    const ev = try zmq.MonitorEvent.recv(events, &buf, .{});
    try testing.expect(ev.event.accepted);
    try testing.expect(ev.local.len > 0 and ev.remote.len > 0);

    const other = try ctx.socket(.req);
    defer other.close();
    try other.monitor("inproc://everything", .all);
}

test "doc: curve, z85 and Error" {
    const ctx = try newContext();
    defer ctx.deinit();
    const server = try ctx.socket(.rep);
    defer server.close();
    const client = try ctx.socket(.req);
    defer client.close();

    const server_keys = zmq.curve.keyPair();
    try server.set(.curve_server, true);
    try server.set(.curve_secretkey, &server_keys.secret);
    const client_keys = zmq.curve.keyPair();
    try client.set(.curve_serverkey, &server_keys.public);
    try client.set(.curve_publickey, &client_keys.public);
    try client.set(.curve_secretkey, &client_keys.secret);
    try testing.expectEqual(zmq.Mechanism.curve, try client.get(.mechanism));

    var text: [10]u8 = undefined;
    const encoded = try zmq.z85.encode(&text, &.{ 0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B });
    try testing.expectEqualStrings("HelloWorld", encoded);
    var bytes: [8]u8 = undefined;
    _ = try zmq.z85.decode(&bytes, encoded);

    // Nobody to send to: a non-blocking send fails with error.Again.
    const data = "x";
    client.send(data, .{ .dontwait = true }) catch |e| switch (e) {
        error.Again => {},
        error.Term => return,
        else => return e,
    };
}
