// SPDX-License-Identifier: MPL-2.0
//! ZMQ_PEER (draft, thread-safe): a SERVER that also connects, learning the
//! routing id of each outgoing connection (zmq_connect_peer).

const std = @import("std");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const SocketBase = @import("socket_base.zig").SocketBase;
const Options = @import("options.zig").Options;
const Server = @import("server.zig").Server;

pub const Peer = struct {
    pub const thread_safe = true;

    server: Server,
    /// Routing id of the most recently attached pipe.
    last_routing_id: u32 = 0,

    pub fn init() Peer {
        return .{ .server = .init() };
    }

    pub fn initOptions(_: *Peer, options: *Options) void {
        options.can_send_hello_msg = true;
        options.can_recv_disconnect_msg = true;
        options.can_recv_hiccup_msg = true;
    }

    pub fn deinit(self: *Peer, allocator: std.mem.Allocator) void {
        self.server.deinit(allocator);
    }

    pub fn xattachPipe(self: *Peer, s: *SocketBase, pipe: *Pipe, subscribe_to_all: bool, locally_initiated: bool) error{NoMem}!void {
        try self.server.xattachPipe(s, pipe, subscribe_to_all, locally_initiated);
        self.last_routing_id = pipe.server_routing_id;
    }

    pub fn xpipeTerminated(self: *Peer, s: *SocketBase, pipe: *Pipe) void {
        self.server.xpipeTerminated(s, pipe);
    }

    pub fn xreadActivated(self: *Peer, s: *SocketBase, pipe: *Pipe) void {
        self.server.xreadActivated(s, pipe);
    }

    pub fn xwriteActivated(self: *Peer, s: *SocketBase, pipe: *Pipe) void {
        self.server.xwriteActivated(s, pipe);
    }

    pub fn xsend(self: *Peer, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        return self.server.xsend(s, msg);
    }

    pub fn xrecv(self: *Peer, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        return self.server.xrecv(s, msg);
    }

    pub fn xhasIn(self: *Peer, s: *SocketBase) bool {
        return self.server.xhasIn(s);
    }

    pub fn xhasOut(self: *Peer, s: *SocketBase) bool {
        return self.server.xhasOut(s);
    }
};
