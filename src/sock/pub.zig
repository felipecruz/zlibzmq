// SPDX-License-Identifier: MPL-2.0
//! ZMQ_PUB: an XPUB that never receives (subscriptions are still processed).
//! Port of libzmq's pub.cpp.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const SocketBase = @import("socket_base.zig").SocketBase;
const XPub = @import("xpub.zig").XPub;

pub const Pub = struct {
    xpub: XPub,

    pub fn deinit(self: *Pub, allocator: std.mem.Allocator) void {
        self.xpub.deinit(allocator);
    }

    pub fn xsetsockopt(self: *Pub, s: *SocketBase, option: c_int, optval: []const u8) err.Error!bool {
        return self.xpub.xsetsockopt(s, option, optval);
    }

    pub fn xgetsockopt(self: *Pub, s: *SocketBase, option: c_int, optval: []u8, optvallen: *usize) err.Error!bool {
        return self.xpub.xgetsockopt(s, option, optval, optvallen);
    }

    pub fn xattachPipe(self: *Pub, s: *SocketBase, pipe: *Pipe, subscribe_to_all: bool, locally_initiated: bool) error{NoMem}!void {
        // Nobody would read a delimiter we send back: terminate right away.
        pipe.setNoDelay();
        try self.xpub.xattachPipe(s, pipe, subscribe_to_all, locally_initiated);
    }

    pub fn xsend(self: *Pub, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        return self.xpub.xsend(s, msg);
    }

    pub fn xhasOut(self: *Pub, s: *SocketBase) bool {
        return self.xpub.xhasOut(s);
    }

    pub fn xrecv(_: *Pub, _: *SocketBase, _: *Msg) SocketBase.XError!void {
        return error.NotSup;
    }

    pub fn xhasIn(_: *Pub, _: *SocketBase) bool {
        return false;
    }

    pub fn xreadActivated(self: *Pub, s: *SocketBase, pipe: *Pipe) void {
        self.xpub.xreadActivated(s, pipe);
    }

    pub fn xwriteActivated(self: *Pub, s: *SocketBase, pipe: *Pipe) void {
        self.xpub.xwriteActivated(s, pipe);
    }

    pub fn xpipeTerminated(self: *Pub, s: *SocketBase, pipe: *Pipe) void {
        self.xpub.xpipeTerminated(s, pipe);
    }
};
