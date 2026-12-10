// SPDX-License-Identifier: MPL-2.0
//! ZMQ_SUB: an XSUB that filters incoming messages and takes its
//! subscriptions from ZMQ_SUBSCRIBE / ZMQ_UNSUBSCRIBE instead of send.
//! Port of libzmq's sub.cpp.

const std = @import("std");
const c = @import("zmq_h");
const err = @import("../core/err.zig");
const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const SocketBase = @import("socket_base.zig").SocketBase;
const Options = @import("options.zig").Options;
const XSub = @import("xsub.zig").XSub;

pub const Sub = struct {
    xsub: XSub,

    pub fn initOptions(self: *Sub, options: *Options) void {
        self.xsub.initOptions(options);
        options.filter = true;
    }

    pub fn deinit(self: *Sub, allocator: std.mem.Allocator) void {
        self.xsub.deinit(allocator);
    }

    pub fn xsetsockopt(self: *Sub, s: *SocketBase, option: c_int, optval: []const u8) err.Error!bool {
        if (option != c.ZMQ_SUBSCRIBE and option != c.ZMQ_UNSUBSCRIBE) return false;
        var msg: Msg = undefined;
        if (option == c.ZMQ_SUBSCRIBE) try msg.initSubscribe(optval) else try msg.initCancel(optval);
        defer msg.close() catch unreachable;
        self.xsub.xsend(s, &msg) catch |e| return switch (e) {
            error.Dropped => unreachable, // XSUB never drops
            else => |other| other,
        };
        return true;
    }

    pub fn xgetsockopt(self: *Sub, s: *SocketBase, option: c_int, optval: []u8, optvallen: *usize) err.Error!bool {
        return self.xsub.xgetsockopt(s, option, optval, optvallen);
    }

    pub fn xattachPipe(self: *Sub, s: *SocketBase, pipe: *Pipe, subscribe_to_all: bool, locally_initiated: bool) error{NoMem}!void {
        try self.xsub.xattachPipe(s, pipe, subscribe_to_all, locally_initiated);
    }

    pub fn xsend(_: *Sub, _: *SocketBase, _: *Msg) SocketBase.XError!void {
        return error.NotSup;
    }

    pub fn xhasOut(_: *Sub, _: *SocketBase) bool {
        return false;
    }

    pub fn xrecv(self: *Sub, s: *SocketBase, msg: *Msg) SocketBase.XError!void {
        return self.xsub.xrecv(s, msg);
    }

    pub fn xhasIn(self: *Sub, s: *SocketBase) bool {
        return self.xsub.xhasIn(s);
    }

    pub fn xreadActivated(self: *Sub, s: *SocketBase, pipe: *Pipe) void {
        self.xsub.xreadActivated(s, pipe);
    }

    pub fn xhiccuped(self: *Sub, s: *SocketBase, pipe: *Pipe) void {
        self.xsub.xhiccuped(s, pipe);
    }

    pub fn xwriteActivated(self: *Sub, s: *SocketBase, pipe: *Pipe) void {
        self.xsub.xwriteActivated(s, pipe);
    }

    pub fn xpipeTerminated(self: *Sub, s: *SocketBase, pipe: *Pipe) void {
        self.xsub.xpipeTerminated(s, pipe);
    }
};
