// SPDX-License-Identifier: MPL-2.0
//! ZMQ_PAIR: exclusive connection to a single peer.

const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const SocketBase = @import("socket_base.zig").SocketBase;

pub const Pair = struct {
    pipe: ?*Pipe = null,

    pub fn xattachPipe(self: *Pair, _: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        // Only one peer: further connections are rejected.
        if (self.pipe == null) self.pipe = pipe else pipe.terminate(false);
    }

    pub fn xpipeTerminated(self: *Pair, _: *SocketBase, pipe: *Pipe) void {
        if (self.pipe == pipe) self.pipe = null;
    }

    pub fn xreadActivated(_: *Pair, _: *SocketBase, _: *Pipe) void {
        // There's just one pipe; nothing to do.
    }

    pub fn xwriteActivated(_: *Pair, _: *SocketBase, _: *Pipe) void {}

    pub fn xsend(self: *Pair, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        const pipe = self.pipe orelse return error.Again;
        if (!pipe.write(msg)) return error.Again;
        if (!msg.hasMore()) pipe.flush();
        msg.init();
    }

    pub fn xrecv(self: *Pair, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        msg.close() catch unreachable;
        const pipe = self.pipe orelse {
            msg.init();
            return error.Again;
        };
        if (!pipe.read(msg)) {
            msg.init();
            return error.Again;
        }
    }

    pub fn xhasIn(self: *Pair, _: *SocketBase) bool {
        const pipe = self.pipe orelse return false;
        return pipe.checkRead();
    }

    pub fn xhasOut(self: *Pair, _: *SocketBase) bool {
        const pipe = self.pipe orelse return false;
        return pipe.checkWrite();
    }
};
