// SPDX-License-Identifier: MPL-2.0
//! ZMQ_CHANNEL (draft, thread-safe): PAIR without multipart. One peer;
//! further connections are rejected.

const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const SocketBase = @import("socket_base.zig").SocketBase;

pub const Channel = struct {
    pub const thread_safe = true;

    pipe: ?*Pipe = null,

    pub fn xattachPipe(self: *Channel, _: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        if (self.pipe == null) self.pipe = pipe else pipe.terminate(false);
    }

    pub fn xpipeTerminated(self: *Channel, _: *SocketBase, pipe: *Pipe) void {
        if (self.pipe == pipe) self.pipe = null;
    }

    pub fn xreadActivated(_: *Channel, _: *SocketBase, _: *Pipe) void {}

    pub fn xwriteActivated(_: *Channel, _: *SocketBase, _: *Pipe) void {}

    pub fn xsend(self: *Channel, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        if (msg.hasMore()) return error.Inval;
        const pipe = self.pipe orelse return error.Again;
        if (!pipe.write(msg)) return error.Again;
        pipe.flush();
        msg.init();
    }

    pub fn xrecv(self: *Channel, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        msg.close() catch unreachable;
        const pipe = self.pipe orelse {
            msg.init();
            return error.Again;
        };
        // Skip multipart messages.
        var read = pipe.read(msg);
        while (read and msg.hasMore()) {
            while (read and msg.hasMore()) read = pipe.read(msg);
            if (read) read = pipe.read(msg);
        }
        if (!read) {
            msg.init();
            return error.Again;
        }
    }

    pub fn xhasIn(self: *Channel, _: *SocketBase) bool {
        const pipe = self.pipe orelse return false;
        return pipe.checkRead();
    }

    pub fn xhasOut(self: *Channel, _: *SocketBase) bool {
        const pipe = self.pipe orelse return false;
        return pipe.checkWrite();
    }
};
