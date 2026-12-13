// SPDX-License-Identifier: MPL-2.0
//! ZMQ_DGRAM (draft): raw UDP datagrams. Binds a udp:// endpoint (it
//! can't connect); each message is two parts, the peer's "ip:port" then
//! the body, in both directions. Port of libzmq's dgram.cpp.

const Msg = @import("../core/msg.zig").Msg;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const Options = @import("options.zig").Options;
const SocketBase = @import("socket_base.zig").SocketBase;

pub const Dgram = struct {
    pipe: ?*Pipe = null,
    /// The address part went out; the body is next.
    more_out: bool = false,

    pub fn initOptions(_: *Dgram, options: *Options) void {
        options.raw_socket = true;
    }

    pub fn xattachPipe(self: *Dgram, _: *SocketBase, pipe: *Pipe, _: bool, _: bool) error{NoMem}!void {
        // One endpoint only: further ones are rejected.
        if (self.pipe == null) self.pipe = pipe else pipe.terminate(false);
    }

    pub fn xpipeTerminated(self: *Dgram, _: *SocketBase, pipe: *Pipe) void {
        if (self.pipe == pipe) self.pipe = null;
    }

    pub fn xreadActivated(_: *Dgram, _: *SocketBase, _: *Pipe) void {
        // There's just one pipe; nothing to do.
    }

    pub fn xwriteActivated(_: *Dgram, _: *SocketBase, _: *Pipe) void {}

    pub fn xsend(self: *Dgram, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
        // Not bound yet: drop the message. (libzmq fails without setting
        // errno here.)
        const pipe = self.pipe orelse {
            msg.close() catch unreachable;
            msg.init();
            return;
        };
        // An address part (with MORE), then a body part (without).
        if (msg.hasMore() == self.more_out) return error.Inval;
        if (!pipe.write(msg)) return error.Again;
        if (!msg.hasMore()) pipe.flush();
        self.more_out = !self.more_out;
        msg.init();
    }

    pub fn xrecv(self: *Dgram, _: *SocketBase, msg: *Msg) SocketBase.XError!void {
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

    pub fn xhasIn(self: *Dgram, _: *SocketBase) bool {
        const pipe = self.pipe orelse return false;
        return pipe.checkRead();
    }

    pub fn xhasOut(self: *Dgram, _: *SocketBase) bool {
        const pipe = self.pipe orelse return false;
        return pipe.checkWrite();
    }
};
