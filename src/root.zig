// SPDX-License-Identifier: MPL-2.0
//! zlibzmq: libzmq rewritten in Zig.
//! Architecture and diagrams: docs/architecture.md.

pub const c = @import("zmq_h");
pub const build_options = @import("build_options");

pub const err = @import("core/err.zig");
pub const clock = @import("core/clock.zig");
pub const z85 = @import("core/z85.zig");
pub const sync = @import("os/sync.zig");
pub const thread = @import("os/thread.zig");
pub const yqueue = @import("core/yqueue.zig");
pub const ypipe = @import("core/ypipe.zig");
pub const YPipeConflate = @import("core/ypipe_conflate.zig");
pub const Metadata = @import("core/metadata.zig");
pub const msg = @import("core/msg.zig");
pub const Msg = msg.Msg;
pub const fd = @import("os/fd.zig");
pub const Signaler = @import("core/signaler.zig");
pub const mailbox = @import("core/mailbox.zig");
pub const random = @import("core/random.zig");
pub const Poller = @import("poll/poller.zig");
pub const Ctx = @import("actor/ctx.zig").Ctx;
pub const SocketBase = @import("sock/socket_base.zig").SocketBase;
pub const capabilities = @import("capabilities.zig");

test {
    @import("std").testing.refAllDecls(@This());
}
