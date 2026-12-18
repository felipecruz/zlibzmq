// SPDX-License-Identifier: MPL-2.0
//! The zlibzmq engine, shared by the C ABI (c_api.zig) and the Zig API
//! (zmq.zig).
//! Architecture and diagrams: docs/architecture.md.

pub const c = @import("zmq_h");
pub const build_options = @import("build_options");

pub const err = @import("core/err.zig");
pub const clock = @import("core/clock.zig");
pub const z85 = @import("core/z85.zig");
pub const curve = @import("zmtp/curve_mechanism.zig");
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
pub const Timers = @import("poll/timers.zig");
pub const SocketPoller = @import("poll/socket_poller.zig");
pub const zmq_poll = @import("poll/zmq_poll.zig");
pub const Ctx = @import("actor/ctx.zig").Ctx;
pub const SocketBase = @import("sock/socket_base.zig").SocketBase;
pub const Trie = @import("sub/trie.zig").Trie;
pub const Mtrie = @import("sub/mtrie.zig").Mtrie;
pub const RadixTree = @import("sub/radix_tree.zig").RadixTree;
pub const capabilities = @import("capabilities.zig");
pub const proxy = @import("proxy.zig");
pub const ip_resolver = @import("net/ip_resolver.zig");
pub const ip = @import("net/ip.zig");
pub const tcp = @import("net/tcp.zig");
pub const tcp_address = @import("net/tcp_address.zig");
pub const TcpAddress = tcp_address.TcpAddress;
pub const ipc_address = @import("net/ipc_address.zig");
pub const IpcAddress = ipc_address.IpcAddress;
pub const udp_address = @import("net/udp_address.zig");
pub const mechanism = @import("zmtp/mechanism.zig");
pub const Mechanism = mechanism.Mechanism;
pub const zap_client = @import("zmtp/zap_client.zig");
pub const zmtp_encoder = @import("zmtp/encoder.zig");
pub const Encoder = zmtp_encoder.Encoder;
pub const zmtp_decoder = @import("zmtp/decoder.zig");
pub const Decoder = zmtp_decoder.Decoder;
pub const net = @import("net/net.zig");
pub const Session = @import("io/session.zig").Session;
pub const StreamEngine = @import("io/stream_engine.zig").StreamEngine;
pub const udp_engine = @import("io/udp_engine.zig");
pub const ws_handshake = @import("io/ws_handshake.zig");
pub const ws_address = @import("net/ws_address.zig");
pub const vsock_address = @import("net/vsock_address.zig");

test {
    @import("std").testing.refAllDecls(@This());
    _ = @import("fuzz_test.zig");
}
