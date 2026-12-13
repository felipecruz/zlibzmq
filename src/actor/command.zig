// SPDX-License-Identifier: MPL-2.0
//! Commands exchanged between objects living in different threads.

const Object = @import("object.zig").Object;
const Own = @import("own.zig").Own;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const UPipe = @import("../pipe/pipe.zig").UPipe;
const SocketBase = @import("../sock/socket_base.zig").SocketBase;
const StreamEngine = @import("../io/stream_engine.zig").StreamEngine;
const Msg = @import("../core/msg.zig").Msg;
const EndpointPair = @import("../io/endpoint.zig").EndpointPair;

pub const Command = struct {
    destination: *Object,
    args: Args,

    pub const Args = union(enum) {
        /// Sent to an io thread / socket to make it stop.
        stop,
        /// Sent to a newly created object to register it with its poller.
        plug,
        /// Sent to an owner to take ownership of a new object.
        own: *Own,
        /// Hands a connected engine to its session (io thread).
        attach: *StreamEngine,
        /// Sent from a connecting socket/session to the peer to attach a pipe.
        bind: *Pipe,
        /// The writer flushed messages into a pipe whose reader was asleep.
        activate_read,
        /// The reader consumed messages; carries its read counter.
        activate_write: u64,
        /// Reconnection: the peer replaced its inbound ypipe with this one,
        /// which becomes our outbound ypipe.
        hiccup: *UPipe,
        pipe_term,
        pipe_term_ack,
        pipe_hwm: struct { inhwm: i32, outhwm: i32 },
        /// Child asks its owner to terminate it.
        term_req: *Own,
        /// Owner asks a child to terminate, with the given linger.
        term: i32,
        term_ack,
        /// Sent to a socket to start its termination by the reaper.
        reap: *SocketBase,
        reaped,
        /// Bind side processed a pending inproc connection: the connecting
        /// socket finishes setting up its end of the pipe, on its own thread.
        /// The bind side's ZMQ_DISCONNECT_MSG (empty if none) travels
        /// along: the pipe belongs to the connecting socket's thread.
        inproc_connected: struct { pipe: *Pipe, hwms: Pipe.Hwms, disconnect_msg: Msg },
        /// A session gives up on its endpoint (reconnect disabled or
        /// refused): the socket unbinds/disconnects it. Owned string.
        term_endpoint: []u8,
        /// The connecter hit ZMQ_RECONNECT_STOP_CONN_REFUSED.
        conn_failed,
        /// zmq_socket_monitor_pipes_stats: the socket's pipe end asks its
        /// peer end (in the session's thread) for its queue size...
        pipe_peer_stats: struct { queue_count: u64, socket: *SocketBase, endpoint: *EndpointPair },
        /// ...which answers the socket with both (endpoint owned).
        pipe_stats_publish: struct { outbound: u64, inbound: u64, endpoint: *EndpointPair },
        /// Sent to the context's term mailbox once all sockets are gone.
        done,
    };
};
