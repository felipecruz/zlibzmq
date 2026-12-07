// SPDX-License-Identifier: MPL-2.0
//! Commands exchanged between objects living in different threads.

const Object = @import("object.zig").Object;
const Own = @import("own.zig").Own;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const SocketBase = @import("../sock/socket_base.zig").SocketBase;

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
        /// Attach an engine to a session (not used yet).
        attach: ?*anyopaque,
        /// Sent from a connecting socket/session to the peer to attach a pipe.
        bind: *Pipe,
        /// The writer flushed messages into a pipe whose reader was asleep.
        activate_read,
        /// The reader consumed messages; carries its read counter.
        activate_write: u64,
        /// Reconnection: replaces the peer's outbound ypipe.
        hiccup: *anyopaque,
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
        inproc_connected: struct { pipe: *Pipe, hwms: Pipe.Hwms },
        conn_failed,
        /// Sent to the context's term mailbox once all sockets are gone.
        done,
    };
};
