// SPDX-License-Identifier: MPL-2.0
//! Base of everything that can send and receive commands. An object lives
//! in exactly one thread (`tid` = mailbox slot in the context); commands to
//! it are queued in that thread's mailbox and dispatched by `processCommand`.
//! Diagrams: src/actor/README.md.

const std = @import("std");
const Command = @import("command.zig").Command;
const Msg = @import("../core/msg.zig").Msg;
const EndpointPair = @import("../io/endpoint.zig").EndpointPair;
const Ctx = @import("ctx.zig").Ctx;
const Own = @import("own.zig").Own;
const IoThread = @import("io_thread.zig").IoThread;
const Reaper = @import("reaper.zig").Reaper;
const Pipe = @import("../pipe/pipe.zig").Pipe;
const SocketBase = @import("../sock/socket_base.zig").SocketBase;
const Session = @import("../io/session.zig").Session;
const Listener = @import("../io/listener.zig").Listener;
const Connecter = @import("../io/connecter.zig").Connecter;
const StreamEngine = @import("../io/stream_engine.zig").StreamEngine;
const UPipe = @import("../pipe/pipe.zig").UPipe;

pub const Object = struct {
    ctx: *Ctx,
    tid: u32,
    kind: Kind,

    pub const Kind = enum { io_thread, reaper, socket, pipe, session, listener, connecter };

    pub fn processCommand(self: *Object, cmd: Command) void {
        switch (self.kind) {
            .socket => SocketBase.fromObject(self).processCommand(cmd),
            .pipe => Pipe.fromObject(self).processCommand(cmd),
            .io_thread => IoThread.fromObject(self).processCommand(cmd),
            .reaper => Reaper.fromObject(self).processCommand(cmd),
            .session => Session.fromObject(self).processCommand(cmd),
            .listener => Listener.fromObject(self).processCommand(cmd),
            .connecter => Connecter.fromObject(self).processCommand(cmd),
        }
    }

    fn send(self: *Object, destination: *Object, args: Command.Args) void {
        _ = self;
        destination.ctx.sendCommand(destination.tid, .{ .destination = destination, .args = args });
    }

    pub fn sendStop(self: *Object) void {
        // Sent to self, through the mailbox, so it is processed in order.
        self.send(self, .stop);
    }

    pub fn sendPlug(self: *Object, destination: *Own, inc_seqnum: bool) void {
        if (inc_seqnum) destination.incSeqnum();
        self.send(&destination.object, .plug);
    }

    pub fn sendOwn(self: *Object, destination: *Own, object: *Own) void {
        destination.incSeqnum();
        self.send(&destination.object, .{ .own = object });
    }

    pub fn sendAttach(self: *Object, destination: *Session, engine: *StreamEngine, inc_seqnum: bool) void {
        if (inc_seqnum) destination.own.incSeqnum();
        self.send(&destination.own.object, .{ .attach = engine });
    }

    pub fn sendHiccup(self: *Object, destination: *Pipe, pipe: *UPipe) void {
        self.send(&destination.object, .{ .hiccup = pipe });
    }

    pub fn sendTermEndpoint(self: *Object, destination: *Own, endpoint: []u8) void {
        self.send(&destination.object, .{ .term_endpoint = endpoint });
    }

    pub fn sendConnFailed(self: *Object, destination: *Own) void {
        self.send(&destination.object, .conn_failed);
    }

    pub fn sendBind(self: *Object, destination: *Own, pipe: *Pipe, inc_seqnum: bool) void {
        if (inc_seqnum) destination.incSeqnum();
        self.send(&destination.object, .{ .bind = pipe });
    }

    pub fn sendActivateRead(self: *Object, destination: *Pipe) void {
        self.send(&destination.object, .activate_read);
    }

    pub fn sendActivateWrite(self: *Object, destination: *Pipe, msgs_read: u64) void {
        self.send(&destination.object, .{ .activate_write = msgs_read });
    }

    pub fn sendPipeTerm(self: *Object, destination: *Pipe) void {
        self.send(&destination.object, .pipe_term);
    }

    pub fn sendPipeTermAck(self: *Object, destination: *Pipe) void {
        self.send(&destination.object, .pipe_term_ack);
    }

    pub fn sendPipeHwm(self: *Object, destination: *Pipe, inhwm: i32, outhwm: i32) void {
        self.send(&destination.object, .{ .pipe_hwm = .{ .inhwm = inhwm, .outhwm = outhwm } });
    }

    pub fn sendTermReq(self: *Object, destination: *Own, object: *Own) void {
        self.send(&destination.object, .{ .term_req = object });
    }

    pub fn sendTerm(self: *Object, destination: *Own, linger: i32) void {
        self.send(&destination.object, .{ .term = linger });
    }

    pub fn sendTermAck(self: *Object, destination: *Own) void {
        self.send(&destination.object, .term_ack);
    }

    pub fn sendReap(self: *Object, socket: *SocketBase) void {
        self.send(&self.ctx.reaper.?.object, .{ .reap = socket });
    }

    pub fn sendReaped(self: *Object) void {
        self.send(&self.ctx.reaper.?.object, .reaped);
    }

    pub fn sendInprocConnected(self: *Object, socket: *SocketBase, pipe: *Pipe, hwms: Pipe.Hwms, disconnect_msg: Msg) void {
        self.send(&socket.own.object, .{ .inproc_connected = .{ .pipe = pipe, .hwms = hwms, .disconnect_msg = disconnect_msg } });
    }

    pub fn sendPipePeerStats(self: *Object, destination: *Pipe, queue_count: u64, socket: *SocketBase, endpoint: *EndpointPair) void {
        self.send(&destination.object, .{ .pipe_peer_stats = .{ .queue_count = queue_count, .socket = socket, .endpoint = endpoint } });
    }

    pub fn sendPipeStatsPublish(self: *Object, socket: *SocketBase, outbound: u64, inbound: u64, endpoint: *EndpointPair) void {
        self.send(&socket.own.object, .{ .pipe_stats_publish = .{ .outbound = outbound, .inbound = inbound, .endpoint = endpoint } });
    }

    pub fn sendDone(self: *Object) void {
        self.ctx.sendCommand(Ctx.term_tid, .{ .destination = self, .args = .done });
    }
};
