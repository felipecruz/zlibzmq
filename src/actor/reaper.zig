// SPDX-License-Identifier: MPL-2.0
//! The reaper thread finishes the termination of closed sockets: it polls
//! their mailboxes so pending pipe handshakes complete without the
//! application thread, then frees them. Once the context is terminating and
//! the last socket is gone, it reports `done` to zmq_ctx_term.

const std = @import("std");
const err = @import("../core/err.zig");
const Mailbox = @import("../core/mailbox.zig").Mailbox;
const Poller = @import("../poll/poller.zig");
const os_thread = @import("../os/thread.zig");
const Object = @import("object.zig").Object;
const Command = @import("command.zig").Command;
const Ctx = @import("ctx.zig").Ctx;

pub const Reaper = struct {
    object: Object,
    mailbox: Mailbox(Command),
    poller: Poller,
    mailbox_handle: ?Poller.Handle = null,
    /// Sockets currently being reaped.
    sockets: u32 = 0,
    terminating: bool = false,

    pub fn fromObject(o: *Object) *Reaper {
        return @fieldParentPtr("object", o);
    }

    pub fn create(ctx: *Ctx, tid: u32) err.Error!*Reaper {
        const self = ctx.allocator.create(Reaper) catch return error.NoMem;
        errdefer ctx.allocator.destroy(self);
        self.* = .{
            .object = .{ .ctx = ctx, .tid = tid, .kind = .reaper },
            .mailbox = undefined,
            .poller = try Poller.init(ctx.allocator),
        };
        errdefer self.poller.deinit();
        try self.mailbox.init(ctx.allocator);
        self.mailbox_handle = try self.poller.addFd(self.mailbox.getFd(), .{ .ptr = self, .vtable = &sink_vtable });
        self.poller.setPollin(self.mailbox_handle.?);
        return self;
    }

    pub fn destroy(self: *Reaper) void {
        const a = self.object.ctx.allocator;
        self.poller.deinit();
        self.mailbox.deinit();
        a.destroy(self);
    }

    pub fn start(self: *Reaper, params: os_thread.Params) err.Error!void {
        var p = params;
        p.setName("Reaper");
        try self.poller.start(p);
    }

    pub fn stop(self: *Reaper) void {
        self.object.sendStop();
    }

    const sink_vtable: Poller.Sink.VTable = .{ .inEvent = inEvent };

    fn inEvent(ptr: *anyopaque) void {
        const self: *Reaper = @ptrCast(@alignCast(ptr));
        while (true) {
            const cmd = self.mailbox.recv(0) catch |e| switch (e) {
                error.Intr => continue,
                error.Again => return,
                else => unreachable,
            };
            cmd.destination.processCommand(cmd);
        }
    }

    pub fn processCommand(self: *Reaper, cmd: Command) void {
        switch (cmd.args) {
            .stop => {
                self.terminating = true;
                if (self.sockets == 0) self.finish();
            },
            .reap => |socket| {
                socket.startReaping(&self.poller);
                self.sockets += 1;
            },
            .reaped => {
                self.sockets -= 1;
                if (self.sockets == 0 and self.terminating) self.finish();
            },
            else => unreachable,
        }
    }

    fn finish(self: *Reaper) void {
        self.object.sendDone();
        self.poller.rmFd(self.mailbox_handle.?);
        self.mailbox_handle = null;
    }
};
