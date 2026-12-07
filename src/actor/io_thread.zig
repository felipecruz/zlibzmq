// SPDX-License-Identifier: MPL-2.0
//! Background I/O thread: a poller plus a command mailbox. Engines,
//! sessions, listeners and connecters live here (from phase 4 on).

const std = @import("std");
const err = @import("../core/err.zig");
const Mailbox = @import("../core/mailbox.zig").Mailbox;
const Poller = @import("../poll/poller.zig");
const os_thread = @import("../os/thread.zig");
const Object = @import("object.zig").Object;
const Command = @import("command.zig").Command;
const Ctx = @import("ctx.zig").Ctx;

pub const IoThread = struct {
    object: Object,
    mailbox: Mailbox(Command),
    poller: Poller,
    mailbox_handle: ?Poller.Handle = null,

    pub fn fromObject(o: *Object) *IoThread {
        return @fieldParentPtr("object", o);
    }

    pub fn create(ctx: *Ctx, tid: u32) err.Error!*IoThread {
        const self = ctx.allocator.create(IoThread) catch return error.NoMem;
        errdefer ctx.allocator.destroy(self);
        self.* = .{
            .object = .{ .ctx = ctx, .tid = tid, .kind = .io_thread },
            .mailbox = undefined,
            .poller = try Poller.init(ctx.allocator),
        };
        errdefer self.poller.deinit();
        try self.mailbox.init(ctx.allocator);
        self.mailbox_handle = try self.poller.addFd(self.mailbox.getFd(), .{ .ptr = self, .vtable = &sink_vtable });
        self.poller.setPollin(self.mailbox_handle.?);
        return self;
    }

    /// Joins the thread (it must have been stopped) and frees everything.
    pub fn destroy(self: *IoThread) void {
        const a = self.object.ctx.allocator;
        self.poller.deinit();
        self.mailbox.deinit();
        a.destroy(self);
    }

    pub fn start(self: *IoThread, params: os_thread.Params) err.Error!void {
        var p = params;
        var name: [16]u8 = undefined;
        p.setName(std.fmt.bufPrint(&name, "IO/{d}", .{self.object.tid - Ctx.reaper_tid - 1}) catch unreachable);
        try self.poller.start(p);
    }

    pub fn stop(self: *IoThread) void {
        self.object.sendStop();
    }

    pub fn getLoad(self: *const IoThread) i32 {
        return self.poller.getLoad();
    }

    const sink_vtable: Poller.Sink.VTable = .{ .inEvent = inEvent };

    fn inEvent(ptr: *anyopaque) void {
        const self: *IoThread = @ptrCast(@alignCast(ptr));
        while (true) {
            const cmd = self.mailbox.recv(0) catch |e| switch (e) {
                error.Intr => continue,
                error.Again => return,
                else => unreachable,
            };
            cmd.destination.processCommand(cmd);
        }
    }

    pub fn processCommand(self: *IoThread, cmd: Command) void {
        switch (cmd.args) {
            .stop => {
                self.poller.rmFd(self.mailbox_handle.?);
                self.mailbox_handle = null;
            },
            else => unreachable,
        }
    }
};
