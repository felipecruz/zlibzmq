// SPDX-License-Identifier: MPL-2.0
//! Background thread setup (libzmq's thread_t / thread_ctx_t): the
//! ZMQ_THREAD_* context options and the "ZMQbg/..." thread names. Each
//! poller thread applies its `Params` to itself when it starts.

const std = @import("std");
const builtin = @import("builtin");
const sys = @import("sys");
const c = @import("zmq_h");

/// CPUs accepted by ZMQ_THREAD_AFFINITY_CPU_ADD (glibc's CPU_SETSIZE).
pub const max_cpus = 1024;

/// Thread names are limited to 16 bytes including the terminator.
pub const name_max = 16;

pub const Params = struct {
    priority: i32 = c.ZMQ_THREAD_PRIORITY_DFLT,
    sched_policy: i32 = c.ZMQ_THREAD_SCHED_POLICY_DFLT,
    affinity: std.StaticBitSet(max_cpus) = .empty,
    /// ZMQ_THREAD_NAME_PREFIX exactly as set (it may include a NUL).
    name_prefix: [name_max]u8 = undefined,
    name_prefix_len: u8 = 0,
    /// NUL-terminated thread name, filled in by `setName`.
    name: [name_max]u8 = @splat(0),

    pub fn namePrefix(self: *const Params) []const u8 {
        return self.name_prefix[0..self.name_prefix_len];
    }

    pub fn setNamePrefix(self: *Params, prefix: []const u8) void {
        std.debug.assert(prefix.len <= name_max);
        @memcpy(self.name_prefix[0..prefix.len], prefix);
        self.name_prefix_len = @intCast(prefix.len);
    }

    /// Sets the thread name to "<prefix>/ZMQbg/<name>", truncated like
    /// libzmq's snprintf into a 16-byte buffer.
    pub fn setName(self: *Params, name: []const u8) void {
        const prefix = std.mem.sliceTo(self.namePrefix(), 0);
        var buf: [64]u8 = undefined;
        const full = std.fmt.bufPrint(&buf, "{s}{s}ZMQbg/{s}", .{
            prefix, if (prefix.len > 0) "/" else "", name,
        }) catch unreachable;
        const n = @min(full.len, name_max - 1);
        @memcpy(self.name[0..n], full[0..n]);
        self.name[n] = 0;
    }
};

/// Called first thing in a new background thread. Every step is
/// best-effort: unlike libzmq we don't abort when the OS refuses a setting.
pub fn configureCurrent(p: *const Params) void {
    // No signal handling in background threads, for predictable latencies.
    var all: sys.sigset_t = undefined;
    @memset(std.mem.asBytes(&all), 0xff);
    _ = sys.pthread_sigmask(sys.SIG_BLOCK, &all, null);

    applyScheduling(p);
    applyAffinity(p);
    if (p.name[0] != 0) setCurrentName(&p.name);
}

fn applyScheduling(p: *const Params) void {
    if (p.sched_policy == c.ZMQ_THREAD_SCHED_POLICY_DFLT and p.priority == c.ZMQ_THREAD_PRIORITY_DFLT) return;

    const self = sys.pthread_self();
    var policy: c_int = 0;
    var param: sys.struct_sched_param = undefined;
    if (sys.pthread_getschedparam(self, &policy, &param) != 0) return;
    if (p.sched_policy != c.ZMQ_THREAD_SCHED_POLICY_DFLT) policy = p.sched_policy;

    // Only the real-time policies have static priorities; the others (e.g.
    // SCHED_OTHER) use priority 0, and the nice value stands in for it.
    const use_nice = policy != sys.SCHED_FIFO and policy != sys.SCHED_RR;
    if (use_nice) {
        param.sched_priority = 0;
    } else if (p.priority != c.ZMQ_THREAD_PRIORITY_DFLT) {
        param.sched_priority = p.priority;
    }
    _ = sys.pthread_setschedparam(self, policy, &param);

    // Raising priority usually needs CAP_SYS_NICE / RLIMIT_NICE; EPERM is ignored.
    if (use_nice and p.priority > 0) _ = sys.nice(-20);
}

fn applyAffinity(p: *const Params) void {
    // macOS has no thread affinity API (neither does libzmq there).
    if (builtin.os.tag != .linux or p.affinity.count() == 0) return;
    var set: sys.cpu_set_t = std.mem.zeroes(sys.cpu_set_t);
    const Word = @TypeOf(set.__bits[0]);
    var it = p.affinity.iterator(.{});
    while (it.next()) |cpu| {
        set.__bits[cpu / @bitSizeOf(Word)] |= @as(Word, 1) << @intCast(cpu % @bitSizeOf(Word));
    }
    _ = sys.pthread_setaffinity_np(sys.pthread_self(), @sizeOf(sys.cpu_set_t), &set);
}

fn setCurrentName(name: *const [name_max]u8) void {
    switch (builtin.os.tag) {
        .macos => _ = sys.pthread_setname_np(name),
        .linux => _ = sys.pthread_setname_np(sys.pthread_self(), name),
        else => {},
    }
}

test "thread names" {
    var p: Params = .{};
    p.setName("IO/0");
    try std.testing.expectEqualStrings("ZMQbg/IO/0", std.mem.sliceTo(&p.name, 0));

    p.setNamePrefix("1234");
    p.setName("Reaper");
    try std.testing.expectEqualStrings("1234/ZMQbg/Reap", std.mem.sliceTo(&p.name, 0));

    // A prefix passed with its terminator, as zmq_ctx_set_ext callers do.
    p.setNamePrefix("ab\x00");
    p.setName("IO/1");
    try std.testing.expectEqualStrings("ab/ZMQbg/IO/1", std.mem.sliceTo(&p.name, 0));
}
