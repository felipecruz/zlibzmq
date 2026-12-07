// SPDX-License-Identifier: MPL-2.0
const std = @import("std");

/// Upstream libzmq tests (from `<libzmq>/tests`) that are expected to pass.
/// `zig build conformance` runs all of them; grow this list as phases land.
const conformance_tests = [_][]const u8{
    "test_atomics",
    "test_capabilities",
    "test_base85",
    "test_pair_inproc",
    "test_reqrep_inproc",
    "test_invalid_rep",
    "test_msg_flags",
    "test_ancillaries",
    "test_timeo",
    "test_many_sockets",
    "test_iov",
    "test_hwm",
    "test_sockopt_hwm",
    "test_timers",
    "test_inproc_connect",
    "test_disconnect_inproc",
    "test_getsockopt_memset",
    "test_pubsub",
    "test_pub_invert_matching",
    "test_xpub_nodrop",
    "test_xpub_verbose",
    "test_xpub_welcome_msg",
    "test_proxy_hwm",
};

/// Expected to pass only without -Ddraft=true: the draft build compiles in
/// subtests that need later phases (TCP for test_ctx_options' zero-copy
/// test, the thread-safe CLIENT socket for test_ctx_destroy's poller test).
const conformance_tests_stable_only = [_][]const u8{
    "test_ctx_options",
    "test_ctx_destroy",
};

/// Expected to pass only with -Ddraft=true: tests of draft APIs that the
/// stable build compiles out. test_poller is not here yet: it passes all
/// but its CLIENT/SERVER and TCP subtests.
const conformance_tests_draft_only = [_][]const u8{
    "test_xsub_verbose",
    "test_pubsub_topics_count",
};

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const draft = b.option(bool, "draft", "Export draft APIs (ZMQ_BUILD_DRAFT_API)") orelse false;
    const libzmq_dir = b.option([]const u8, "libzmq", "Path to the reference libzmq checkout") orelse "../libzmq";
    const tsan = b.option(bool, "tsan", "Build with ThreadSanitizer (library, unit tests and conformance tests)") orelse false;
    const single_test = b.option([]const u8, "ct", "Build and run a single upstream conformance test, e.g. -Dct=test_pair_inproc");

    switch (target.result.os.tag) {
        .macos, .linux => {},
        else => @panic("zlibzmq v1 supports macOS and Linux only"),
    }

    // zmq.h translated to Zig: constants, zmq_msg_t, zmq_pollitem_t, ...
    const zmq_h = b.addTranslateC(.{
        .root_source_file = b.path("include/zmq.h"),
        .target = target,
        .optimize = optimize,
    });
    zmq_h.defineCMacro("ZMQ_BUILD_DRAFT_API", "1");

    // libc / OS headers used by src/os.
    const sys_h = b.addTranslateC(.{
        .root_source_file = b.path("src/os/system.h"),
        .target = target,
        .optimize = optimize,
    });
    if (target.result.os.tag == .linux) sys_h.defineCMacro("_GNU_SOURCE", "1");

    const options = b.addOptions();
    options.addOption(bool, "draft", draft);

    const core = b.addModule("zmq", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .sanitize_thread = tsan,
        .imports = &.{
            .{ .name = "zmq_h", .module = zmq_h.createModule() },
            .{ .name = "sys", .module = sys_h.createModule() },
            .{ .name = "build_options", .module = options.createModule() },
        },
    });

    const c_api = b.createModule(.{
        .root_source_file = b.path("src/c_api.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .sanitize_thread = tsan,
        .imports = &.{.{ .name = "zmq", .module = core }},
    });

    const static_lib = b.addLibrary(.{ .name = "zmq", .linkage = .static, .root_module = c_api });
    const shared_lib = b.addLibrary(.{
        .name = "zmq",
        .linkage = .dynamic,
        .root_module = c_api,
        .version = .{ .major = 5, .minor = 2, .patch = 6 },
    });
    b.installArtifact(static_lib);
    b.installArtifact(shared_lib);
    b.installFile("include/zmq.h", "include/zmq.h");
    b.installFile("include/zmq_utils.h", "include/zmq_utils.h");

    // Zig unit tests.
    const test_step = b.step("test", "Run Zig unit tests");
    test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .root_module = core })).step);
    test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .root_module = c_api })).step);

    // Upstream libzmq C++ tests linked against zlibzmq.
    const conformance_step = b.step("conformance", "Run upstream libzmq tests expected to pass");
    const ct = Conformance{ .b = b, .target = target, .optimize = optimize, .lib = static_lib, .libzmq_dir = libzmq_dir, .draft = draft, .tsan = tsan };
    for (conformance_tests) |name| conformance_step.dependOn(ct.run(name));
    if (!draft) for (conformance_tests_stable_only) |name| conformance_step.dependOn(ct.run(name));
    if (draft) for (conformance_tests_draft_only) |name| conformance_step.dependOn(ct.run(name));
    if (single_test) |name| {
        const step = b.step("ct", "Run the upstream test named by -Dct");
        step.dependOn(ct.run(name));
    }

    // Lint: canonical formatting. In 0.17 `zig fmt` also flags deprecated
    // builtins (e.g. @intFromEnum -> @backingInt); `zig fmt src build.zig` fixes both.
    const lint_step = b.step("lint", "Check formatting (fix with `zig fmt src build.zig`)");
    lint_step.dependOn(&b.addFmt(.{ .paths = &.{ b.path("src"), b.path("build.zig"), b.path("build.zig.zon") }, .check = true }).step);

    // Plain C example linked against the shared library, i.e. through the ABI.
    const reqrep_mod = b.createModule(.{ .target = target, .optimize = optimize, .link_libc = true });
    reqrep_mod.addCSourceFile(.{ .file = b.path("examples/reqrep.c"), .flags = &.{"-std=c99"} });
    reqrep_mod.addIncludePath(b.path("include"));
    reqrep_mod.linkLibrary(shared_lib);
    const reqrep = b.addExecutable(.{ .name = "reqrep", .root_module = reqrep_mod });
    b.installArtifact(reqrep);
    const run_reqrep = b.addRunArtifact(reqrep);
    run_reqrep.addPassthruArgs();
    b.step("example-reqrep", "Run the C REQ/REP example (args: -- [endpoint] [round-trips])").dependOn(&run_reqrep.step);
}

const Conformance = struct {
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    lib: *std.Build.Step.Compile,
    libzmq_dir: []const u8,
    draft: bool,
    tsan: bool,

    fn run(self: Conformance, name: []const u8) *std.Build.Step {
        const b = self.b;
        const upstream = b.path(self.libzmq_dir);
        const mod = b.createModule(.{
            .target = self.target,
            .optimize = self.optimize,
            .link_libc = true,
            .link_libcpp = true,
            .sanitize_thread = self.tsan,
        });
        // Our platform.hpp replaces libzmq's generated one.
        mod.addCMacro("ZMQ_CUSTOM_PLATFORM_HPP", "1");
        mod.addCMacro("UNITY_USE_COMMAND_LINE_ARGS", "1");
        mod.addCMacro("UNITY_EXCLUDE_FLOAT", "1");
        if (self.draft) mod.addCMacro("ZMQ_BUILD_DRAFT_API", "1");
        mod.addIncludePath(b.path("conformance"));
        mod.addIncludePath(upstream.path(b, "external/unity"));
        mod.addCSourceFile(.{ .file = upstream.path(b, "external/unity/unity.c"), .flags = &.{"-std=c99"} });
        const cxx_flags: []const []const u8 = &.{ "-std=c++11", "-Wno-deprecated-declarations" };
        mod.addCSourceFiles(.{
            .root = upstream.path(b, "tests"),
            .files = &.{ "testutil.cpp", "testutil_unity.cpp", "testutil_security.cpp", "testutil_monitoring.cpp" },
            .flags = cxx_flags,
        });
        mod.addCSourceFile(.{ .file = upstream.path(b, b.fmt("tests/{s}.cpp", .{name})), .flags = cxx_flags });
        mod.linkLibrary(self.lib);

        const exe = b.addExecutable(.{ .name = name, .root_module = mod });
        const run_exe = b.addRunArtifact(exe);
        run_exe.setName(b.fmt("conformance {s}", .{name}));
        run_exe.expectExitCode(0);
        return &run_exe.step;
    }
};
