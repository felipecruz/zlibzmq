// SPDX-License-Identifier: MPL-2.0
const std = @import("std");

/// Upstream libzmq tests (from `<libzmq>/tests`) that are expected to pass.
/// `zig build conformance` runs all of them; grow this list as phases land.
const conformance_tests = [_][]const u8{
    "test_ancillaries",
    "test_atomics",
    "test_base85",
    "test_bind_after_connect_tcp",
    "test_bind_src_address",
    "test_capabilities",
    "test_conflate",
    "test_connect_resolve",
    "test_connect_rid",
    "test_ctx_destroy",
    "test_ctx_options",
    "test_diffserv",
    "test_disconnect_inproc",
    "test_filter_ipc",
    "test_fork",
    "test_getsockopt_memset",
    "test_heartbeats",
    "test_hwm",
    "test_hwm_pubsub",
    "test_immediate",
    "test_inproc_connect",
    "test_invalid_rep",
    "test_iov",
    "test_ipc_wildcard",
    "test_issue_566",
    "test_last_endpoint",
    "test_many_sockets",
    "test_metadata",
    "test_mock_pub_sub",
    "test_monitor",
    "test_msg_ffn",
    "test_msg_flags",
    "test_pair_inproc",
    "test_pair_ipc",
    "test_pair_tcp",
    "test_probe_router",
    "test_proxy",
    "test_proxy_hwm",
    "test_proxy_single_socket",
    "test_proxy_steerable",
    "test_proxy_terminate",
    "test_pub_invert_matching",
    "test_pubsub",
    "test_rebind_ipc",
    "test_reconnect_ivl",
    "test_reconnect_options",
    "test_req_correlate",
    "test_req_relaxed",
    "test_reqrep_device",
    "test_reqrep_inproc",
    "test_reqrep_ipc",
    "test_reqrep_tcp",
    "test_router_handover",
    "test_router_mandatory",
    "test_router_mandatory_hwm",
    "test_security_gssapi",
    "test_security_no_zap_handler",
    "test_security_null",
    "test_security_plain",
    "test_security_zap",
    "test_setsockopt",
    "test_shutdown_stress",
    "test_socket_null",
    "test_socks",
    "test_sockopt_hwm",
    "test_sodium",
    "test_spec_dealer",
    "test_spec_pushpull",
    "test_spec_rep",
    "test_spec_req",
    "test_spec_router",
    "test_srcfd",
    "test_stream",
    "test_stream_disconnect",
    "test_stream_empty",
    "test_stream_exceeds_buffer",
    "test_stream_timeout",
    "test_sub_forward",
    "test_system",
    "test_tcp_accept_filter",
    "test_term_endpoint",
    "test_timeo",
    "test_timers",
    "test_unbind_wildcard",
    "test_use_fd",
    "test_ws_transport",
    "test_xpub_manual",
    "test_xpub_nodrop",
    "test_xpub_topic",
    "test_xpub_verbose",
    "test_xpub_welcome_msg",
    "test_zmq_poll_fd",
};

/// Expected to pass only with -Ddraft=true: tests of draft APIs that the
/// stable build compiles out.
const conformance_tests_draft_only = [_][]const u8{
    "test_app_meta",
    "test_busy_poll",
    "test_channel",
    "test_client_server",
    "test_dgram",
    "test_disconnect_msg",
    "test_hello_msg",
    "test_hiccup_msg",
    "test_msg_init",
    "test_peer",
    "test_peer_disconnect",
    "test_poller",
    "test_pubsub_topics_count",
    "test_radio_dish",
    "test_router_notify",
    "test_scatter_gather",
    "test_thread_safe",
    "test_xpub_manual_last_value",
    "test_xsub_verbose",
    "test_zmq_ppoll_fd",
    "test_zmq_ppoll_signals",
};

/// Upstream fuzz tests run by `zig build fuzz`. Built without a fuzzing
/// engine they replay a corpus (see fuzz/corpus.c).
const fuzz_tests = [_][]const u8{
    "test_bind_curve_fuzzer",
    "test_bind_fuzzer",
    "test_bind_null_fuzzer",
    "test_bind_stream_fuzzer",
    "test_bind_ws_fuzzer",
    "test_connect_curve_fuzzer",
    "test_connect_fuzzer",
    "test_connect_null_fuzzer",
    "test_connect_stream_fuzzer",
    "test_connect_ws_fuzzer",
    "test_socket_options_fuzzer",
    "test_z85_decode_fuzzer",
};

/// White-box tests that build their own CURVE commands with libsodium and
/// libzmq internals (conformance/sodium_shim.cpp); run with -Dlibsodium.
const conformance_tests_libsodium = [_][]const u8{
    "test_security_curve",
};

/// Linux only: abstract-namespace IPC (upstream marks it XFAIL elsewhere).
const conformance_tests_linux_only = [_][]const u8{
    "test_abstract_ipc",
    // Skipped (IGNORE) where /dev/vsock has no local CID.
    "test_pair_vsock",
    "test_reqrep_vsock",
};

/// Skipped under -Dtsan=true: ThreadSanitizer can't start threads after a
/// fork of a multi-threaded process.
const conformance_tests_no_tsan = [_][]const u8{
    "test_fork",
};

/// Skipped under -Dtsan=true: test_blocking in test_hwm_pubsub needs the
/// sender to get SNDHWM (2000) messages ahead of the reads it has been told
/// about, which arrive once per 1 ms command-throttle window. A Debug TSan
/// build on Apple silicon sends ~500 messages per window, so it never blocks;
/// on Linux runners it is borderline and fails now and then.
const conformance_tests_no_tsan_timing = [_][]const u8{
    "test_hwm_pubsub",
};

/// Skipped under -Dvalgrind=true and -Dcoverage=true: test_many_sockets is
/// too slow there for upstream's 60 s alarm, and test_hwm_pubsub's blocking
/// case needs the sender to get far ahead of the receiver's thread (see
/// conformance_tests_no_tsan_timing), which Valgrind's one-thread-at-a-time
/// scheduling doesn't reliably allow. test_proxy gives its client and
/// worker threads fixed 500 ms windows to start, stop and terminate; under
/// Valgrind on CI's x86_64 runners that is sometimes too short, the test
/// aborts before joining them, and the thread handles show up as leaks
/// (clean when it completes: 5/5 locally, and on rerun). test_security_zap
/// connects each client before it calls zmq_socket_monitor on it, so a
/// handshake that fails before that call (the ZAP round trip included)
/// raises its HANDSHAKE_FAILED event with no monitor to send it to, and the
/// test waits for it forever, as it would with libzmq; under kcov the test's
/// own thread is slow enough for that to happen (twice in CI's coverage job).
const conformance_tests_too_slow_instrumented = [_][]const u8{
    "test_hwm_pubsub",
    "test_many_sockets",
    "test_proxy",
    "test_security_zap",
};

/// libzmq's perf/ tools that only use the public API (`zig build perf`),
/// and perf/thr.c, which replaces local_thr/remote_thr (see there).
const perf_tools = [_][]const u8{ "inproc_lat", "inproc_thr", "local_lat", "remote_lat", "proxy_thr", "thr" };

/// Mbed TLS 3.6 (library/), compiled into libzmq with -Dwss=true.
const mbedtls_sources = [_][]const u8{
    "aes.c",
    "aesce.c",
    "aesni.c",
    "aria.c",
    "asn1parse.c",
    "asn1write.c",
    "base64.c",
    "bignum_core.c",
    "bignum_mod_raw.c",
    "bignum_mod.c",
    "bignum.c",
    "block_cipher.c",
    "camellia.c",
    "ccm.c",
    "chacha20.c",
    "chachapoly.c",
    "cipher_wrap.c",
    "cipher.c",
    "cmac.c",
    "constant_time.c",
    "ctr_drbg.c",
    "debug.c",
    "des.c",
    "dhm.c",
    "ecdh.c",
    "ecdsa.c",
    "ecjpake.c",
    "ecp_curves_new.c",
    "ecp_curves.c",
    "ecp.c",
    "entropy_poll.c",
    "entropy.c",
    "error.c",
    "gcm.c",
    "hkdf.c",
    "hmac_drbg.c",
    "lmots.c",
    "lms.c",
    "md.c",
    "md5.c",
    "memory_buffer_alloc.c",
    "mps_reader.c",
    "mps_trace.c",
    "net_sockets.c",
    "nist_kw.c",
    "oid.c",
    "padlock.c",
    "pem.c",
    "pk_ecc.c",
    "pk_wrap.c",
    "pk.c",
    "pkcs12.c",
    "pkcs5.c",
    "pkcs7.c",
    "pkparse.c",
    "pkwrite.c",
    "platform_util.c",
    "platform.c",
    "poly1305.c",
    "psa_crypto_aead.c",
    "psa_crypto_cipher.c",
    "psa_crypto_client.c",
    "psa_crypto_driver_wrappers_no_static.c",
    "psa_crypto_ecp.c",
    "psa_crypto_ffdh.c",
    "psa_crypto_hash.c",
    "psa_crypto_mac.c",
    "psa_crypto_pake.c",
    "psa_crypto_random.c",
    "psa_crypto_rsa.c",
    "psa_crypto_se.c",
    "psa_crypto_slot_management.c",
    "psa_crypto_storage.c",
    "psa_crypto.c",
    "psa_its_file.c",
    "psa_util.c",
    "ripemd160.c",
    "rsa_alt_helpers.c",
    "rsa.c",
    "sha1.c",
    "sha256.c",
    "sha3.c",
    "sha512.c",
    "ssl_cache.c",
    "ssl_ciphersuites.c",
    "ssl_client.c",
    "ssl_cookie.c",
    "ssl_debug_helpers_generated.c",
    "ssl_msg.c",
    "ssl_ticket.c",
    "ssl_tls.c",
    "ssl_tls12_client.c",
    "ssl_tls12_server.c",
    "ssl_tls13_client.c",
    "ssl_tls13_generic.c",
    "ssl_tls13_keys.c",
    "ssl_tls13_server.c",
    "threading.c",
    "timing.c",
    "version_features.c",
    "version.c",
    "x509_create.c",
    "x509_crl.c",
    "x509_crt.c",
    "x509_csr.c",
    "x509.c",
    "x509write_crt.c",
    "x509write_csr.c",
    "x509write.c",
};

pub fn build(b: *std.Build) void {
    const native_target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const draft = b.option(bool, "draft", "Export draft APIs (ZMQ_BUILD_DRAFT_API)") orelse false;
    const libzmq_dir = b.option([]const u8, "libzmq", "Path to the reference libzmq checkout") orelse "../libzmq";
    const libsodium = b.option(bool, "libsodium", "Also run upstream tests that need libsodium (test_security_curve)") orelse false;
    const tsan = b.option(bool, "tsan", "Build with ThreadSanitizer (library, unit tests and conformance tests)") orelse false;
    const valgrind = b.option(bool, "valgrind", "Run unit and conformance tests under Valgrind memcheck (Linux)") orelse false;
    const coverage = b.option(bool, "coverage", "Run unit and conformance tests under kcov; report in zig-out/coverage (Linux)") orelse false;
    const runner: TestRunner = if (valgrind) .valgrind else if (coverage) .{ .kcov = coverageDir(b) } else .native;
    // Valgrind can't decode every native instruction (e.g. aarch64 pointer
    // authentication, AVX-512), so those builds target the baseline CPU.
    const target = if (valgrind) b.resolveTargetQuery(q: {
        var query = native_target.query;
        query.cpu_model = .baseline;
        break :q query;
    }) else native_target;
    const wss = b.option(bool, "wss", "Build the wss:// transport, with Mbed TLS compiled in (fetched on demand)") orelse false;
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
    options.addOption(bool, "wss", wss);

    // The engine, shared by the C ABI and the Zig API.
    const core = b.createModule(.{
        .root_source_file = b.path("src/core.zig"),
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
    if (wss) addMbedTls(b, core, target, optimize);

    // The native Zig API, for `b.dependency("zlibzmq", ...).module("zmq")`.
    const zig_api = b.addModule("zmq", .{
        .root_source_file = b.path("src/zmq.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .sanitize_thread = tsan,
        .imports = &.{.{ .name = "core", .module = core }},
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
    // Unit and conformance tests link the static library, so it needs the
    // debug info kcov can read too (see TestRunner.kcov).
    if (coverage) useLlvm(static_lib);
    b.installArtifact(static_lib);
    b.installArtifact(shared_lib);
    b.installFile("include/zmq.h", "include/zmq.h");
    b.installFile("include/zmq_utils.h", "include/zmq_utils.h");

    // Zig unit tests.
    const test_step = b.step("test", "Run Zig unit tests");
    for ([_]*std.Build.Module{ core, c_api, zig_api }) |mod| {
        const unit_tests = b.addTest(.{ .root_module = mod });
        test_step.dependOn(&runner.run(b, unit_tests).step);
    }

    // Upstream libzmq C++ tests linked against zlibzmq.
    const conformance_step = b.step("conformance", "Run upstream libzmq tests expected to pass");
    var ct = Conformance{ .b = b, .target = target, .optimize = optimize, .lib = static_lib, .libzmq_dir = libzmq_dir, .draft = draft, .wss = wss, .tsan = tsan, .runner = runner, .scratch = b.tmpPath() };
    for (conformance_tests) |name| {
        if (tsan and isOneOf(name, &conformance_tests_no_tsan)) continue;
        if (runner != .native and isOneOf(name, &conformance_tests_too_slow_instrumented)) continue;
        if (tsan and isOneOf(name, &conformance_tests_no_tsan_timing)) continue;
        conformance_step.dependOn(ct.run(name));
    }
    if (draft) for (conformance_tests_draft_only) |name| conformance_step.dependOn(ct.run(name));
    if (target.result.os.tag == .linux) for (conformance_tests_linux_only) |name| conformance_step.dependOn(ct.run(name));
    if (libsodium) for (conformance_tests_libsodium) |name| conformance_step.dependOn(ct.run(name));
    // Its WSS options are draft API.
    if (wss and draft) conformance_step.dependOn(ct.run("test_wss_transport"));
    if (single_test) |name| {
        // A fresh chain, so `-Dct` runs only that test.
        var one = ct;
        one.last_run = null;
        b.step("ct", "Run the upstream test named by -Dct").dependOn(one.run(name));
    }

    // Upstream fuzz tests replaying a corpus generated from fuzz/corpus.c:
    // handcrafted ZMTP streams, endpoints, option values and Z85 strings,
    // plus seeded mutations of them.
    const fuzz_step = b.step("fuzz", "Run upstream fuzz tests over a generated corpus (-Dfuzz-cases, -Dfuzz-seed)");
    const fuzz_cases = b.option(u32, "fuzz-cases", "Corpus size per fuzz target for `zig build fuzz` (default 32)") orelse 32;
    const fuzz_seed = b.option(u64, "fuzz-seed", "Seed for the generated fuzz corpus (default 1)") orelse 1;
    const corpus_mod = b.createModule(.{ .target = b.graph.host, .link_libc = true });
    corpus_mod.addCSourceFile(.{ .file = b.path("fuzz/corpus.c"), .flags = &.{"-std=c99"} });
    const corpus_gen = b.addRunArtifact(b.addExecutable(.{ .name = "fuzz-corpus", .root_module = corpus_mod }));
    const corpus = corpus_gen.addOutputDirectoryArg("corpus");
    corpus_gen.addArg(b.fmt("{d}", .{fuzz_cases}));
    corpus_gen.addArg(b.fmt("{d}", .{fuzz_seed}));
    // Upstream's test watchdog kills a run after 60 s and the network
    // fuzzers sleep 0.5 s per input, so each process replays one shard.
    const fuzz_shard_size = 80;
    corpus_gen.addArg(b.fmt("{d}", .{fuzz_shard_size}));
    var fz = Conformance{ .b = b, .target = target, .optimize = optimize, .lib = static_lib, .libzmq_dir = libzmq_dir, .draft = draft, .tsan = tsan };
    for (fuzz_tests) |name| {
        const fuzzer = fz.exe(name);
        var shard: u32 = 0;
        while (shard * fuzz_shard_size < @max(fuzz_cases, 1)) : (shard += 1) {
            const label = b.fmt("fuzz {s} shard {d}", .{ name, shard });
            fuzz_step.dependOn(fz.runExe(fuzzer, label, corpus.path(b, b.fmt("shard-{d}", .{shard}))));
        }
    }

    // Lint: canonical formatting. In 0.17 `zig fmt` also flags deprecated
    // builtins (e.g. @intFromEnum -> @backingInt); `zig fmt src build.zig` fixes both.
    const lint_step = b.step("lint", "Check formatting (fix with `zig fmt src examples/zig build.zig`)");
    lint_step.dependOn(&b.addFmt(.{ .paths = &.{ b.path("src"), b.path("examples/zig"), b.path("build.zig"), b.path("build.zig.zon") }, .check = true }).step);

    // Plain C example linked against the shared library, i.e. through the ABI.
    const reqrep_mod = b.createModule(.{ .target = target, .optimize = optimize, .link_libc = true });
    reqrep_mod.addCSourceFile(.{ .file = b.path("examples/reqrep.c"), .flags = &.{"-std=c99"} });
    reqrep_mod.addIncludePath(b.path("include"));
    reqrep_mod.linkLibrary(shared_lib);
    reqrep_mod.addRPathSpecial(if (target.result.os.tag == .macos) "@executable_path/../lib" else "$ORIGIN/../lib");
    const reqrep = b.addExecutable(.{ .name = "reqrep", .root_module = reqrep_mod });
    b.installArtifact(reqrep);
    const run_reqrep = b.addRunArtifact(reqrep);
    run_reqrep.addPassthruArgs();
    b.step("example-reqrep", "Run the C REQ/REP example (args: -- [endpoint] [round-trips])").dependOn(&run_reqrep.step);

    // API reference for the Zig module, from its doc comments.
    const docs_obj = b.addObject(.{ .name = "zmq", .root_module = zig_api });
    const install_docs = b.addInstallDirectory(.{
        .source_dir = docs_obj.getEmittedDocs(),
        .install_dir = .prefix,
        .install_subdir = "docs",
    });
    b.step("docs", "Generate the Zig API reference into zig-out/docs").dependOn(&install_docs.step);

    // Zig examples, on the native API (examples/zig). `zig build examples`
    // runs them all.
    const examples_step = b.step("examples", "Run the Zig API examples");
    for ([_][]const u8{ "hello", "pubsub", "pipeline", "curve" }) |name| {
        const exe = b.addExecutable(.{
            .name = name,
            .root_module = b.createModule(.{
                .root_source_file = b.path(b.fmt("examples/zig/{s}.zig", .{name})),
                .target = target,
                .optimize = optimize,
                .sanitize_thread = tsan,
                .imports = &.{.{ .name = "zmq", .module = zig_api }},
            }),
        });
        const run = b.addRunArtifact(exe);
        run.addPassthruArgs();
        b.step(b.fmt("example-{s}", .{name}), b.fmt("Run examples/zig/{s}.zig", .{name})).dependOn(&run.step);
        examples_step.dependOn(&run.step);
    }

    // examples/wss-browser: a wss:// publisher for the browser page.
    const wss_step = b.step("example-wss", "Run the wss:// publisher for examples/wss-browser (needs -Dwss=true; args: -- [cert.pem] [key.pem] [endpoint])");
    if (wss) {
        const wss_mod = b.createModule(.{ .target = target, .optimize = optimize, .link_libc = true });
        wss_mod.addCSourceFile(.{ .file = b.path("examples/wss-browser/server.c"), .flags = &.{"-std=c99"} });
        wss_mod.addIncludePath(b.path("include"));
        wss_mod.linkLibrary(shared_lib);
        // Installed next to zig-out/lib: find libzmq there.
        wss_mod.addRPathSpecial(if (target.result.os.tag == .macos) "@executable_path/../lib" else "$ORIGIN/../lib");
        const wss_server = b.addExecutable(.{ .name = "wss-server", .root_module = wss_mod });
        b.installArtifact(wss_server);
        const run_wss = b.addRunArtifact(wss_server);
        run_wss.addPassthruArgs();
        wss_step.dependOn(&run_wss.step);
    } else {
        wss_step.dependOn(&b.addFail("example-wss needs the wss:// transport: add -Dwss=true").step);
    }

    // Wire interop with the reference C libzmq: interop/interop.c built once
    // per implementation; the zlibzmq build drives the matrix and spawns the
    // other as the peer.
    const ref_prefix = b.option([]const u8, "ref-libzmq", "Install prefix of the reference C libzmq for `zig build interop` (default: /opt/homebrew on macOS, pkg-config elsewhere)") orelse
        if (target.result.os.tag == .macos) @as(?[]const u8, "/opt/homebrew") else null;
    const interop_self = interopExe(b, target, optimize, "zlibzmq");
    interop_self.root_module.linkLibrary(static_lib);
    // The draft functions are found with dlsym(RTLD_DEFAULT): export the
    // statically linked library's symbols (macOS does anyway; Linux needs
    // -rdynamic, without which the draft scenarios were skipped).
    interop_self.rdynamic = true;
    const interop_ref = interopExe(b, target, optimize, "libzmq");
    if (ref_prefix) |prefix| {
        interop_ref.root_module.addLibraryPath(.{ .cwd_relative = b.pathJoin(&.{ prefix, "lib" }) });
        interop_ref.root_module.addRPath(.{ .cwd_relative = b.pathJoin(&.{ prefix, "lib" }) });
    }
    interop_ref.root_module.linkSystemLibrary("zmq", .{ .use_pkg_config = if (ref_prefix == null) .yes else .no });
    const run_interop = b.addRunArtifact(interop_self);
    run_interop.addArtifactArg(interop_ref);
    run_interop.addPassthruArgs();
    run_interop.expectExitCode(0);
    run_interop.has_side_effects = true;
    b.step("interop", "Run the wire interop matrix against the reference C libzmq (args: -- [scenario-filter])").dependOn(&run_interop.step);

    // libzmq's perf tools, built against zlibzmq and against the reference
    // libzmq (as for interop), run side by side by perf/compare.sh.
    const perf_step = b.step("perf", "Compare libzmq's perf tools against zlibzmq and the reference libzmq (use -Doptimize=ReleaseFast; args: -- [runs])");
    const run_perf = b.addSystemCommand(&.{ "sh", "perf/compare.sh" });
    run_perf.setCwd(b.path("."));
    const perf_dirs = [_][]const u8{ "perf/zlibzmq", "perf/libzmq" };
    for (perf_dirs, 0..) |dir, impl| {
        for (perf_tools) |tool| {
            const mod = b.createModule(.{ .target = target, .optimize = optimize, .link_libc = true, .link_libcpp = true });
            if (std.mem.eql(u8, tool, "thr")) {
                mod.addCSourceFile(.{ .file = b.path("perf/thr.c"), .flags = &.{"-std=c99"} });
                mod.addIncludePath(b.path("include"));
            } else {
                mod.addCSourceFile(.{ .file = b.path(libzmq_dir).path(b, b.fmt("perf/{s}.cpp", .{tool})), .flags = &.{"-std=c++11"} });
            }
            // Their platform.hpp: ours, as for the conformance tests.
            mod.addIncludePath(b.path("conformance"));
            if (impl == 0) {
                mod.linkLibrary(static_lib);
            } else {
                if (ref_prefix) |prefix| {
                    mod.addLibraryPath(.{ .cwd_relative = b.pathJoin(&.{ prefix, "lib" }) });
                    mod.addRPath(.{ .cwd_relative = b.pathJoin(&.{ prefix, "lib" }) });
                }
                mod.linkSystemLibrary("zmq", .{ .use_pkg_config = if (ref_prefix == null) .yes else .no });
            }
            const exe = b.addExecutable(.{ .name = tool, .root_module = mod });
            const install = b.addInstallArtifact(exe, .{ .dest_dir = .{ .override = .{ .custom = dir } } });
            run_perf.step.dependOn(&install.step);
        }
        run_perf.addDirectoryArg(.{ .relative = .{ .base = .install_prefix, .sub_path = dir } });
    }
    run_perf.addPassthruArgs();
    run_perf.has_side_effects = true;
    perf_step.dependOn(&run_perf.step);

    // pyzmq built from source against the installed library, then its test
    // suite (fetches pyzmq and its Python dependencies).
    const run_pyzmq = b.addSystemCommand(&.{ "sh", "downstream/pyzmq.sh" });
    run_pyzmq.setCwd(b.path("."));
    run_pyzmq.addDirectoryArg(.{ .relative = .{ .base = .install_prefix } });
    _ = run_pyzmq.addOutputDirectoryArg("pyzmq");
    run_pyzmq.addPassthruArgs();
    run_pyzmq.expectExitCode(0);
    run_pyzmq.has_side_effects = true;
    run_pyzmq.step.dependOn(b.getInstallStep());
    b.step("pyzmq", "Build pyzmq against zlibzmq and run its test suite (args: -- [pytest args])").dependOn(&run_pyzmq.step);

    // czmq likewise, with its selftests (fetches czmq; needs cmake).
    const run_czmq = b.addSystemCommand(&.{ "sh", "downstream/czmq.sh" });
    run_czmq.setCwd(b.path("."));
    run_czmq.addDirectoryArg(.{ .relative = .{ .base = .install_prefix } });
    _ = run_czmq.addOutputDirectoryArg("czmq");
    run_czmq.addPassthruArgs();
    run_czmq.expectExitCode(0);
    run_czmq.has_side_effects = true;
    run_czmq.step.dependOn(b.getInstallStep());
    b.step("czmq", "Build czmq against zlibzmq and run its selftests (args: -- [test names])").dependOn(&run_czmq.step);

    // zyre, on top of czmq (fetches both; needs cmake).
    const run_zyre = b.addSystemCommand(&.{ "sh", "downstream/zyre.sh" });
    run_zyre.setCwd(b.path("."));
    run_zyre.addDirectoryArg(.{ .relative = .{ .base = .install_prefix } });
    _ = run_zyre.addOutputDirectoryArg("zyre");
    run_zyre.addArg(if (draft) "draft" else "stable");
    run_zyre.addPassthruArgs();
    run_zyre.expectExitCode(0);
    run_zyre.has_side_effects = true;
    run_zyre.step.dependOn(b.getInstallStep());
    b.step("zyre", "Build czmq and zyre against zlibzmq and run zyre's selftests (args: -- [test names])").dependOn(&run_zyre.step);

    // goczmq, the Go binding, over czmq (fetches both; needs cmake and Go).
    const run_goczmq = b.addSystemCommand(&.{ "sh", "downstream/goczmq.sh" });
    run_goczmq.setCwd(b.path("."));
    run_goczmq.addDirectoryArg(.{ .relative = .{ .base = .install_prefix } });
    _ = run_goczmq.addOutputDirectoryArg("goczmq");
    run_goczmq.addArg(if (draft) "draft" else "stable");
    run_goczmq.addPassthruArgs();
    run_goczmq.expectExitCode(0);
    run_goczmq.has_side_effects = true;
    run_goczmq.step.dependOn(b.getInstallStep());
    b.step("goczmq", "Build czmq and run goczmq's Go tests against zlibzmq (args: -- [go test -run regexp])").dependOn(&run_goczmq.step);
}

fn interopExe(b: *std.Build, target: std.Build.ResolvedTarget, optimize: std.builtin.OptimizeMode, impl: []const u8) *std.Build.Step.Compile {
    const mod = b.createModule(.{ .target = target, .optimize = optimize, .link_libc = true });
    mod.addCSourceFile(.{ .file = b.path("interop/interop.c"), .flags = &.{"-std=c99"} });
    mod.addCMacro("INTEROP_IMPL", b.fmt("\"{s}\"", .{impl}));
    mod.addIncludePath(b.path("include"));
    return b.addExecutable(.{ .name = b.fmt("interop-{s}", .{impl}), .root_module = mod });
}

const coverage_dir: std.Build.LazyPath = .{ .relative = .{ .base = .install_prefix, .sub_path = "coverage" } };

fn coverageDir(b: *std.Build) *std.Build.Step {
    const mkdir = b.addSystemCommand(&.{ "mkdir", "-p" });
    mkdir.addDirectoryArg(coverage_dir);
    return &mkdir.step;
}

/// How unit and conformance test binaries are run.
const TestRunner = union(enum) {
    native,
    /// Valgrind memcheck: invalid accesses, uses of uninitialised values and
    /// definite or indirect leaks fail the run.
    valgrind,
    /// kcov, recording coverage of src/ into zig-out/coverage (made by this
    /// step). kcov merges the runs into zig-out/coverage/kcov-merged.
    kcov: *std.Build.Step,

    fn run(self: TestRunner, b: *std.Build, artifact: *std.Build.Step.Compile) *std.Build.Step.Run {
        const cmd = switch (self) {
            .native => return b.addRunArtifact(artifact),
            .valgrind => b.addSystemCommand(&.{
                "valgrind",
                "--quiet",
                "--error-exitcode=99",
                "--leak-check=full",
                "--show-leak-kinds=definite,indirect",
                "--errors-for-leak-kinds=definite,indirect",
            }),
            .kcov => |mkdir| kcov: {
                // kcov leaves kcov-merged empty when given relative paths,
                // and Zig passes them relative to the run's cwd.
                const kcov = b.addSystemCommand(&.{
                    "sh",
                    "-c",
                    \\exec kcov --include-path="$(cd "$1" && pwd)" "$(cd "$2" && pwd)" "$3"
                    ,
                    "kcov",
                });
                kcov.addDirectoryArg(b.path("src"));
                kcov.addDirectoryArg(coverage_dir);
                kcov.step.dependOn(mkdir);
                useLlvm(artifact);
                break :kcov kcov;
            },
        };
        cmd.addArtifactArg(artifact);
        return cmd;
    }
};

/// kcov reads line tables from DWARF. On x86_64, Debug builds otherwise use
/// Zig's own backend and linker, whose debug info kcov only partly reads: CI
/// reports came out covering 1 to 3 of src/'s files.
fn useLlvm(compile: *std.Build.Step.Compile) void {
    compile.use_llvm = true;
    if (compile.rootModuleTarget().ofmt == .elf) compile.use_lld = true;
}

/// Compiles Mbed TLS into `mod` and gives it the translated API as the
/// "mbedtls" import (src/tls/mbedtls.h).
fn addMbedTls(b: *std.Build, mod: *std.Build.Module, target: std.Build.ResolvedTarget, optimize: std.builtin.OptimizeMode) void {
    const dep = b.lazyDependency("mbedtls", .{}) orelse return;
    const user_config = "-DMBEDTLS_USER_CONFIG_FILE=\"mbedtls_user_config.h\"";
    mod.addIncludePath(dep.path("include"));
    mod.addIncludePath(b.path("src/tls"));
    mod.addCSourceFiles(.{
        .root = dep.path("library"),
        .files = &mbedtls_sources,
        .flags = &.{ "-std=c99", user_config },
    });
    const api = b.addTranslateC(.{
        .root_source_file = b.path("src/tls/mbedtls.h"),
        .target = target,
        .optimize = optimize,
    });
    api.addIncludePath(dep.path("include"));
    api.addIncludePath(b.path("src/tls"));
    api.defineCMacro("MBEDTLS_USER_CONFIG_FILE", "\"mbedtls_user_config.h\"");
    mod.addImport("mbedtls", api.createModule());
}

fn isOneOf(name: []const u8, names: []const []const u8) bool {
    for (names) |n| if (std.mem.eql(u8, n, name)) return true;
    return false;
}

const Conformance = struct {
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    lib: *std.Build.Step.Compile,
    libzmq_dir: []const u8,
    draft: bool,
    /// -Dwss=true: tells the tests ZMQ_HAVE_WSS.
    wss: bool = false,
    tsan: bool,
    runner: TestRunner = .native,
    /// Working directory for test runs: upstream's make_random_ipc_endpoint
    /// leaves tmpXXXXXX/ipc directories behind in it. On macOS, -Dtsan=true
    /// binaries find the TSan runtime dylib through an rpath into the global
    /// cache, which is relative when that cache is inside the project (as
    /// setup-zig does in CI), so CI moves the global cache out.
    scratch: ?std.Build.LazyPath = null,
    /// The previous test's run step: tests run one at a time, because many
    /// bind fixed ports (ENDPOINT_0 = tcp://127.0.0.1:5555). They still
    /// compile in parallel.
    last_run: ?*std.Build.Step = null,

    fn run(self: *Conformance, name: []const u8) *std.Build.Step {
        return self.runExe(self.exe(name), self.b.fmt("conformance {s}", .{name}), self.scratch);
    }

    fn exe(self: *Conformance, name: []const u8) *std.Build.Step.Compile {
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
        if (self.wss) mod.addCMacro("ZMQ_HAVE_WSS", "1");
        mod.addIncludePath(b.path("conformance"));
        mod.addIncludePath(upstream.path(b, "external/unity"));
        mod.addCSourceFile(.{ .file = upstream.path(b, "external/unity/unity.c"), .flags = &.{"-std=c99"} });
        const cxx_flags: []const []const u8 = &.{ "-std=c++11", "-Wno-deprecated-declarations" };
        mod.addCSourceFiles(.{
            .root = upstream.path(b, "tests"),
            .files = &.{ "testutil.cpp", "testutil_unity.cpp", "testutil_monitoring.cpp" },
            .flags = cxx_flags,
        });
        // In draft builds socket_config_null_server reads its config pointer
        // as an int, and test_security_zap passes it a key string: an
        // unaligned read that UBSan traps on (harmless in libzmq's builds).
        mod.addCSourceFile(.{
            .file = upstream.path(b, "tests/testutil_security.cpp"),
            .flags = &.{ "-std=c++11", "-Wno-deprecated-declarations", "-fno-sanitize=alignment" },
        });
        mod.addCSourceFile(.{ .file = upstream.path(b, b.fmt("tests/{s}.cpp", .{name})), .flags = cxx_flags });
        if (isOneOf(name, &conformance_tests_libsodium)) {
            mod.addCSourceFile(.{ .file = b.path("conformance/sodium_shim.cpp"), .flags = cxx_flags });
            // Found through pkg-config (Homebrew's or the distro's libsodium).
            mod.linkSystemLibrary("sodium", .{});
        }
        mod.linkLibrary(self.lib);

        return b.addExecutable(.{ .name = name, .root_module = mod });
    }

    /// `cwd`: working directory for the run (scratch or a fuzz corpus shard).
    fn runExe(self: *Conformance, artifact: *std.Build.Step.Compile, label: []const u8, cwd: ?std.Build.LazyPath) *std.Build.Step {
        const run_exe = self.runner.run(self.b, artifact);
        run_exe.setName(label);
        run_exe.expectExitCode(0);
        // Always run: a cached pass would hide flaky tests.
        run_exe.has_side_effects = true;
        if (cwd) |dir| run_exe.setCwd(dir);
        if (self.last_run) |prev| run_exe.step.dependOn(prev);
        self.last_run = &run_exe.step;
        return &run_exe.step;
    }
};
