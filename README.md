# zlibzmq

[![CI](https://github.com/felipecruz/zlibzmq/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/felipecruz/zlibzmq/actions/workflows/ci.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/felipecruz/zlibzmq/badges/coverage.json)](https://github.com/felipecruz/zlibzmq/actions/workflows/ci.yml)

zlibzmq is [libzmq](https://github.com/zeromq/libzmq), the ZeroMQ messaging library,
rewritten in Zig. It builds a `libzmq` that existing programs can use without being
recompiled: same header, same functions, same behaviour on the wire. Zig programs can
also use it directly, as a Zig package with an idiomatic API.

> [!WARNING]
> **This is an experiment. Do not use it in critical systems.**
> zlibzmq is an attempt to find out how far a faithful port of libzmq to Zig can go.
> It does not intend to replace the original implementation, which remains the
> reference. It has not been battle-tested.

**Latest release: [v0.0.7-a](https://github.com/felipecruz/zlibzmq/releases/tag/v0.0.7-a)**, the
first public release. It is an early alpha: the API matches libzmq 4.3, but expect rough
edges and report what breaks.

## What works

Almost everything libzmq does on Linux and macOS:

- **Every socket type.** PAIR, REQ/REP, DEALER/ROUTER, PUB/SUB, XPUB/XSUB, PUSH/PULL
  and STREAM, plus the newer thread-safe "draft" types: CLIENT/SERVER, RADIO/DISH,
  SCATTER/GATHER, CHANNEL, PEER and DGRAM.
- **Every common transport.** In-process (`inproc://`), TCP over IPv4 and IPv6, Unix
  domain sockets (`ipc://`), UDP, WebSocket (`ws://`), secure WebSocket (`wss://`), SOCKS5
  proxies, and Linux vsock for talking to virtual machines.
- **Security.** The NULL, PLAIN and CURVE mechanisms, with ZAP authentication. CURVE's
  cryptography comes from Zig's standard library, so there is no libsodium dependency.
- **The rest of the API.** `zmq_poll`, the newer `zmq_poller`, timers, `zmq_proxy`,
  socket monitoring, and the protocol versions ZMTP 1.0 to 3.1.
- **A native Zig API.** The same engine without the C ABI: error unions, slices, typed
  socket options, and an allocator of your choice. See [Using zlibzmq from Zig](docs/zig-api.md).

Not supported: Windows, the PGM/EPGM multicast, TIPC and VMCI transports, and GSSAPI
security.

There are no dependencies beyond libc. Secure WebSocket is optional (`-Dwss=true`):
it compiles [Mbed TLS](https://github.com/Mbed-TLS/mbedtls) 3.6 into the library.

## How we know it works

zlibzmq doesn't have tests of its own design as its main yardstick. It is checked
against libzmq itself and against real software built on top of libzmq:

- **libzmq's own test suite.** 96 of libzmq's tests pass unmodified against zlibzmq
  (117 with the draft API), compiled straight from the upstream source tree.
- **Talking to the real thing.** An interop harness pairs zlibzmq with the C libzmq
  over the network, in both directions, for every socket pattern, every security
  mechanism and every transport they share: TCP, IPC, WebSocket, secure WebSocket and
  UDP. Hundreds of combinations, all passing.
- **Software built on libzmq runs unchanged on it:**

  | Project | What it is | Result |
  |---|---|---|
  | [pyzmq](https://github.com/zeromq/pyzmq) | the Python binding | its test suite passes |
  | [czmq](https://github.com/zeromq/czmq) | the high-level C binding | 30 of 30 selftests |
  | [zyre](https://github.com/zeromq/zyre) | peer discovery and group messaging, on czmq | 7 of 7 selftests |
  | [goczmq](https://github.com/zeromq/goczmq) | the Go binding, on czmq | 101 of 104 tests (103 of 106 with drafts); three are skipped because they fail with libzmq too |

- **Sanitizers and fuzzing.** The unit and conformance tests also run under
  ThreadSanitizer and Valgrind. libzmq's fuzz tests run over a generated corpus,
  and Zig's coverage-guided fuzzer works on everything that parses what a peer
  sends: ZMTP and WebSocket frames, the security handshakes (including a real
  client and server with the fuzzer tampering in the middle), ZAP replies,
  metadata, the WebSocket upgrade and Z85. It runs on every push and for longer
  every night.

All of this runs in CI on every push, on Linux and macOS.

## Performance

libzmq's own benchmark tools, built once against each library and run side by side
(`zig build perf`), show zlibzmq as fast as libzmq or faster in every case. On an
8-core AMD Ryzen running Linux:

| Benchmark | libzmq | zlibzmq | |
|---|---:|---:|---:|
| inproc latency | 5.05 µs | 4.81 µs | 1.05× |
| inproc throughput, 64 B messages | 4.25M msg/s | 4.39M msg/s | 1.03× |
| TCP latency | 17.69 µs | 17.29 µs | 1.02× |
| TCP throughput, 64 B messages | 4.52M msg/s | 4.84M msg/s | 1.07× |
| IPC throughput, 64 B messages | 4.23M msg/s | 4.42M msg/s | 1.04× |
| proxy throughput, 64 B messages | 5.16M msg/s | 7.49M msg/s | 1.45× |

Results on Apple Silicon are similar. [PLAN.md](PLAN.md#9-status) has the full tables and how they
were measured.

## Platforms

| | Linux | macOS | Windows |
|---|---|---|---|
| x86_64 | ✅ tested in CI | 🔨 cross-compiled | ❌ |
| aarch64 (ARM) | 🔨 cross-compiled | ✅ tested in CI | ❌ |

The stable API is tested on both systems. The draft API is tested on Linux in CI and
passes on macOS locally. It needs Zig 0.17.0.

## Getting started

```sh
zig build                  # zig-out/lib/libzmq.{a,so,dylib} and zig-out/include/zmq.h
zig build -Ddraft=true     # also export the draft API
zig build -Dwss=true       # also build wss:// (fetches Mbed TLS)
zig build -Dtarget=x86_64-linux-gnu   # cross-compile
```

Link your program against `zig-out/lib/libzmq` exactly as you would against libzmq.
`examples/` has a C request/reply example (`zig build example-reqrep`) and a browser
page that talks to a C server over secure WebSocket (`examples/wss-browser`).

From Zig, add the package and import its `zmq` module:

```sh
zig fetch --save git+https://github.com/felipecruz/zlibzmq#v0.0.7-a
```

```zig
// build.zig
const zlibzmq = b.dependency("zlibzmq", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("zmq", zlibzmq.module("zmq"));
```

```zig
const zmq = @import("zmq");

const ctx = try zmq.Context.init(allocator);
defer ctx.deinit();
const socket = try ctx.socket(.req);
defer socket.close();
try socket.connect("tcp://127.0.0.1:5555");
try socket.send("Hello", .{});
```

[docs/zig-api.md](docs/zig-api.md) is the guide. `zig build docs` generates the reference
into `zig-out/docs`, and `zig build examples` runs the examples in `examples/zig`:
request/reply, publish/subscribe, a pipeline of worker threads with a poller, and CURVE
with a socket monitor.

### Running the checks

The conformance tests compile libzmq's test suite, so they need a libzmq checkout, by
default at `../libzmq` (`-Dlibzmq=<path>` to point elsewhere).

```sh
zig build test             # Zig unit tests (the engine, the C ABI and the Zig API)
zig build examples         # the Zig API examples
zig build conformance      # libzmq's tests that pass against zlibzmq
zig build ct -Dct=test_hwm # build and run one of libzmq's tests
zig build lint             # formatting (fix with: zig fmt src examples/zig build.zig)
zig build fuzz             # libzmq's fuzz tests over a generated corpus
zig build test --fuzz -Doptimize=ReleaseSafe   # coverage-guided fuzzing of the parsers (src/fuzz_test.zig; --fuzz=1M to stop)
zig build interop          # talk to a reference C libzmq over the wire
zig build perf -Doptimize=ReleaseFast   # benchmarks, zlibzmq vs libzmq
```

Any of them can run under ThreadSanitizer (`-Dtsan=true`), Valgrind (`-Dvalgrind=true`,
Linux) or with coverage (`-Dcoverage=true`, Linux, with kcov).

The downstream projects are fetched and built from source, so these need network
access and cmake (and Python or Go):

```sh
zig build pyzmq            # pyzmq's test suite
zig build czmq             # czmq's selftests
zig build zyre             # zyre's selftests, over czmq
zig build goczmq           # goczmq's tests, over czmq
```

## Working on zlibzmq

The port keeps libzmq's architecture rather than redesigning it: the same actors,
pipes, sessions and engines, so libzmq's source stays a reliable guide to this code.

- [PLAN.md](PLAN.md) has the plan, the phases, what each one delivered and what is next.
- [docs/architecture.md](docs/architecture.md) gives an overview, and each subsystem has
  a README with diagrams.
- Every exported function is checked at compile time against `zmq.h`, so the ABI can't
  drift silently.

Contributions made with AI assistance are welcome. Please run the checks above before
opening a pull request, and say in it how the change was produced.

### Layout

| Path | Contents |
|---|---|
| `include/` | `zmq.h` and `zmq_utils.h`, copied verbatim from libzmq (the ABI contract) |
| `src/c_api.zig` | the exported `zmq_*` functions |
| `src/zmq.zig` | the Zig API (the `zmq` module) |
| `src/core.zig` | the engine's root, shared by both |
| `src/actor/` | context, ownership and termination, I/O threads, reaper |
| `src/sock/` | the socket types |
| `src/pipe/` | message pipes, load balancing, fair queueing |
| `src/sub/` | subscription matching for PUB/SUB |
| `src/core/` | messages, lock-free queues, mailboxes, errors |
| `src/poll/` | the I/O reactor; `zmq_poll`, `zmq_poller`, timers |
| `src/net/`, `src/io/`, `src/zmtp/` | addresses and sockets; listeners, connecters, sessions, engines; the ZMTP protocol and security mechanisms |
| `conformance/`, `interop/`, `fuzz/`, `perf/` | running libzmq's tests, wire interop, fuzz corpus and benchmarks |
| `downstream/` | building and testing pyzmq, czmq, zyre and goczmq against zlibzmq |
| `examples/` | C, browser and Zig (`examples/zig`) examples |

## License

[MPL-2.0](LICENSE), the same as libzmq. zlibzmq is a translation of libzmq's source,
and is a derivative work of libzmq and its contributors.
