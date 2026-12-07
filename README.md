# zlibzmq

A drop-in replacement for [libzmq](https://github.com/zeromq/libzmq), written in Zig
with modern tooling.

> [!WARNING]
> **This is an experiment. Do not use it in critical systems.**
> zlibzmq is an attempt to find out how far a faithful port of libzmq to Zig can go.
> It does not intend to replace the original implementation, which remains the
> reference. The port is incomplete, and it has not been battle-tested.

## What it is

- **Drop-in C ABI.** It builds `libzmq.{a,so,dylib}` from the unmodified `zmq.h`.
  Every exported function's signature is checked at compile time against the header.
  Programs compiled against libzmq run against zlibzmq without recompiling.
- **A faithful port.** It keeps libzmq's architecture: the actor model, pipes and the
  termination handshake. It does not redesign them. libzmq's own test suite is the
  oracle: `zig build conformance` compiles the upstream tests and runs them against
  this library.
- **Modern tooling.** One `zig build` builds, tests, cross-compiles, lints and runs
  ThreadSanitizer, with no CMake or autotools. There are no dependencies beyond libc.
- **AI-contribution friendly.** The code is written to be worked on by people and
  coding agents alike:
  - `PLAN.md` holds the phased plan and the current status.
  - Each subsystem has a README with diagrams.
  - Progress can be measured: the list of upstream tests that pass, in `build.zig`.
  - Every claim can be checked with a single command (see below).

  Contributions made with AI assistance are welcome. Please run the checks below
  before opening a PR, and say in the PR how the change was produced.

## Status

The port is at the end of Phase 3 of 8. Inproc transport works, with the PAIR, DEALER,
ROUTER, REQ, REP, PUSH, PULL, PUB, SUB, XPUB and XSUB socket types, plus `zmq_poll`,
`zmq_poller`, `zmq_timers`, `zmq_proxy` and the socket monitor. TCP, IPC and security are
not implemented yet. See [PLAN.md](PLAN.md#9-status) for details and the list of
conformance tests that pass.

Platforms: macOS (kqueue) and Linux (epoll). Windows is out of scope for now.

## Building

You need Zig 0.17.0. The conformance tests also need a libzmq checkout, by default
at `../libzmq`; use `-Dlibzmq=<path>` to point elsewhere.

```sh
zig build                       # zig-out/lib/libzmq.{a,dylib,so}, zig-out/include/zmq.h
zig build -Ddraft=true          # also export the draft API
zig build test                  # Zig unit tests
zig build conformance           # upstream libzmq tests expected to pass
zig build ct -Dct=test_hwm      # build and run any single upstream test
zig build lint                  # formatting (fix with: zig fmt src build.zig)
zig build test -Dtsan=true      # any step above can run under ThreadSanitizer
zig build example-reqrep        # C example linked through the ABI
zig build -Dtarget=x86_64-linux-gnu   # cross-compile
```

## CI and releases

GitHub Actions (`.github/workflows/`):

- **`ci.yml`** runs on pushes to `main` and on PRs:
  - lint;
  - build, unit tests, upstream conformance and the C example on Linux and macOS, in
    both stable and `-Ddraft=true` builds;
  - ThreadSanitizer runs;
  - cross-compiles for x86_64/aarch64 Linux and macOS.
- **`release.yml`** runs on a `v*` tag that matches `build.zig.zon`'s version. It runs
  CI, then publishes a GitHub pre-release with prebuilt `libzmq` archives (lib +
  headers) and SHA-256 checksums.

## Layout

| Path | Contents |
|---|---|
| `include/` | `zmq.h` and `zmq_utils.h`, copied verbatim from libzmq (the ABI contract) |
| `src/c_api.zig` | the exported `zmq_*` functions |
| `src/actor/` | context, ownership/termination, I/O threads, reaper |
| `src/sock/` | `SocketBase` and the socket types |
| `src/pipe/` | message pipes, load balancing, fair queueing, distribution |
| `src/sub/` | subscription tries for PUB/SUB |
| `src/core/` | messages, lock-free queues, mailboxes, errors |
| `src/poll/` | io-thread reactor; `zmq_poll`, `zmq_poller`, `zmq_timers` |
| `src/proxy.zig`, `src/os/` | `zmq_proxy`; libc wrappers |
| `conformance/` | glue for building libzmq's test suite against this library |
| `docs/architecture.md` | overview and diagrams |

## License

[MPL-2.0](LICENSE), the same as libzmq. zlibzmq is a translation of libzmq's source,
and is a derivative work of libzmq and its contributors.
