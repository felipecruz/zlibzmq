# zlibzmq

[![CI](https://github.com/felipecruz/zlibzmq/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/felipecruz/zlibzmq/actions/workflows/ci.yml)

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

Phases 0–6 of 8 are done. The inproc, TCP and IPC transports work, speaking
ZMTP 1.0 to 3.1 with the NULL, PLAIN and CURVE security mechanisms (and ZAP), with the PAIR, DEALER,
ROUTER, REQ, REP, PUSH, PULL, PUB, SUB, XPUB, XSUB and STREAM socket types and the thread-safe draft
types CLIENT, SERVER, RADIO, DISH, GATHER, SCATTER, CHANNEL and PEER and the draft DGRAM, plus
`zmq_poll`, `zmq_poller`, `zmq_timers`, `zmq_proxy` and the socket monitor. 96 of libzmq's own tests
pass against it (117 in draft builds),
and every socket pair and security mechanism interoperates over TCP and IPC with the reference C
libzmq in both directions. CURVE uses Zig's standard library crypto, so there is no libsodium
dependency. Besides TCP, IPC and inproc it speaks WebSocket (`ws://`), UDP (RADIO/DISH, DGRAM) and SOCKS5
proxies, on Linux vsock (`vsock://`), and with `-Dwss=true` WebSocket over TLS (`wss://`, on
[Mbed TLS](https://github.com/Mbed-TLS/mbedtls) 3.6, compiled in).
See [PLAN.md](PLAN.md#9-status)
for details and the list of conformance tests that pass.

### Compatibility

| | Linux (epoll) | macOS (kqueue) | Windows |
|---|---|---|---|
| x86_64 | ✅ tested in CI | 🔨 cross-compiled | ❌ out of scope |
| aarch64 | 🔨 cross-compiled | ✅ tested in CI | ❌ out of scope |
| Stable API (`-Ddraft=false`) | ✅ | ✅ | — |
| Draft API (`-Ddraft=true`) | ✅ | ⚠️ passes locally, not run in CI | — |
| ThreadSanitizer | ✅ | ✅ | — |
| Wire interop with C libzmq | ✅ 4.3.5 (Ubuntu package), and the pinned libzmq built with drafts, ws, wss and CURVE | ✅ 4.3.5 (Homebrew, incl. ws) | — |
| pyzmq 27.3 test suite | ✅ | ✅ | — |
| czmq selftests (all 30) | ✅ | ✅ | — |

| Feature | Status |
|---|---|
| Transports | ✅ `inproc`, `tcp` (IPv4/IPv6), `ipc` · ✅ draft: `udp` (unicast and multicast, RADIO/DISH/DGRAM) · ✅ `ws` (ZWS 2.0, NULL/PLAIN/CURVE) · ✅ SOCKS5 proxies · ✅ `vsock` (Linux) · ✅ `wss` (`-Dwss=true`) · ❌ `pgm`, `epgm`, `tipc`, `vmci` |
| ZMTP | ✅ 1.0, 2.0, 3.0, 3.1 |
| Security | ✅ NULL, PLAIN, CURVE + ZAP · ❌ GSSAPI (out of scope) |
| Socket types | ✅ PAIR, REQ, REP, DEALER, ROUTER, PUB, SUB, XPUB, XSUB, PUSH, PULL, STREAM · ✅ draft: CLIENT, SERVER, RADIO, DISH, GATHER, SCATTER, CHANNEL, PEER, DGRAM |
| Zig | 0.17.0 |

✅ tested in CI · 🔨 compiles only · ⚠️ partial coverage · ❌ not supported

## Building

You need Zig 0.17.0. The conformance tests also need a libzmq checkout, by default
at `../libzmq`; use `-Dlibzmq=<path>` to point elsewhere.

```sh
zig build                       # zig-out/lib/libzmq.{a,dylib,so}, zig-out/include/zmq.h
zig build -Ddraft=true          # also export the draft API
zig build -Dwss=true            # also build wss:// (fetches Mbed TLS 3.6, Apache-2.0, and links it in)
zig build test                  # Zig unit tests
zig build conformance           # upstream libzmq tests expected to pass
                                #   (-Dlibsodium=true adds test_security_curve, which needs libsodium)
zig build ct -Dct=test_hwm      # build and run any single upstream test
zig build lint                  # formatting (fix with: zig fmt src build.zig)
zig build test -Dtsan=true      # any step above can run under ThreadSanitizer
zig build test conformance -Dvalgrind=true   # ... or Valgrind memcheck (Linux; errors and leaks fail)
zig build test conformance -Dcoverage=true   # ... or kcov (Linux): report in zig-out/coverage/kcov-merged
zig build example-reqrep        # C example linked through the ABI
zig build example-wss -Dwss=true -- cert.pem key.pem   # wss:// publisher for examples/wss-browser (browser page + JS client)
zig build interop               # wire interop matrix against a reference C libzmq
                                #   (-Dref-libzmq=<prefix>; default Homebrew on macOS, pkg-config elsewhere)
zig build fuzz                  # upstream fuzz tests over a generated corpus
                                #   (-Dfuzz-cases=N -Dfuzz-seed=S for longer runs)
zig build pyzmq                 # build pyzmq against zlibzmq and run its test suite
                                #   (needs python3 and network; PYZMQ_REF=<tag> to pick a release)
zig build czmq                  # build czmq against zlibzmq and run its selftests
                                #   (needs cmake and network; CZMQ_REF=<commit> to pick one)
zig build -Dtarget=x86_64-linux-gnu   # cross-compile
```

## CI and releases

GitHub Actions (`.github/workflows/`):

- **`ci.yml`** runs on pushes to `main` and on PRs:
  - lint, plus a [zizmor](https://docs.zizmor.sh) audit of the workflows;
  - build, unit tests, upstream conformance, fuzz tests, the C example and interop with
    the reference C libzmq on Linux and macOS (stable builds), plus `-Ddraft=true -Dwss=true` on Linux,
    where interop runs against the pinned libzmq built with drafts, ws, wss and CURVE
    (`.github/scripts/build-libzmq-ref.sh`): draft socket types, `ws://`, `wss://` and UDP;
  - pyzmq's test suite and czmq's selftests against zlibzmq on Linux and macOS (stable builds);
  - ThreadSanitizer runs, and the unit and conformance tests under Valgrind memcheck (Linux);
  - line coverage of `src/` with kcov (Linux), shown in the job summary, uploaded as an artifact
    and, on `main`, published to the `badges` branch (the README badge is off until the
    CI numbers agree with local kcov runs);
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
| `src/net/`, `src/io/`, `src/zmtp/` | TCP/IPC addresses and sockets; listeners, connecters, sessions, the stream engine; ZMTP codecs and mechanisms |
| `conformance/` | glue for building libzmq's test suite against this library |
| `interop/` | wire interop harness run against a reference C libzmq |
| `fuzz/` | corpus generator for the upstream fuzz tests |
| `downstream/` | scripts that build and test bindings (pyzmq, czmq) against this library |
| `docs/architecture.md` | overview and diagrams |

## License

[MPL-2.0](LICENSE), the same as libzmq. zlibzmq is a translation of libzmq's source,
and is a derivative work of libzmq and its contributors.
