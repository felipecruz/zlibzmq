# zlibzmq — libzmq rewritten in Zig

Reference: `../libzmq` @ 46493370 (v4.3.6, ~50k LOC C++ in 281 files under `src/`).
Toolchain: Zig 0.17.0 (pin it in `build.zig.zon`; Zig is pre-1.0 and std APIs churn between releases).
Architecture docs with mermaid diagrams: [docs/architecture.md](docs/architecture.md) and `src/*/README.md`
(update them when a phase changes how modules interact).

## 1. Goals and non-goals

**Goals**
1. **Drop-in C ABI.** Build `libzmq.{so,dylib,a}` that exports the public `zmq.h` API
   (98 `ZMQ_EXPORT` functions, same constants, same `zmq_msg_t` size/alignment, same errno
   semantics). Existing C/C++ programs, czmq, goczmq and zyre link against it unchanged.
2. **Wire compatible.** ZMTP 3.1 (with 3.0 / 2.0 / 1.0 peer downgrade), NULL / PLAIN / CURVE
   mechanisms, ZAP — interoperable with C libzmq in both directions.
3. **Native Zig API** as a thin, idiomatic layer (`zmq.Context`, `zmq.Socket`, error unions,
   explicit allocators) on top of the same core. The C ABI and the Zig API are both thin layers
   over the engine; neither goes through the other.
4. **Performance parity** with libzmq on the `perf/` benchmarks (within ~10%).

**Non-goals (initially)** — kept out of v1, revisit later:
PGM/EPGM, NORM, TIPC, VMCI, GSSAPI, Windows (wepoll/IOCP), `/dev/poll`, `pollset`, `select`.

## 2. Strategy

**Port the architecture faithfully, not line by line.** libzmq's semantics (HWM, linger,
reconnect, termination ordering, subscription forwarding) are emergent properties of its
actor model: io threads communicate *only* via commands over lock-free mailboxes, and sockets
talk to sessions via `ypipe`-backed pipes. Re-designing that (e.g. onto `std.Io` or a
generic async runtime) would mean re-discovering 15 years of edge cases. So:

- Keep the object model: `ctx`, `io_thread`, `reaper`, `object`/`own` (ownership tree +
  termination handshake), `pipe`, `session_base`, `socket_base`, engines, mechanisms.
- Replace C++ inheritance with Zig idioms: tagged unions for closed sets (socket types,
  mechanisms, transports, encoders/decoders); vtable structs only where the set is open
  (`i_poll_events`, `i_engine`).
- Use our own reactor (kqueue / epoll / poll) — do **not** depend on `std.Io` for the core
  until it stabilises; isolate OS calls behind `src/os/` so this can change later.
- Allocator is a `std.mem.Allocator` owned by the context; the C ABI uses `std.heap.c_allocator`.
- Link libc (needed for `errno`, `getaddrinfo`, and to be a well-behaved C library).

**Use the C++ test suite as the conformance oracle.** 146 of 152 files in `libzmq/tests` use only
the public API (4 include internal headers; easy to stub). `build.zig` compiles them (Zig can
build C++ and Unity) and links them against zlibzmq. Progress = number of upstream tests passing.

## 3. Repository layout

```
zlibzmq/
  build.zig, build.zig.zon
  include/zmq.h, zmq_utils.h     # copied verbatim from libzmq (ABI contract)
  src/
    core.zig                     # the engine's root module, shared by both front ends
    zmq.zig                      # native Zig API (the public `zmq` module); tests in zmq_test.zig
    c_api.zig                    # export fn zmq_* (errno mapping, msg_t layout asserts)
    core/   err, clock, atomic, ypipe, yqueue, signaler, mailbox, mailbox_safe, msg,
            metadata, array, blob, random, z85
    poll/   poller.zig (interface), kqueue.zig, epoll.zig, poll.zig, timers
    actor/  object, own, ctx, io_thread, reaper, io_object, command
    pipe/   pipe, lb, fq, dist
    sock/   socket_base, options, pair, push, pull, pub, sub, xpub, xsub, req, rep,
            dealer, router, stream, (draft) client, server, radio, dish, gather,
            scatter, peer, channel
    sub/    trie, mtrie, radix_tree
    session/ session_base, req_session, radio_session, dish_session
    transport/ address, tcp, ipc, inproc, udp, ws, wss, vsock, socks
    engine/ stream_engine_base, zmtp_engine, raw_engine, ws_engine, udp_engine,
            v1/v2/v3_1 encoder+decoder, raw codec, ws codec
    mech/   mechanism_base, null, plain_client/server, curve_client/server, zap_client
    proxy.zig, poller_api.zig (zmq_poll / zmq_poller), monitor.zig
  tests/        # Zig unit tests (ports of libzmq/unittests + new ones)
  conformance/  # build glue to run ../libzmq/tests against us
  interop/      # zlibzmq <-> C libzmq over tcp/ipc, all socket pairs × mechanisms
  perf/         # Zig ports of local_lat/remote_lat/local_thr/remote_thr/inproc_*
```

## 4. Dependency replacement

| libzmq dependency | zlibzmq |
|---|---|
| libsodium / tweetnacl (CURVE) | `std.crypto.nacl.Box` (Curve25519 + XSalsa20-Poly1305) |
| `external/sha1` (WS handshake) | `std.crypto.hash.Sha1` |
| GnuTLS (WSS) | deferred; `std.crypto.tls` has no server side — evaluate a C dep or own impl later |
| `external/unity` | Zig tests for unit level; Unity only for running upstream C++ tests |
| `external/wepoll` | out of scope (Windows later) |
| pthreads | `std.Thread`, `std.Thread.Mutex/Condition`, `std.atomic.Value` |

## 5. Phases

Each phase ends with a measurable milestone. Rough size is Zig LOC to write.

### Phase 0 — Scaffolding (≈1 wk)
- `build.zig`: static + shared lib named `zmq`, Zig test step, `conformance` step building
  `../libzmq/tests/*.cpp` + Unity against our lib, option `-Ddraft=true`.
- Copy `zmq.h`; `c_api.zig` exports every symbol as a stub returning `-1/ENOTSUP`.
- `comptime` asserts: `@sizeOf(zmq_msg_t) == 64`, constants match header (generate via `@cImport`).
- CI: macOS (kqueue) + Linux (epoll), Zig version pinned.
- **Milestone:** `nm` on our dylib lists the same exported symbols as libzmq's; `test_version` passes.

### Phase 1 — Core primitives (≈3k LOC, 2 wks)
`err` (errno mapping, `ETERM`, `EFSM`, `EMTHREAD` etc.), `clock`, `atomic_counter/ptr`,
`yqueue` + `ypipe` + `ypipe_conflate` (lock-free SPSC — port carefully, memory orderings
must match), `signaler` (socketpair/eventfd), `mailbox`, `mailbox_safe`, `msg`
(VSM / LMSG / CMSG / ZCLMSG, refcounting, routing-id, group, metadata), `z85`, `random`.
- **Milestone:** ported `unittest_ypipe`; msg tests; `test_msg_flags`, `test_msg_ffn` pass via C API.

### Phase 2 — Actor model + inproc (≈4k LOC, 3 wks)
`poller` (kqueue, epoll, poll fallback) + timers, `object`/`own` (command dispatch,
term handshake), `ctx` (sockets, endpoints registry, io-thread pool, `zmq_ctx_*` options),
`io_thread`, `reaper`, `pipe` (HWM, delimiter, term protocol), `socket_base`
(send/recv paths, `ZMQ_FD`/`ZMQ_EVENTS`, linger, bind/connect/unbind/disconnect),
`options` (all ~80 sockopts; table-driven), inproc transport, PAIR.
- **Milestone:** `test_pair_inproc`, `test_ctx_options`, `test_ctx_destroy` pass (stable build).
  `test_term_endpoint` was listed here but is TCP/IPC only; it moved to Phase 4. Inproc
  unbind/disconnect is covered by Zig tests in `src/c_api.zig`.

### Phase 3 — Socket patterns (≈4k LOC, 3 wks)
`dist`; PUB/SUB/XPUB/XSUB (+ `trie`, `mtrie`, `radix_tree`,
XPUB verbose/manual/welcome msg), REQ/REP (+ relaxed/correlate), DEALER/ROUTER (routing ids,
mandatory, handover, probe), `zmq_poll`, `zmq_poller_*`, `zmq_proxy[_steerable]`, socket monitor.
- **Milestone:** all inproc-only upstream tests for these patterns pass; ported
  `unittest_mtrie`, `unittest_radix_tree`.

### Phase 4 — Network + ZMTP (≈6k LOC, 5 wks) — *the critical phase*
Address parsing/resolution (`tcp_address`, `ip_resolver`, IPv6, interface names, `ZMQ_BINDTODEVICE`),
`tcp_listener`/`tcp_connecter` (reconnect ivl/max/backoff, `ZMQ_CONNECT_TIMEOUT`), IPC,
`session_base`, `stream_engine_base`, `zmtp_engine` (greeting, version negotiation,
handshake timer, heartbeats PING/PONG, `ZMQ_HANDSHAKE_IVL`), v1/v2/v3.1 encoders/decoders,
NULL mechanism, metadata properties, STREAM + raw engine.
- **Milestone:** tcp/ipc upstream tests pass (incl. `test_term_endpoint`, and `test_ctx_options` with `-Ddraft=true`); `interop/` matrix green: every socket pair ×
  {zlibzmq bind, C connect} and reverse; fuzz tests (`test_*_null_fuzzer`) run under `zig build fuzz`.

### Phase 5 — Security (≈2k LOC, 2 wks)
`mechanism_base`, PLAIN client/server, CURVE client/server (cookie, nonce handling, `zmq_curve_keypair`/`public`),
ZAP client (`inproc://zeromq.zap.01`), `ZMQ_ZAP_ENFORCE_DOMAIN`.
- **Milestone:** `test_security_*` pass; CURVE interop with C libzmq; curve fuzzers run clean.

### Phase 6 — Drafts & extra transports (≈4k LOC, 4 wks)
CLIENT/SERVER, RADIO/DISH (+ UDP), GATHER/SCATTER, PEER, CHANNEL, `zmq_msg_set_group`,
WS (+ SHA1 handshake), SOCKS5 proxy, vsock (Linux). WSS last, after TLS decision.
Draft options and APIs left from Phase 4: `zmq_socket_monitor_pipes_stats`, `ZMQ_METADATA`,
`ZMQ_HELLO_MSG`/`ZMQ_DISCONNECT_MSG`/`ZMQ_HICCUP_MSG`, `ZMQ_ROUTER_NOTIFY`, `ZMQ_BUSY_POLL`.
- **Milestone:** upstream test suite with `-Ddraft=true` green except explicitly skipped transports.

### Phase 7 — Hardening & ecosystem (≈3 wks initial)
- ✅ Perf: port `perf/` tools; compare against C libzmq (latency, throughput, inproc); profile `msg`
  copying, batching in encoders, ypipe flush.
- ✅ Run **czmq**, **goczmq** and **zyre** test suites linked against zlibzmq.
- ✅ Continuous fuzzing of decoders/mechanisms; ✅ TSan runs (`-fsanitize-thread`) on the conformance suite.
- ✅ Native Zig API, docs, examples.

### Phase 8 (later) — Windows, then possibly PGM/NORM/TIPC on demand.

**Total:** ~25–30k Zig LOC, ~5–6 months for one experienced engineer to reach Phase 6;
Phases 4–5 are where most of the schedule risk lives.

## 6. Testing pyramid

1. **Zig unit tests** next to each module (`zig build test`).
2. **Upstream conformance:** `zig build conformance` — compiles libzmq's 146 public-API tests
   against our lib; a `conformance/expected.txt` lists tests expected to pass, so regressions fail CI
   and progress is visible.
3. **Interop:** builds C libzmq from `../libzmq` and runs peer-to-peer matrices across
   socket types, transports (tcp, ipc, ws) and mechanisms.
4. **Fuzzing:** reuse the libzmq fuzzer harnesses + Zig's built-in fuzzing on decoders.
5. **Ecosystem:** czmq / zyre selftests.

### CI and releases

GitHub Actions (`.github/workflows/`):

- **`ci.yml`** runs on pushes to `main` and on PRs:
  - lint, plus a [zizmor](https://docs.zizmor.sh) audit of the workflows;
  - coverage-guided fuzzing of the parsers, about 150K runs (`fuzz` job; `fuzz.yml` runs ~2.3M nightly);
  - build, unit tests, upstream conformance, fuzz tests, the C example and interop with
    the reference C libzmq on Linux and macOS (stable builds), plus `-Ddraft=true -Dwss=true` on
    Linux, where interop runs against the pinned libzmq built with drafts, ws, wss and CURVE
    (`.github/scripts/build-libzmq-ref.sh`): draft socket types, `ws://`, `wss://` and UDP;
  - pyzmq's test suite and czmq's selftests against zlibzmq on Linux and macOS (stable builds),
    and zyre's selftests and goczmq's tests in all three builds;
  - ThreadSanitizer runs, and the unit and conformance tests under Valgrind memcheck (Linux);
  - line coverage of `src/` with kcov (Linux), shown in the job summary, uploaded as an artifact
    and, on `main`, published to the `badges` branch for the README badge. Coverage builds use
    LLVM (and LLD on ELF): kcov only partly read the debug info of Zig's own x86_64 backend,
    and reports covered 1 to 3 files. The job fails if fewer than 60 files have line data;
  - cross-compiles for x86_64/aarch64 Linux and macOS.
- **`release.yml`** runs on a `v*` tag that matches `build.zig.zon`'s version. It runs CI, then
  publishes a GitHub pre-release with prebuilt `libzmq` archives (lib + headers) and SHA-256
  checksums.

Options of `zig build` not in the README: `-Dlibsodium=true` adds `test_security_curve` (which
builds CURVE commands with libsodium) to `conformance`; `-Dfuzz-cases=N -Dfuzz-seed=S` for longer
fuzz runs; `-Dref-libzmq=<prefix>` picks the C libzmq for `interop` and `perf` (default Homebrew
on macOS, pkg-config elsewhere); `PYZMQ_REF`, `CZMQ_REF`, `ZYRE_REF`, `GOCZMQ_REF` pick the
downstream versions; `zig build example-wss -Dwss=true -- cert.pem key.pem` runs the
`examples/wss-browser` server.

## 7. Risks

| Risk | Mitigation |
|---|---|
| Zig std API churn (0.17 → 0.18 …) | Pin version; wrap OS/std calls in `src/os/`; upgrade deliberately |
| Lock-free ypipe / memory ordering bugs | Port with identical orderings, TSan, stress tests |
| C ABI subtleties (`errno` is per-thread libc errno, `zmq_msg_t` opaque layout, `zmq_free_fn` callbacks, `ZMQ_FD` semantics, edge-triggered signaling) | Comptime layout asserts; run upstream tests from day 1 |
| Termination/linger races in `own`/`pipe` term protocol | Keep libzmq's handshake exactly; dedicated `test_ctx_destroy`/`test_term_*` stress loop |
| WSS needs a TLS server | Defer; decide C dep (e.g. mbedTLS/BearSSL) vs. pure Zig later |
| **Licensing:** libzmq is MPL-2.0; a translation of its source is a derivative work | zlibzmq should be MPL-2.0 with per-file headers crediting libzmq |

## 8. Decisions

1. ✅ Drop-in C ABI is **required**.
2. ✅ v1 platforms: **macOS + Linux**.
3. ✅ v1 = stable API + cheap draft functions/options behind `-Ddraft=true` (poller, timers,
   monitor v2, small sockopts). Draft socket types are post-v1, but the core is designed for
   thread-safe sockets from Phase 2. Phase 6 becomes post-v1.
4. ✅ License: **MPL-2.0** (port of libzmq; per-file headers credit libzmq).
5. ✅ OS layer calls libc directly via `std.c` (pthreads, sockets, kqueue/epoll). Zig 0.17
   moved most of `std.posix` and the thread primitives behind `std.Io`, which we avoid in the core.

## 9. Status

| Phase | State | Notes |
|---|---|---|
| 0 Scaffolding | ✅ done (2026-12-05) | `build.zig` (static+shared `libzmq`, `-Ddraft`, `-Dlibzmq=`, `-Dct=<test>`), `zmq.h` translated with translate-c, all 97 `zmq_*` functions defined with **comptime-checked signatures against the header**; exports exactly 70 stable / 97 draft symbols. Upstream tests compile against us via `zig build conformance`. |
| 1 Core primitives | ✅ done (2026-12-05) | err/errno mapping, clock, z85, yqueue, ypipe (lock-free SPSC), ypipe_conflate, msg (64-byte zmq_msg_t, VSM/LMSG/CMSG/ZCLMSG, refcounts, groups), metadata, pthread mutex/condvar, signaler (eventfd/socketpair), mailbox + safe mailbox. `zmq_msg_*` C API wired. `random` moved to Phase 5 (only CURVE needs it). |
| 2 Actor model + inproc | ✅ done (2026-12-07) | ctx (slots, lazy start, term/shutdown, pending inproc connects, `ZMQ_THREAD_*` options applied to background threads: sched policy/priority, Linux affinity, `ZMQbg/...` names), io threads, reaper, kqueue/epoll poller with timers, object/own ownership + term handshake, pipes (HWM, conflate, term protocol), socket_base (blocking send/recv with timeouts, command throttling, inproc unbind/disconnect), inproc transport, PAIR/DEALER/ROUTER/REQ/REP + PUSH/PULL (pulled forward from Phase 3), core sockopts, `zmq_sendiov`/`zmq_recviov`. `examples/reqrep.c` runs (`zig build example-reqrep`); a binary compiled against reference libzmq runs unchanged on zlibzmq. |
| 3 Socket patterns | ✅ done (2026-12-07) | `dist`; PUB/SUB/XPUB/XSUB with `trie`/`mtrie`/`radix_tree` (`src/sub/`, iterative and OOM-safe, libzmq's mtrie/radix unit tests ported) and XPUB verbose/verboser/manual/manual-last-value/nodrop/welcome-msg, ZMQ_INVERT_MATCHING, ZMQ_ONLY_FIRST_SUBSCRIBE, ZMQ_TOPICS_COUNT; `zmq_poll`, `zmq_ppoll` (pselect, as libzmq), `zmq_poller_*`, `zmq_timers_*`; `zmq_proxy`/`zmq_proxy_steerable` (libzmq's zmq_poll-based variant); socket monitor (v1/v2 events; only MONITOR_STOPPED until TCP exists). Also fixed: the inproc connect-before-bind data race (pending pipes defer termination; HWMs travel in `inproc_connected`), a use-after-free on the connecting socket's tag, and seqnum accounting on OOM in `pendConnection`. Not done: thread-safe sockets in the poller (no CLIENT/SERVER yet), `zmq_socket_monitor_pipes_stats` (needs io threads, Phase 4). |
| 4 Network + ZMTP | ✅ done (2026-12-08) | TCP and IPC transports (`src/net/`: libzmq's ip_resolver with its unit tests ported, tcp/ipc addresses incl. `source;dest`, IPv6, interface names, abstract IPC namespace, `ipc://*` wildcard, accept filters), listener/connecter with reconnect interval/backoff/jitter, `ZMQ_CONNECT_TIMEOUT`, `ZMQ_RECONNECT_STOP` (`src/io/`), sessions (incl. REQ reply checks, `ZMQ_IMMEDIATE` and pipe hiccups that resend subscriptions), the stream engine (ZMTP 1.0/2.0/3.0/3.1 greeting and version negotiation, handshake timeout, heartbeats PING/PONG/TTL), v1/v2/v3.1/raw encoders and decoders with zero-copy receive buffers (`src/zmtp/`), the NULL mechanism with ZAP, message metadata (Socket-Type, Routing-Id, Peer-Address, `__fd`), ZMQ_STREAM, all monitor events, TCP options (keepalive, TOS, priority, maxrt, bind-to-device, ...), `zmq_unbind`/`zmq_disconnect` for TCP/IPC, `zmq_socket_get_peer_state`. Milestone: `zig build interop` (`interop/interop.c`, built once against zlibzmq and once against a reference C libzmq) runs 14 scenarios (PAIR, REQ/REP, REQ/ROUTER, DEALER/REP, DEALER/ROUTER, DEALER/DEALER, ROUTER/ROUTER, PUSH/PULL, PUB/SUB, PUB/XSUB, XPUB/SUB, XPUB/XSUB, heartbeats, STREAM) over tcp, ipc and tcp6, with each implementation on each role and each side binding: 168/168 pass against libzmq 4.3.5, checking payloads from 0 B to 1 MB, frame boundaries and the peer's Socket-Type. `zig build fuzz` runs the upstream bind/connect, null, stream, socket-options and z85 fuzzers over a corpus generated by `fuzz/corpus.c` (handcrafted ZMTP 1.0–3.1 streams, endpoints, option values, plus seeded mutations; `-Dfuzz-cases`, `-Dfuzz-seed`; sharded under upstream's 60 s test watchdog); clean at 32, 170 and 400 cases. Moved to Phase 6 (all draft API): `zmq_socket_monitor_pipes_stats`, `ZMQ_METADATA`, hello/disconnect/hiccup messages, ROUTER_NOTIFY; SOCKS5 was already planned there. |
| 6 Drafts & transports | ✅ done (2026-12-12) | Thread-safe sockets (libzmq's `_thread_safe`): a recursive per-socket lock held by every API call, a condition-variable mailbox sharing it, a signaler for the reaper, and `zmq_poller` signalers (`zmq_poller_fd`; `zmq_poll` falls back to a poller when an item is thread-safe). On top: CLIENT, SERVER (32-bit routing ids in `zmq_msg_routing_id`, `zmq_disconnect_peer`), GATHER, SCATTER, CHANNEL and PEER (`zmq_connect_peer`). `test_client_server`, `test_thread_safe`, `test_poller`, `test_scatter_gather`, `test_channel`, `test_peer`, `test_peer_disconnect` pass, also under TSan, and `test_ctx_destroy`, `test_heartbeats`, `test_use_fd` now pass in draft builds too. `interop/` gained `client-server`, `scatter-gather`, `channel` and `peer` (12/12 each against Homebrew's libzmq 4.3.5). They need draft builds on both sides, since a stable libzmq rejects these types in the ZMTP handshake: they run with `-Ddraft=true` on macOS and are skipped against Ubuntu's stable libzmq. RADIO and DISH (groups, `zmq_join`/`zmq_leave`, the radio/dish sessions that turn JOIN/LEAVE commands and group frames into messages) over TCP, IPC, inproc and the `udp://` transport (`src/io/udp_engine.zig`, `src/net/udp_address.zig`: unicast, IPv4/IPv6 multicast with interface selection, loop and hops), and DGRAM (raw datagrams with an "ip:port" frame): `test_radio_dish` and `test_dgram` pass; `interop/` gained `radio-dish` (12/12). Interop now also runs over `ws://` and `wss://` (embedded localhost certificate), with `radio-dish-udp` and `dgram` scenarios over UDP, against the pinned libzmq built with drafts, WebSocket, GnuTLS and libsodium (`.github/scripts/build-libzmq-ref.sh`, in CI's draft job): 498/498 runs, 96 each over ws and wss; and over ws against Homebrew's 4.3.5 (316/316 stable). The draft options: `ZMQ_HELLO_MSG`, `ZMQ_DISCONNECT_MSG` (bound and inproc peers), `ZMQ_HICCUP_MSG` (reconnects), `ZMQ_ROUTER_NOTIFY`, `ZMQ_METADATA` ("X-" properties in the handshake), `ZMQ_BUSY_POLL` (SO_BUSY_POLL), and `zmq_socket_monitor_pipes_stats` (each pipe's peer end reports its queue through a command round trip, as ZMQ_EVENT_PIPES_STATS): `test_hello_msg`, `test_disconnect_msg`, `test_hiccup_msg`, `test_router_notify`, `test_app_meta`, `test_busy_poll` pass, and `test_monitor` now also in draft builds. SOCKS5 (`ZMQ_SOCKS_PROXY`, `ZMQ_SOCKS_USERNAME`/`PASSWORD`, RFC 1928/1929) in the TCP connecter: `test_socks` passes (all 15 cases), and czmq's `zsock` selftest with it (czmq: 30/30). WebSocket (`ws://`, ZWS 2.0): the HTTP upgrade (`src/io/ws_handshake.zig`, subprotocol selection of the mechanism, Sec-WebSocket-Accept checked by the client too), ZWS framing with client masking in the encoder/decoder, ping/pong/close control frames, `ws://host:port/path` listeners and connecters: `test_ws_transport` passes (8 cases incl. heartbeats and CURVE) and `test_bind_ws_fuzzer`/`test_connect_ws_fuzzer` run clean. vsock (`vsock://cid:port`, Linux, `src/net/vsock_address.zig`): `test_pair_vsock` and `test_reqrep_vsock` pass for real in a Docker Desktop VM with vsock loopback (they skip where `/dev/vsock` has no local CID, as on most CI runners). WSS (`wss://`, `-Dwss=true`): Mbed TLS 3.6.8 (Apache-2.0) fetched as a lazy package and compiled into libzmq (`src/io/tls.zig`, threading on for the shared PSA core); the TLS handshake runs under the WebSocket engine before the HTTP upgrade; `ZMQ_WSS_CERT_PEM`/`KEY_PEM` (checked at bind), `TRUST_PEM`, `TRUST_SYSTEM` (the system CA bundle file) and `HOSTNAME` (SNI and name check). `test_wss_transport` passes, and unit tests check that untrusted certificates and wrong hostnames are refused. CI builds the draft matrix with `-Dwss=true`. |
| 5 Security | ✅ done (2026-12-11) | PLAIN: `ZMQ_PLAIN_SERVER`/`USERNAME`/`PASSWORD`, client and server (`src/zmtp/plain_mechanism.zig`) on a shared `CommonHandshake` (libzmq's zap_client_common_handshake_t). CURVE: `ZMQ_CURVE_SERVER`/`PUBLICKEY`/`SECRETKEY`/`SERVERKEY` (binary or Z85), `zmq_curve_keypair`/`zmq_curve_public`, client and server with cookie, vouch and nonce checks, MESSAGE encryption incl. subscriptions in the 3.1 and 3.0 forms, ZAP with the client key and the Stonehouse fallback (`src/zmtp/curve_mechanism.zig`), on Zig's std.crypto (X25519, XSalsa20-Poly1305), no libsodium; `zmq_has("curve")`. Milestone: `test_security_plain`, `test_security_zap` (all 30 cases), `test_security_curve` (15, white-box with libsodium: `-Dlibsodium=true`), `test_sodium` pass, also under TSan. `interop/` gained `plain`, `plain-denied`, `curve` (1 MB echo, ZAP User-Id), `curve-denied`, `curve-xpub-sub` (encrypted subscriptions, no ZAP) and `curve-bad-server-key`, and each side checks `zmq_curve_public` reproduces the other library's keys: 240/240 against libzmq 4.3.5 (a deliberately broken nonce prefix fails 12). `test_bind_curve_fuzzer` and `test_connect_curve_fuzzer` run clean at 32 and 400 cases. pyzmq: 336 pass, its security tests included; czmq: 29/30. |
| 7 Hardening & ecosystem | ✅ done (2026-12-18) | `zig build perf`: libzmq's perf tools against zlibzmq and the reference libzmq, side by side (`perf/compare.sh`; `perf/thr.c` for TCP/IPC throughput, see below). On par or faster than libzmq on macOS (Apple Silicon) and Linux (x86_64), 1.01x-1.45x (below). `zig build zyre` (`downstream/zyre.sh`): czmq and zyre, both with their drafts (zyre's add its private classes' selftests, czmq's the zgossip commands zyre's CURVE gossip sends), against zlibzmq: 7/7 (zre_msg, zyre_peer, zyre_group, zyre_election, zyre_node, zyre, zyre_event; inproc and TCP gossip, UDP beacons, CURVE), stable and draft builds, in CI. `zig build goczmq` (`downstream/goczmq.sh`): czmq against zlibzmq, described to cgo by private pkg-config files, then goczmq's Go tests: 101/104, and 103/106 with drafts (CLIENT/SERVER, RADIO/DISH), in CI. `TestAuthCurveAllowAny` and `TestAuthCurveAllowCertificate` are skipped: they hang with libzmq 4.3.5 as well (macOS, within a few runs), because they send on a client the server rejected, whose pipe only survives if the connection drops before it reads the server's greeting or ERROR (otherwise its session ends on a protocol error, as libzmq's does). `TestProxy` is skipped too: goczmq's `Proxy.Pause()` doesn't wait for zproxy's reply, so a message sent right after it can still be forwarded (46/300 runs fail with libzmq 4.3.5). A draft czmq needs `-DZMQ_BUILD_DRAFT_API`, which it otherwise only gets from a draft libzmq's pkg-config file: without it, it loses SERVER routing ids. Continuous fuzzing with Zig's built-in fuzzer (`src/fuzz_test.zig`, `zig build test --fuzz`): the v1/v2/ZWS decoders (bytes in any chunking, ZMQ_MAXMSGSIZE respected) and encode/decode round trips; each mechanism (NULL, PLAIN and CURVE, client and server) against arbitrary commands, ZAP replies and messages; a real client and server of each mechanism with the fuzzer flipping, cutting or extending commands and messages in transit (untouched, the handshake must complete and messages arrive intact); metadata; the WebSocket upgrade request and response; Z85. Every target also runs once on its seeds in `zig build test`. Fuzz with `-Doptimize=ReleaseSafe`: on x86_64 Zig's own Debug backend leaves out the fuzzer's coverage instrumentation ("pcs_len was zero"). CI fuzzes on every push (`fuzz` job, `--fuzz=20K`: about 150K runs, as the limit is per target) and nightly (`fuzz.yml`, `--fuzz=300K`: about 2.3M runs, roughly an hour), keeping a failing input as an artifact. Clean so far over 390K runs on macOS and 220K on Linux; the only findings were in the harness. Native Zig API (`src/zmq.zig`, the public `zmq` module of the package; `zig fetch --save git+https://github.com/felipecruz/zlibzmq`, then `b.dependency("zlibzmq", ...).module("zmq")`): `Context` (an explicit, thread-safe allocator; `deinit` is `zmq_ctx_term`), `Socket` handles with slice-based send/recv, multipart and allocating receives, typed options (`socket.set(.linger, 0)`, `.subscribe` takes `[]const u8`, `.curve_server` a `bool`; `SocketOption.Type` maps each option to its value type), `Message` (move-only, `clone` shares the payload, metadata properties, routing ids, groups), `Poller`/`poll` over layout-checked `extern` structs (timeouts return an empty result instead of EAGAIN), `proxy`/`proxySteerable`, monitors (event format v2, parsed by `MonitorEvent.recv`), `curve.keyPair`/`publicKey` (Z85) and `z85`. Errors are `zmq.Error`, the engine's error set named after libzmq's errnos. Draft socket types are always available, and both the C ABI and the Zig API call the engine directly. 26 API tests through the API only, 8 of them running the examples in the doc comments (`src/zmq_test.zig`, with `std.testing.allocator` catching leaks, also under TSan); `zig build examples` runs `examples/zig` (hello, pubsub, pipeline, curve) in CI, also under TSan; `zig build docs` generates the reference from the doc comments. A guide: [docs/zig-api.md](docs/zig-api.md). The engine's root module moved from `src/root.zig` to `src/core.zig`: Zig's doc generator files each module's root as `<module>/root.zig` and so showed the engine's root instead of the API's. Checked as a package from a separate project (`zig fetch --save` of the tree, `b.dependency`). |

Conformance: 96 upstream tests pass in stable builds and 117 with `-Ddraft=true` (on Linux with
`-Dlibsodium`; macOS lacks `test_abstract_ipc`) (`build.zig` has the lists), run one at a time because
many bind fixed ports; all also pass under `-Dtsan=true` (except `test_fork`, which TSan can't run, and
`test_hwm_pubsub`, whose blocking case depends on the sender outrunning the receiver, which TSan's
slowdown makes unreliable; both are skipped there).
Linux only: `test_abstract_ipc`, `test_pair_vsock`, `test_reqrep_vsock`.
Draft only: `test_app_meta`, `test_busy_poll`, `test_channel`, `test_client_server`, `test_dgram`,
`test_disconnect_msg`, `test_hello_msg`, `test_hiccup_msg`, `test_msg_init`, `test_peer`,
`test_peer_disconnect`, `test_poller`, `test_pubsub_topics_count`, `test_radio_dish`,
`test_router_notify`, `test_scatter_gather`, `test_thread_safe`,
`test_xpub_manual_last_value`, `test_xsub_verbose`, `test_zmq_ppoll_fd`, `test_zmq_ppoll_signals`.
With `-Dwss=true -Ddraft=true`: also `test_wss_transport`.
Not passing yet: `test_pair_tcp_cap_net_admin` (needs CAP_NET_ADMIN).

Deviations from libzmq worth knowing: XPUB's `rmAll` decrements ZMQ_TOPICS_COUNT, which
libzmq forgets to; recoverable OOM returns ENOMEM in the tries and poller where libzmq aborts; the v2
encoder sets the long-frame flag from the size actually written (libzmq mislabels 255-byte subscriptions);
`ZMQ_TCP_ACCEPT_FILTER` keeps at most 16 filters (options are copied by value); a short PING is ignored
(libzmq reads past its end). PLAIN's ERROR command is sent as libzmq sends it, "^RROR" + reason:
libzmq writes the name as the C literal "\x05ERROR", whose hex escape eats the "E" (0x5E), and its PLAIN
client only accepts that form; our client also accepts the RFC's "\x05ERROR". Stricter than libzmq,
from the post-Phase 5 security review: the CURVE client rejects WELCOME and READY out of order
(libzmq accepts READY before WELCOME, decrypting it with a key it never set), and a connecting
session drops its ZAP pipe when it reconnects, so a late ZAP reply for the old connection can't reach
the new one (libzmq asserts or takes it as the new connection's reply). RADIO/DISH: a group longer
than 14 bytes is reference-counted when a message fans out to several pipes (libzmq's `add_refs`
ignores the group, so each copy frees it); DISH sessions let heartbeat commands through instead of
failing the connection on them; a JOIN/LEAVE with an over-long group is a protocol error, not an
assertion; UDP sets IPV6_MULTICAST_HOPS for IPv6 (libzmq sets the IPv4 TTL option there), drops a
datagram when the socket buffer is full instead of failing the endpoint, and bounds-checks the group
length before copying. DGRAM drops messages sent before it is bound (libzmq fails without setting
errno). Draft options: ZMQ_HELLO_MSG, ZMQ_DISCONNECT_MSG and ZMQ_HICCUP_MSG hold at most 255 bytes and
ZMQ_METADATA at most 1 KiB in all (options are copied by value; libzmq: unbounded), ZMQ_SOCKS_PROXY at most
256 bytes; a pending inproc connection's disconnect message travels to the connecting socket in its
command, where libzmq writes it from the binding thread. WebSocket: the client checks
Sec-WebSocket-Accept (a TODO in libzmq), the handshake head is parsed once complete (up to 8 KiB)
rather than byte by byte, and masked bodies are masked into a copy rather than in place. No interop
run over ws: neither Homebrew's nor Ubuntu's libzmq is built with WebSocket support.

WSS: TLS is Mbed TLS rather than libzmq's GnuTLS; ZMQ_WSS_TRUST_SYSTEM reads the system CA bundle
file (/etc/ssl/certs/ca-certificates.crt and the like, /etc/ssl/cert.pem on macOS) rather than the
OS trust store API; an invalid server certificate or key fails zmq_bind with EINVAL (libzmq asserts);
the WSS options are copied into a socket-owned config, kept until the socket closes. Bare ZWS2.0
(no mechanism, what browsers speak) answers WebSocket pings and close frames too; libzmq pushes them
to the session there, and would encode its pongs through a mechanism it doesn't have. Over WebSocket
with CURVE, subscriptions travel as 0x01/0x00 data inside MESSAGE, as without CURVE: libzmq sends
SUBSCRIBE commands there, which its own WebSocket engine never recognises (its XPUB misses its SUB's
subscriptions over ws+CURVE). `zmq_has` answers "WS"/"WSS" in capitals, as libzmq does. A udp://
bind's ZMQ_LAST_ENDPOINT keeps the scheme (libzmq reports "127.0.0.1:port").

Perf (Phase 7): `zig build perf -Doptimize=ReleaseFast` builds libzmq's own perf tools against
zlibzmq and against the reference libzmq and prints the medians side by side (`perf/compare.sh`).
TCP and IPC throughput use `perf/thr.c` instead of local_thr/remote_thr: remote_thr exits right after
zmq_ctx_term, which only waits until messages left the socket, so on a fast loopback a few percent
are still in flight and lost (93,090 of 100,000 with libzmq on both sides) and local_thr hangs.
Baseline, 2026-12-13, Apple M-series, macOS, median of 3 (zlibzmq ReleaseFast, statically linked;
libzmq 4.3.5 from Homebrew, shared):

| case | libzmq | zlibzmq | ratio |
|---|---:|---:|---:|
| inproc latency 1 B [µs] | 12.62 | 12.49 | 1.01 |
| inproc latency 1 KiB [µs] | 12.87 | 12.37 | 1.04 |
| inproc throughput 64 B [msg/s] | 6.45M | 6.85M | 1.06 |
| inproc throughput 64 KiB [msg/s] | 2.20M | 2.20M | 1.00 |
| tcp latency 1 B [µs] | 39.28 | 38.41 | 1.02 |
| tcp throughput 64 B [msg/s] | 5.13M | 5.39M | 1.05 |
| tcp throughput 64 KiB [msg/s] | 40.1k | 40.3k | 1.01 |
| ipc throughput 64 B [msg/s] | 3.87M | 5.57M | 1.44 |
| proxy throughput 64 B [msg/s] | 3.49M | 4.01M | 1.15 |

(ratio > 1: zlibzmq better.) The Phase 2 gap (200k inproc REQ/REP round trips 2.9 s vs 2.3 s) is
gone.

Linux, AMD Ryzen 9 PRO 6950H (8 cores/16 threads, x86_64), libzmq built from source (Release, drafts,
CURVE), median of 5:

| case | libzmq | zlibzmq | ratio |
|---|---:|---:|---:|
| inproc latency 1 B [µs] | 5.05 | 4.81 | 1.05 |
| inproc latency 1 KiB [µs] | 5.06 | 4.80 | 1.05 |
| inproc throughput 64 B [msg/s] | 4.25M | 4.39M | 1.03 |
| inproc throughput 64 KiB [msg/s] | 1.97M | 2.02M | 1.03 |
| tcp latency 1 B [µs] | 17.69 | 17.29 | 1.02 |
| tcp throughput 64 B [msg/s] | 4.52M | 4.84M | 1.07 |
| tcp throughput 64 KiB [msg/s] | 66.0k | 66.5k | 1.01 |
| ipc throughput 64 B [msg/s] | 4.23M | 4.42M | 1.04 |
| proxy throughput 64 B [msg/s] | 5.16M | 7.49M | 1.45 |

Two fixes got there from 0.92x (inproc 64 B) and 0.94x (ipc 64 B): the message content header
shrunk to libzmq's 40 bytes, and the send path's command throttle reading `rdtsc` on x86 as libzmq
does (`clock.ticks()`; `perf record` had clock_gettime at 4.3% of cycles), with libzmq's
3,000,000-tick window. Docker on the Mac (aarch64 VM) still shows 0.82-0.86x for heap-allocated
inproc messages, which this host does not reproduce; callgrind, strace and the PMU counters here
(same cycles and cache misses, 7% fewer instructions) found nothing on our side.

Notes:
- Zig 0.17 removed `@typeInfo(..).decls` (use `std.meta.declarations`), `**` array repetition
  (use `@splat`), `Allocator.dupeZ` (use `dupeSentinel`), and most of `std.posix`; OS calls go
  through `src/os/system.h` translated into the `sys` module.
- Linux: cross-compiles cleanly (`-Dtarget=x86_64-linux-gnu`) and runs in CI (ubuntu-latest), as does
  the ThreadSanitizer job.
