/* SPDX-License-Identifier: MPL-2.0 */
/* Seed corpus generator for the upstream libzmq fuzz tests.
 *
 *   corpus <out-dir> <cases> <seed> <shard-size>
 *
 * Upstream's test_*_fuzzer.cpp, built without a fuzzing engine, replay every
 * file under tests/libzmq-fuzz-corpora/<test>_seed_corpus (relative to the
 * working directory) through LLVMFuzzerTestOneInput. Those corpora live in a
 * separate repository, so `zig build fuzz` generates its own here: a set of
 * handcrafted, well-formed inputs per target followed by seeded random
 * mutations of them, up to <cases> files per target. The same seed always
 * produces the same corpus.
 *
 * The network fuzzers sleep 0.5 s per input and upstream's test watchdog
 * kills a test after 60 s, so the corpus is split into shards of at most
 * <shard-size> inputs per target: <out-dir>/shard-<n>/tests/... Each shard
 * is replayed by a separate process.
 */

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#define MAX_INPUT 4096

typedef struct
{
    unsigned char data[MAX_INPUT];
    size_t size;
} input_t;

static uint64_t rng_state;

static uint64_t rng (void)
{
    /* xorshift64* */
    rng_state ^= rng_state >> 12;
    rng_state ^= rng_state << 25;
    rng_state ^= rng_state >> 27;
    return rng_state * 2685821657736338717ULL;
}

static size_t below (size_t n)
{
    return n ? (size_t) (rng () % n) : 0;
}

static void put (input_t *in, const void *data, size_t size)
{
    if (in->size + size > MAX_INPUT)
        size = MAX_INPUT - in->size;
    memcpy (in->data + in->size, data, size);
    in->size += size;
}

static void put_byte (input_t *in, unsigned char byte)
{
    put (in, &byte, 1);
}

static void put_str (input_t *in, const char *str)
{
    put (in, str, strlen (str));
}

static void put_be (input_t *in, uint64_t value, int bytes)
{
    while (bytes-- > 0)
        put_byte (in, (unsigned char) (value >> (bytes * 8)));
}

/* ------------------------------------------------------------------ */
/* ZMTP building blocks                                                 */

/* 64-byte ZMTP 3.x greeting. */
static void greeting3 (input_t *in, int minor, const char *mechanism, int as_server)
{
    unsigned char g[64] = {0xff, 0, 0, 0, 0, 0, 0, 0, 1, 0x7f, 3, 0};
    g[11] = (unsigned char) minor;
    memcpy (g + 12, mechanism, strlen (mechanism));
    g[32] = (unsigned char) as_server;
    put (in, g, sizeof g);
}

/* ZMTP 3.x frame: flags bit 0 MORE, bit 1 LONG, bit 2 COMMAND. */
static void frame3 (input_t *in, int flags, const void *body, size_t size, int force_long)
{
    if (size > 255 || force_long) {
        put_byte (in, (unsigned char) (flags | 0x02));
        put_be (in, size, 8);
    } else {
        put_byte (in, (unsigned char) flags);
        put_byte (in, (unsigned char) size);
    }
    put (in, body, size);
}

static void property (input_t *body, const char *name, const char *value)
{
    put_byte (body, (unsigned char) strlen (name));
    put_str (body, name);
    put_be (body, strlen (value), 4);
    put_str (body, value);
}

static void command (input_t *in, const char *name, const input_t *data)
{
    input_t body = {{0}, 0};
    put_byte (&body, (unsigned char) strlen (name));
    put_str (&body, name);
    if (data)
        put (&body, data->data, data->size);
    frame3 (in, 0x04, body.data, body.size, 0);
}

static void ready (input_t *in, const char *socket_type, const char *routing_id)
{
    input_t props = {{0}, 0};
    property (&props, "Socket-Type", socket_type);
    if (routing_id)
        property (&props, "Identity", routing_id);
    command (in, "READY", &props);
}

/* ------------------------------------------------------------------ */
/* Targets                                                              */

/* NULL-mechanism streams. `peer` is the socket type the fuzz input claims
 * to be: SUB toward test_bind_null_fuzzer's PUB, PUB toward
 * test_connect_null_fuzzer's SUB. Subscriptions are only meaningful from a
 * subscriber, data messages only from a publisher, but both kinds go both
 * ways to exercise the error paths. */
static size_t seeds_null (input_t *out, const char *peer, int peer_v2_type)
{
    size_t n = 0;
    input_t *in;

    /* ZMTP 3.1: READY, SUBSCRIBE command, messages of growing size. */
    in = &out[n++];
    greeting3 (in, 1, "NULL", 0);
    ready (in, peer, NULL);
    {
        input_t topic = {{0}, 0};
        command (in, "SUBSCRIBE", &topic);
    }
    frame3 (in, 0, "HELLO", 5, 0);
    frame3 (in, 1, "multi", 5, 0);
    frame3 (in, 0, "part", 4, 0);
    {
        static unsigned char big[300];
        memset (big, 'x', sizeof big);
        frame3 (in, 0, big, sizeof big, 0);
    }

    /* ZMTP 3.0: subscriptions as messages, routing id, long frame flag on a
     * short body. */
    in = &out[n++];
    greeting3 (in, 0, "NULL", 1);
    ready (in, peer, "fuzz-id");
    frame3 (in, 0, "\x01", 1, 0);
    frame3 (in, 0, "\x01topic", 6, 1);
    frame3 (in, 0, "\x00topic", 6, 0);
    frame3 (in, 0, "data", 4, 0);

    /* Heartbeats and an ERROR, CANCEL and an unknown command. */
    in = &out[n++];
    greeting3 (in, 1, "NULL", 0);
    ready (in, peer, NULL);
    {
        input_t ping = {{0}, 0};
        put_be (&ping, 10, 2);
        put_str (&ping, "ctx");
        command (in, "PING", &ping);
        input_t pong = {{0}, 0};
        put_str (&pong, "ctx");
        command (in, "PONG", &pong);
        input_t topic = {{0}, 0};
        put_str (&topic, "t");
        command (in, "SUBSCRIBE", &topic);
        command (in, "CANCEL", &topic);
        command (in, "BOGUS", NULL);
        input_t reason = {{0}, 0};
        put_byte (&reason, 5);
        put_str (&reason, "fatal");
        command (in, "ERROR", &reason);
    }

    /* Malformed READY: truncated property, empty name, oversized value
     * length, duplicate properties, missing Socket-Type. */
    in = &out[n++];
    greeting3 (in, 1, "NULL", 0);
    {
        input_t props = {{0}, 0};
        put_byte (&props, 0);
        put_be (&props, 0, 4);
        property (&props, "Socket-Type", peer);
        property (&props, "Socket-Type", "ROUTER");
        put_byte (&props, 4);
        put_str (&props, "Name");
        put_be (&props, 0xffffffffu, 4);
        command (in, "READY", &props);
    }
    in = &out[n++];
    greeting3 (in, 1, "NULL", 0);
    command (in, "READY", NULL);
    frame3 (in, 0, "x", 1, 0);

    /* Wrong mechanism, unknown mechanism, wrong major version. */
    in = &out[n++];
    greeting3 (in, 1, "PLAIN", 0);
    {
        input_t hello = {{0}, 0};
        put_byte (&hello, 4);
        put_str (&hello, "user");
        put_byte (&hello, 4);
        put_str (&hello, "pass");
        command (in, "HELLO", &hello);
    }
    in = &out[n++];
    greeting3 (in, 1, "XYZZY", 0);
    in = &out[n++];
    greeting3 (in, 1, "NULL", 0);
    in->data[10] = 4;
    ready (in, peer, NULL);

    /* A frame announcing a huge size (8-byte length) with little data. */
    in = &out[n++];
    greeting3 (in, 1, "NULL", 0);
    ready (in, peer, NULL);
    put_byte (in, 0x02);
    put_be (in, 0x7fffffffffffffffULL, 8);
    put_str (in, "short");

    /* ZMTP 2.0: 12-byte greeting, then length-prefixed frames. Padded to
     * 64 bytes so the fuzzer sends the whole handshake first. */
    in = &out[n++];
    put (in, "\xff\0\0\0\0\0\0\0\x01\x7f", 10);
    put_byte (in, 0x01); /* revision */
    put_byte (in, (unsigned char) peer_v2_type);
    put_byte (in, 0); /* identity frame: flags, size */
    put_byte (in, 0);
    put_byte (in, 0);
    put_byte (in, 2);
    put_str (in, "\x01t");
    put_byte (in, 0);
    put_byte (in, 5);
    put_str (in, "HELLO");

    /* ZMTP 1.0: no signature; first byte is a short frame size. */
    in = &out[n++];
    put_byte (in, 1); /* identity: size 1 (flags only) */
    put_byte (in, 0);
    put_byte (in, 6);
    put_byte (in, 0);
    put_str (in, "HELLO");
    put_byte (in, 0xff); /* long size follows */
    put_be (in, 3, 8);
    put_byte (in, 0);
    put_str (in, "ab");

    return n;
}

/* Raw bytes for STREAM sockets: anything goes. */
static size_t seeds_stream (input_t *out)
{
    size_t n = 0;
    put_str (&out[n++], "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
    greeting3 (&out[n], 1, "NULL", 0);
    ready (&out[n++], "DEALER", NULL);
    for (int i = 0; i < 70; i++)
        put_byte (&out[n], (unsigned char) i);
    n++;
    return n;
}

/* ------------------------------------------------------------------ */
/* ZWS 2.0 (WebSocket)                                                  */

/* One final WebSocket frame. `flags` >= 0 makes a binary frame whose
 * payload starts with that ZWS flags byte; otherwise a control frame
 * (`opcode`). Clients mask their frames. */
static void ws_frame (input_t *in,
                      int opcode,
                      int flags,
                      const void *payload,
                      size_t size,
                      int masked)
{
    const unsigned char mask[4] = {0x12, 0x34, 0x56, 0x78};
    const size_t total = size + (flags >= 0 ? 1 : 0);
    put_byte (in, (unsigned char) (0x80 | opcode));
    const unsigned char m = masked ? 0x80 : 0;
    if (total <= 125)
        put_byte (in, (unsigned char) (m | total));
    else if (total <= 0xffff) {
        put_byte (in, m | 126);
        put_be (in, total, 2);
    } else {
        put_byte (in, m | 127);
        put_be (in, total, 8);
    }
    if (masked)
        put (in, mask, 4);
    size_t i = 0;
    if (flags >= 0)
        put_byte (in, (unsigned char) flags ^ (masked ? mask[i++] : 0));
    for (size_t j = 0; j < size; j++, i++)
        put_byte (in, ((const unsigned char *) payload)[j]
                        ^ (masked ? mask[i % 4] : 0));
}

/* Pads an HTTP head to exactly `size` bytes (the fuzzers send the
 * handshake as one fixed-size chunk) with a filler header. */
static void http_head (input_t *in, const char *lines, size_t size)
{
    const size_t used = strlen (lines) + strlen ("X-Pad: \r\n\r\n");
    put_str (in, lines);
    put_str (in, "X-Pad: ");
    for (size_t i = used; i < size; i++)
        put_byte (in, 'a');
    put_str (in, "\r\n\r\n");
}

/* `bind`: for test_bind_ws_fuzzer (we are the client: a 192-byte upgrade
 * request, masked frames, toward a DEALER); otherwise for
 * test_connect_ws_fuzzer (we are the server: a 166-byte 101 response,
 * then a 29-byte READY, toward a PULL). Our client checks
 * Sec-WebSocket-Accept, which can't match its random key, so the connect
 * inputs mostly exercise the handshake rejection. */
static size_t seeds_ws (input_t *out, int bind)
{
    size_t n = 0;
    const int masked = bind;
    input_t ready_body = {{0}, 0};
    put_byte (&ready_body, 5);
    put_str (&ready_body, "READY");
    property (&ready_body, "Socket-Type", bind ? "DEALER" : "PUSH");

    for (int variant = 0; variant < 4; variant++) {
        input_t *in = &out[n++];
        if (bind)
            http_head (in,
                       "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                       "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                       "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                       "Sec-WebSocket-Protocol: ZWS2.0/NULL\r\n"
                       "Sec-WebSocket-Version: 13\r\n",
                       192);
        else
            http_head (in,
                       "HTTP/1.1 101 Switching Protocols\r\n"
                       "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                       "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"
                       "Sec-WebSocket-Protocol: ZWS2.0/NULL\r\n",
                       166);
        ws_frame (in, 2, 2, ready_body.data, ready_body.size, masked);
        switch (variant) {
            case 0: /* messages, multipart, a large one */
                ws_frame (in, 2, 0, "abc", 3, masked);
                ws_frame (in, 2, 1, "part", 4, masked);
                ws_frame (in, 2, 0, "end", 3, masked);
                {
                    unsigned char big[300];
                    memset (big, 'x', sizeof big);
                    ws_frame (in, 2, 0, big, sizeof big, masked);
                }
                break;
            case 1: /* ping, pong, close */
                ws_frame (in, 9, -1, "", 0, masked);
                ws_frame (in, 10, -1, "", 0, masked);
                ws_frame (in, 8, -1, "\x03\xe8", 2, masked);
                break;
            case 2: /* the other side's masking, an empty binary frame */
                ws_frame (in, 2, 0, "abc", 3, !masked);
                put_byte (in, 0x82);
                put_byte (in, masked ? 0x80 : 0);
                break;
            default: /* a fragment, a text frame, a huge length */
                put_byte (in, 0x02);
                put_byte (in, 0x01);
                put_byte (in, 0x00);
                ws_frame (in, 1, -1, "text", 4, masked);
                put_byte (in, 0x82);
                put_byte (in, (masked ? 0x80 : 0) | 127);
                put_be (in, 0x7fffffffffffffffULL, 8);
                break;
        }
    }
    return n;
}

static size_t seeds_endpoints (input_t *out)
{
    static const char *const endpoints[] = {
      "tcp://127.0.0.1:*",
      "tcp://127.0.0.1:0",
      "tcp://*:*",
      "tcp://[::1]:*",
      "tcp://[::ffff:127.0.0.1]:*",
      "tcp://127.0.0.1:65536",
      "tcp://127.0.0.1:-1",
      "tcp://127.0.0.1:",
      "tcp://:5555",
      "tcp://",
      "tcp://256.256.256.256:1",
      "tcp://127.0.0.1;127.0.0.1:*",
      "tcp://lo0:*",
      "tcp://eth0:*",
      "tcp://[::1:*",
      "tcp://[]:1",
      "tcp://localhost:*",
      "ipc://*",
      "ipc://",
      "ipc://@abstract",
      "ipc://zlibzmq-fuzz-socket",
      "inproc://fuzz",
      "inproc://",
      "udp://127.0.0.1:*",
      "pgm://eth0;239.192.1.1:5555",
      "ws://127.0.0.1:*/path",
      "tipc://<1,2>",
      "nope://x",
      "tcp:/127.0.0.1:1",
      "://",
      "",
    };
    size_t n = 0;
    for (size_t i = 0; i < sizeof endpoints / sizeof endpoints[0]; i++)
        put_str (&out[n++], endpoints[i]);
    /* A path longer than sun_path. */
    put_str (&out[n], "ipc://");
    for (int i = 0; i < 200; i++)
        put_byte (&out[n], 'a');
    n++;
    return n;
}

static size_t seeds_options (input_t *out)
{
    size_t n = 0;
    const int32_t ints[] = {0, 1, -1, 2, 1000, 0x7fffffff, (int32_t) 0x80000000};
    for (size_t i = 0; i < sizeof ints / sizeof ints[0]; i++)
        put (&out[n++], &ints[i], sizeof ints[i]);
    const int64_t longs[] = {0, -1, 1 << 20, INT64_MAX};
    for (size_t i = 0; i < sizeof longs / sizeof longs[0]; i++)
        put (&out[n++], &longs[i], sizeof longs[i]);
    put_str (&out[n++], "Yne@$w-vo<fVvi]a<NY6T1ed:M$fCG*[IaLV{hID");
    for (int i = 0; i < 32; i++)
        put_byte (&out[n], (unsigned char) (i * 7));
    n++;
    put_str (&out[n++], "lo0");
    for (int i = 0; i < 300; i++)
        put_byte (&out[n], (unsigned char) 'x');
    n++;
    return n;
}

static size_t seeds_z85 (input_t *out)
{
    size_t n = 0;
    put_str (&out[n++], "HelloWorld");
    put_str (&out[n++], "Yne@$w-vo<fVvi]a<NY6T1ed:M$fCG*[IaLV{hID");
    put_str (&out[n++], "#####");
    put_str (&out[n++], "%nSc0");
    put_str (&out[n++], "     \x7f\x80\xff\x01\x02");
    return n;
}

/* ------------------------------------------------------------------ */
/* Mutation and output                                                  */

/* Mutates past the first `keep` bytes (a greeting or handshake head). */
static void mutate (input_t *in, size_t keep)
{
    static const unsigned char interesting[] = {0x00, 0x01, 0x02, 0x04,
                                                0x7f, 0x80, 0xfe, 0xff};
    const size_t floor = keep && in->size > keep ? keep : 0;
    const int rounds = 1 + (int) below (6);
    for (int r = 0; r < rounds; r++) {
        const size_t span = in->size - floor;
        switch (below (7)) {
            case 0: /* flip a bit */
                if (span)
                    in->data[floor + below (span)] ^=
                      (unsigned char) (1u << below (8));
                break;
            case 1: /* interesting byte */
                if (span)
                    in->data[floor + below (span)] =
                      interesting[below (sizeof interesting)];
                break;
            case 2: /* random byte */
                if (span)
                    in->data[floor + below (span)] = (unsigned char) rng ();
                break;
            case 3: /* truncate */
                if (span)
                    in->size = floor + below (span);
                break;
            case 4: /* insert random bytes */
            {
                const size_t count = 1 + below (16);
                const size_t at = floor + below (span + 1);
                if (in->size + count > MAX_INPUT)
                    break;
                memmove (in->data + at + count, in->data + at, in->size - at);
                for (size_t i = 0; i < count; i++)
                    in->data[at + i] = (unsigned char) rng ();
                in->size += count;
                break;
            }
            case 5: /* duplicate a chunk at the end */
            {
                if (!span)
                    break;
                const size_t at = floor + below (span);
                size_t count = 1 + below (in->size - at);
                if (in->size + count > MAX_INPUT)
                    count = MAX_INPUT - in->size;
                memmove (in->data + in->size, in->data + at, count);
                in->size += count;
                break;
            }
            case 6: /* append a random-length frame header */
            {
                unsigned char header[9] = {(unsigned char) below (8)};
                const size_t len = (header[0] & 0x02) ? 9 : 2;
                for (size_t i = 1; i < len; i++)
                    header[i] = (unsigned char) rng ();
                if (in->size + len <= MAX_INPUT) {
                    memcpy (in->data + in->size, header, len);
                    in->size += len;
                }
                break;
            }
        }
    }
}

static void make_dir (const char *path)
{
    if (mkdir (path, 0755) == -1 && errno != EEXIST) {
        perror (path);
        exit (1);
    }
}

static void make_shard_dirs (const char *root, size_t shard)
{
    char path[1024];
    snprintf (path, sizeof path, "%s/shard-%zu", root, shard);
    make_dir (path);
    snprintf (path, sizeof path, "%s/shard-%zu/tests", root, shard);
    make_dir (path);
    snprintf (path, sizeof path, "%s/shard-%zu/tests/libzmq-fuzz-corpora",
              root, shard);
    make_dir (path);
}

/* CURVE streams. Valid boxes can't be built ahead of time (both sides
 * make fresh short-term keys), so these reach the size, version and
 * ordering checks and the decryption failures. `toward_server`: input for
 * test_bind_curve_fuzzer (we play the client: HELLO, INITIATE); otherwise
 * for test_connect_curve_fuzzer (we play the server: WELCOME, READY). */
static void curve_command (input_t *in,
                           const char *name,
                           size_t size,
                           const char *version)
{
    input_t body = {{0}, 0};
    put_byte (&body, (unsigned char) strlen (name));
    put_str (&body, name);
    if (version)
        put (&body, version, 2);
    while (body.size < size)
        put_byte (&body, (unsigned char) below (256));
    frame3 (in, 0x04, body.data, size, 0);
}

static size_t seeds_curve (input_t *out, int toward_server)
{
    size_t n = 0;
    input_t *in;
    if (toward_server) {
        /* HELLO is 200 bytes: version 1.0, padding, C', nonce, box. */
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 0);
        curve_command (in, "HELLO", 200, "\1\0");
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 0);
        curve_command (in, "HELLO", 200, "\2\0");
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 0);
        curve_command (in, "HELLO", 120, "\1\0");
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 0);
        curve_command (in, "HELLO", 255, "\1\0");
        /* INITIATE before WELCOME, or after an unopenable HELLO. */
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 0);
        curve_command (in, "INITIATE", 257, NULL);
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 0);
        curve_command (in, "HELLO", 200, "\1\0");
        curve_command (in, "INITIATE", 300, NULL);
        curve_command (in, "MESSAGE", 40, NULL);
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 0);
        curve_command (in, "MESSAGE", 33, NULL);
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 1); /* both claim to be the server */
        curve_command (in, "HELLO", 200, "\1\0");
    } else {
        /* WELCOME is 168 bytes; READY at least 30. */
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 1);
        curve_command (in, "WELCOME", 168, NULL);
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 1);
        curve_command (in, "WELCOME", 100, NULL);
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 1);
        curve_command (in, "WELCOME", 168, NULL);
        curve_command (in, "READY", 70, NULL);
        curve_command (in, "MESSAGE", 40, NULL);
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 1);
        curve_command (in, "READY", 29, NULL);
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 1);
        command (in, "ERROR", NULL);
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 1);
        frame3 (in, 0x04, "\x05ERROR\x03" "400", 10, 0);
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 1);
        frame3 (in, 0x04, "\x05ERROR\x7f" "400", 10, 0);
        in = &out[n++];
        greeting3 (in, 1, "CURVE", 1);
        curve_command (in, "HELLO", 200, "\1\0");
    }
    /* Mechanism mismatch and a ZMTP 3.0 peer. */
    in = &out[n++];
    greeting3 (in, 1, "NULL", !toward_server);
    ready (in, "DEALER", NULL);
    in = &out[n++];
    greeting3 (in, 0, "CURVE", !toward_server);
    curve_command (in, toward_server ? "HELLO" : "WELCOME",
                   toward_server ? 200 : 168, toward_server ? "\1\0" : NULL);
    return n;
}

/* Writes cases * scale inputs for target, shard_size * scale per shard, so
 * every target has the same number of shards. Fast targets get a larger
 * scale. */
static void write_corpus (const char *root,
                          const char *target,
                          const input_t *seeds,
                          size_t nseeds,
                          size_t cases,
                          size_t shard_size,
                          size_t scale,
                          size_t keep)
{
    for (size_t i = 0; i < cases * scale; i++) {
        const size_t shard = i / (shard_size * scale);
        char path[1100];
        snprintf (path, sizeof path,
                  "%s/shard-%zu/tests/libzmq-fuzz-corpora/%s_seed_corpus",
                  root, shard, target);
        if (i % (shard_size * scale) == 0)
            make_dir (path);
        input_t in;
        memcpy (&in, &seeds[i % nseeds], sizeof in);
        if (i >= nseeds)
            mutate (&in, keep && (rng () & 1) ? keep : 0);
        if (in.size == 0)
            in.data[in.size++] = 0; /* empty files are skipped */
        const size_t len = strlen (path);
        snprintf (path + len, sizeof path - len, "/%04zu", i);
        FILE *f = fopen (path, "wb");
        if (!f || fwrite (in.data, 1, in.size, f) != in.size || fclose (f)) {
            perror (path);
            exit (1);
        }
    }
}

int main (int argc, char *argv[])
{
    if (argc != 5) {
        fprintf (stderr, "usage: %s <out-dir> <cases> <seed> <shard-size>\n",
                 argv[0]);
        return 2;
    }
    const char *root = argv[1];
    const size_t cases = strtoul (argv[2], NULL, 10);
    rng_state = strtoull (argv[3], NULL, 10) * 0x9e3779b97f4a7c15ULL + 1;
    const size_t shard_size = strtoul (argv[4], NULL, 10);
    if (cases == 0 || shard_size == 0) {
        fprintf (stderr, "cases and shard-size must be positive\n");
        return 2;
    }

    make_dir (root);
    for (size_t shard = 0; shard * shard_size < cases; shard++)
        make_shard_dirs (root, shard);

    static input_t seeds[64];
    size_t n;

    memset (seeds, 0, sizeof seeds);
    n = seeds_null (seeds, "SUB", 2);
    write_corpus (root, "test_bind_null_fuzzer", seeds, n, cases, shard_size, 1, 64);
    /* test_connect_stream_fuzzer reads this corpus too. */
    memset (seeds, 0, sizeof seeds);
    n = seeds_null (seeds, "PUB", 1);
    write_corpus (root, "test_connect_null_fuzzer", seeds, n, cases, shard_size, 1, 64);
    memset (seeds, 0, sizeof seeds);
    n = seeds_curve (seeds, 1);
    write_corpus (root, "test_bind_curve_fuzzer", seeds, n, cases, shard_size, 1, 64);
    memset (seeds, 0, sizeof seeds);
    n = seeds_curve (seeds, 0);
    write_corpus (root, "test_connect_curve_fuzzer", seeds, n, cases, shard_size, 1, 64);
    memset (seeds, 0, sizeof seeds);
    n = seeds_stream (seeds);
    write_corpus (root, "test_bind_stream_fuzzer", seeds, n, cases, shard_size, 1, 0);
    memset (seeds, 0, sizeof seeds);
    n = seeds_endpoints (seeds);
    write_corpus (root, "test_bind_fuzzer", seeds, n, cases, shard_size, 2, 0);
    write_corpus (root, "test_connect_fuzzer", seeds, n, cases, shard_size, 2, 0);
    memset (seeds, 0, sizeof seeds);
    n = seeds_options (seeds);
    write_corpus (root, "test_socket_options_fuzzer", seeds, n, cases, shard_size, 2, 0);
    memset (seeds, 0, sizeof seeds);
    n = seeds_z85 (seeds);
    write_corpus (root, "test_z85_decode_fuzzer", seeds, n, cases, shard_size, 4, 0);
    memset (seeds, 0, sizeof seeds);
    n = seeds_ws (seeds, 1);
    write_corpus (root, "test_bind_ws_fuzzer", seeds, n, cases, shard_size, 1, 192);
    memset (seeds, 0, sizeof seeds);
    n = seeds_ws (seeds, 0);
    write_corpus (root, "test_connect_ws_fuzzer", seeds, n, cases, shard_size, 1, 166);
    return 0;
}
