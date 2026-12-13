/* SPDX-License-Identifier: MPL-2.0 */
/* Wire interop between two libzmq implementations.
 *
 *   interop <peer-exe> [scenario-filter]
 *   interop --side <scenario> <A|B> <bind|connect> <endpoint>
 *   interop --whoami
 *
 * `zig build interop` compiles this file twice, once against zlibzmq and
 * once against the reference C libzmq, and runs the zlibzmq build with the
 * other as <peer-exe>. For every transport, scenario (socket pair), socket
 * role and bind direction the driver starts two `--side` processes, one of
 * each implementation, and checks that both exit 0. The binding side prints
 * its resolved endpoint (ZMQ_LAST_ENDPOINT) on stdout so the driver can pass
 * it to the connecting side.
 *
 * Only the public API is used. Every side checks payloads byte by byte, the
 * frame boundaries and MORE flags, and the Socket-Type property the peer
 * announced in its ZMTP handshake.
 *
 * Transports: tcp, ipc and tcp6, plus ws and wss when both libraries have
 * them (zmq_has "WS"/"WSS"; wss uses the self-signed localhost certificate
 * below), and udp for the RADIO/DISH and DGRAM scenarios. UDP has no
 * connection, so the driver picks free ports itself.
 */

#define _GNU_SOURCE
#include <zmq.h>

#include <dlfcn.h>
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <spawn.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <netinet/in.h>
#include <time.h>
#include <unistd.h>

#ifndef INTEROP_IMPL
#error "build with -DINTEROP_IMPL=\"<implementation name>\""
#endif

/* Draft socket types; a stable zmq.h leaves them out. libzmq 4.3 creates
 * them in every build, but only a draft build accepts them in the ZMTP
 * handshake, so their scenarios need draft builds on both sides. */
#ifndef ZMQ_SERVER
#define ZMQ_SERVER 12
#define ZMQ_CLIENT 13
#define ZMQ_RADIO 14
#define ZMQ_DISH 15
#define ZMQ_GATHER 16
#define ZMQ_SCATTER 17
#define ZMQ_DGRAM 18
#define ZMQ_PEER 19
#define ZMQ_CHANNEL 20
#endif
#ifndef ZMQ_WSS_KEY_PEM
#define ZMQ_WSS_KEY_PEM 103
#define ZMQ_WSS_CERT_PEM 104
#define ZMQ_WSS_TRUST_PEM 105
#define ZMQ_WSS_HOSTNAME 106
#endif

/* A self-signed P-256 certificate for localhost (and 127.0.0.1), valid
 * until 2126, and its key, for the wss transport. */
static const char wss_cert[] =
  "-----BEGIN CERTIFICATE-----\n"
  "MIIBezCCASCgAwIBAgIUOmEplmT7SA0hepP5GuJwbttdEEQwCgYIKoZIzj0EAwIw\n"
  "FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIxMzAxMDY0MVoYDzIxMjYxMTE5\n"
  "MDEwNjQxWjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO\n"
  "PQMBBwNCAAR6/Cpn/RrROWsPDo8BZKpEtw9JHmqoOPWtr3vgJMtpdlVowfQRcUfJ\n"
  "+orl0jfmShb9N5d9iGrqrqZq2h7bLVHho04wTDAdBgNVHQ4EFgQUWUjWewdNBQ2f\n"
  "YPAq79r9KyxMbmUwDwYDVR0TAQH/BAUwAwEB/zAaBgNVHREEEzARgglsb2NhbGhv\n"
  "c3SHBH8AAAEwCgYIKoZIzj0EAwIDSQAwRgIhAKuuAQbkU3b5xj4MOG8hd0/t1Sij\n"
  "HgvIwa2QTmZpQEGBAiEAo0RcjnrMM5pSgRGIYT1rHKhzpnXMgsAPuwhXbnYicS4=\n"
  "-----END CERTIFICATE-----\n";
static const char wss_key[] =
  "-----BEGIN PRIVATE KEY-----\n"
  "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQghIu6CE1/HJSu48Ix\n"
  "sWFr/WA+aa+o4FlnYyt92CZ3UU2hRANCAAR6/Cpn/RrROWsPDo8BZKpEtw9JHmqo\n"
  "OPWtr3vgJMtpdlVowfQRcUfJ+orl0jfmShb9N5d9iGrqrqZq2h7bLVHh\n"
  "-----END PRIVATE KEY-----\n";

/* Draft functions, looked up at run time: a stable libzmq build does not
 * export them. Their presence also tells a draft build, which the draft
 * socket type scenarios need (they are skipped otherwise). */
typedef int (*msg_set_routing_id_fn) (zmq_msg_t *, uint32_t);
typedef uint32_t (*msg_routing_id_fn) (zmq_msg_t *);
typedef uint32_t (*connect_peer_fn) (void *, const char *);
typedef int (*join_fn) (void *, const char *);
typedef int (*msg_set_group_fn) (zmq_msg_t *, const char *);
typedef const char *(*msg_group_fn) (zmq_msg_t *);
static const char *const draft_functions[] = {
  "zmq_msg_set_routing_id", "zmq_msg_routing_id", "zmq_connect_peer",
  "zmq_join", "zmq_msg_set_group", "zmq_msg_group"};

static void *draft_function (const char *name)
{
    return dlsym (RTLD_DEFAULT, name);
}

extern char **environ;

/* ------------------------------------------------------------------ */
/* Side process: failure reporting and helpers                         */

static const char *g_scenario = "?";
static char g_role = '?';

static void die (const char *fmt, ...)
{
    va_list ap;
    fprintf (stderr, "[%s %s %c] ", INTEROP_IMPL, g_scenario, g_role);
    va_start (ap, fmt);
    vfprintf (stderr, fmt, ap);
    va_end (ap);
    fprintf (stderr, " (errno %d: %s)\n", zmq_errno (),
             zmq_strerror (zmq_errno ()));
    exit (1);
}

static void msleep (int ms)
{
    struct timespec ts = {ms / 1000, (long) (ms % 1000) * 1000000L};
    while (nanosleep (&ts, &ts) == -1 && errno == EINTR)
        ;
}

static int64_t now_ms (void)
{
    struct timespec ts;
    clock_gettime (CLOCK_MONOTONIC, &ts);
    return (int64_t) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void set_int (void *s, int option, int value)
{
    if (zmq_setsockopt (s, option, &value, sizeof value) == -1)
        die ("setsockopt %d", option);
}

/* Frame sizes that hit the interesting encoder/decoder paths: empty, the
 * one-byte/eight-byte size boundary at 255/256, the 8 KiB batch and
 * receive buffers, and a large zero-copy frame. */
static const size_t sizes[] = {0,    1,    7,    254,   255,  256,
                               8191, 8192, 8193, 65536, 1000003};
#define NSIZES (sizeof sizes / sizeof sizes[0])

static unsigned char pattern (size_t i, unsigned seed)
{
    return (unsigned char) (i * 31 + seed * 7 + (i >> 8));
}

static void send_frame (void *s, const void *data, size_t size, int flags)
{
    if (zmq_send (s, data, size, flags) != (int) size)
        die ("send %zu bytes", size);
}

static void send_str (void *s, const char *str, int flags)
{
    send_frame (s, str, strlen (str), flags);
}

static void send_payload (void *s, size_t size, unsigned seed, int flags)
{
    zmq_msg_t msg;
    if (zmq_msg_init_size (&msg, size) == -1)
        die ("msg_init_size");
    unsigned char *data = (unsigned char *) zmq_msg_data (&msg);
    for (size_t i = 0; i < size; i++)
        data[i] = pattern (i, seed);
    if (zmq_msg_send (&msg, s, flags) != (int) size)
        die ("send payload %zu", size);
}

/* Receives one frame, checks the MORE flag and (when peer_type is given)
 * the Socket-Type the peer announced. The caller closes the message. */
static void recv_frame (void *s, zmq_msg_t *msg, int more, const char *peer_type)
{
    zmq_msg_init (msg);
    if (zmq_msg_recv (msg, s, 0) == -1)
        die ("recv");
    if (zmq_msg_more (msg) != more)
        die ("frame of %zu bytes has MORE=%d, expected %d",
             zmq_msg_size (msg), zmq_msg_more (msg), more);
    if (peer_type) {
        const char *type = zmq_msg_gets (msg, "Socket-Type");
        if (!type || strcmp (type, peer_type) != 0)
            die ("peer Socket-Type is %s, expected %s", type ? type : "(none)",
                 peer_type);
    }
}

static void expect_frame (void *s,
                          const void *data,
                          size_t size,
                          int more,
                          const char *peer_type)
{
    zmq_msg_t msg;
    recv_frame (s, &msg, more, peer_type);
    if (zmq_msg_size (&msg) != size
        || (size && memcmp (zmq_msg_data (&msg), data, size) != 0))
        die ("unexpected frame of %zu bytes (expected %zu)",
             zmq_msg_size (&msg), size);
    zmq_msg_close (&msg);
}

static void expect_str (void *s, const char *str, int more, const char *peer_type)
{
    expect_frame (s, str, strlen (str), more, peer_type);
}

static void expect_payload (
  void *s, size_t size, unsigned seed, int more, const char *peer_type)
{
    zmq_msg_t msg;
    recv_frame (s, &msg, more, peer_type);
    if (zmq_msg_size (&msg) != size)
        die ("payload of %zu bytes, expected %zu", zmq_msg_size (&msg), size);
    const unsigned char *data = (const unsigned char *) zmq_msg_data (&msg);
    for (size_t i = 0; i < size; i++)
        if (data[i] != pattern (i, seed))
            die ("payload of %zu bytes differs at offset %zu", size, i);
    zmq_msg_close (&msg);
}

/* Receives a frame and sends it straight back with the same MORE flag. */
static int echo_frame (void *from, void *to, const char *peer_type)
{
    zmq_msg_t msg;
    zmq_msg_init (&msg);
    if (zmq_msg_recv (&msg, from, 0) == -1)
        die ("recv for echo");
    if (peer_type) {
        const char *type = zmq_msg_gets (&msg, "Socket-Type");
        if (!type || strcmp (type, peer_type) != 0)
            die ("peer Socket-Type is %s, expected %s", type ? type : "(none)",
                 peer_type);
    }
    const int more = zmq_msg_more (&msg);
    if (zmq_msg_send (&msg, to, more ? ZMQ_SNDMORE : 0) == -1)
        die ("echo send");
    return more;
}

/* Socket monitor reporting the events in `mask` over an inproc PAIR. */
static void *monitor_open (void *ctx, void *s, int mask)
{
    static int n;
    char endpoint[64];
    snprintf (endpoint, sizeof endpoint, "inproc://monitor-%d", n++);
    if (zmq_socket_monitor (s, endpoint, mask) == -1)
        die ("socket_monitor");
    void *mon = zmq_socket (ctx, ZMQ_PAIR);
    if (!mon || zmq_connect (mon, endpoint) == -1)
        die ("monitor connect");
    set_int (mon, ZMQ_LINGER, 0);
    return mon;
}

/* Next monitor event, or 0 if none is queued. */
static int monitor_poll (void *mon)
{
    zmq_msg_t msg;
    zmq_msg_init (&msg);
    if (zmq_msg_recv (&msg, mon, ZMQ_DONTWAIT) == -1) {
        zmq_msg_close (&msg);
        return 0;
    }
    uint16_t event;
    memcpy (&event, zmq_msg_data (&msg), sizeof event);
    zmq_msg_close (&msg);
    zmq_msg_init (&msg);
    zmq_msg_recv (&msg, mon, 0); /* endpoint frame */
    zmq_msg_close (&msg);
    return event;
}

/* Waits up to `timeout_ms` for `event`; returns its value, or dies. Other
 * events are skipped. */
static uint32_t monitor_wait (void *mon, int event, int timeout_ms)
{
    const int64_t deadline = now_ms () + timeout_ms;
    while (now_ms () < deadline) {
        zmq_msg_t msg;
        zmq_msg_init (&msg);
        set_int (mon, ZMQ_RCVTIMEO, (int) (deadline - now_ms ()) + 1);
        if (zmq_msg_recv (&msg, mon, 0) == -1) {
            zmq_msg_close (&msg);
            break;
        }
        uint16_t got;
        uint32_t value;
        memcpy (&got, zmq_msg_data (&msg), sizeof got);
        memcpy (&value, (char *) zmq_msg_data (&msg) + sizeof got,
                sizeof value);
        zmq_msg_close (&msg);
        zmq_msg_init (&msg);
        zmq_msg_recv (&msg, mon, 0); /* endpoint frame */
        zmq_msg_close (&msg);
        if (got == event)
            return value;
    }
    die ("no monitor event %d within %d ms", event, timeout_ms);
    return 0;
}

static void monitor_close (void *s, void *mon)
{
    zmq_socket_monitor (s, NULL, 0);
    zmq_close (mon);
}

/* ------------------------------------------------------------------ */
/* Scenarios                                                            */

typedef struct
{
    void *ctx;
    void *s;
    const char *peer; /* the peer's Socket-Type */
    int has_zap;      /* a ZAP handler thread runs in ctx */
    pthread_t zap;
    void *mon;        /* monitor opened by setup, before bind/connect */
    uint32_t peer_id; /* PEER: routing id from zmq_connect_peer, or 0 */
    int connected;    /* this side connected (DGRAM: bound its own port) */
    char peer_addr[64]; /* DGRAM: "127.0.0.1:port" of the binding side */
} side_t;

typedef struct
{
    const char *name;
    int type[2]; /* socket types of roles A and B */
    void (*setup) (side_t *, int role);
    void (*run) (side_t *, int role);
    int needs_draft_build;
    /* Runs over udp only, binding the role given here (0 or 1), or -1 for
     * either (DGRAM: both sides bind). */
    int udp_binder;
} scenario_t;

/* Request/reply style exchange: role A sends sizes[i] with seed i, B echoes
 * it. `envelope` frames (REQ delimiter, routing id) are handled by the
 * scenario-specific wrappers below. */

static void run_pair (side_t *x, int role)
{
    /* Each round trip is a three-frame message: a tag, a payload and an
     * empty trailer; B echoes it frame by frame. */
    for (unsigned i = 0; i < NSIZES; i++) {
        if (role == 0) {
            send_frame (x->s, &i, sizeof i, ZMQ_SNDMORE);
            send_payload (x->s, sizes[i], i, ZMQ_SNDMORE);
            send_frame (x->s, "", 0, 0);
            expect_frame (x->s, &i, sizeof i, 1, x->peer);
            expect_payload (x->s, sizes[i], i, 1, x->peer);
            expect_frame (x->s, "", 0, 0, x->peer);
        } else {
            while (echo_frame (x->s, x->s, x->peer))
                ;
        }
    }
}

static void run_req_rep (side_t *x, int role)
{
    for (unsigned i = 0; i < NSIZES; i++) {
        if (role == 0) {
            send_payload (x->s, sizes[i], i, 0);
            expect_payload (x->s, sizes[i], i + 1, 0, x->peer);
        } else {
            expect_payload (x->s, sizes[i], i, 0, x->peer);
            send_payload (x->s, sizes[i], i + 1, 0);
        }
    }
}

/* REQ talking to ROUTER: the ROUTER sees [routing-id, "", body]. */
static void run_req_router (side_t *x, int role)
{
    for (unsigned i = 0; i < NSIZES; i++) {
        if (role == 0) {
            send_payload (x->s, sizes[i], i, 0);
            expect_payload (x->s, sizes[i], i + 1, 0, x->peer);
        } else {
            zmq_msg_t id;
            recv_frame (x->s, &id, 1, x->peer);
            expect_frame (x->s, "", 0, 1, x->peer);
            expect_payload (x->s, sizes[i], i, 0, x->peer);
            if (zmq_msg_send (&id, x->s, ZMQ_SNDMORE) == -1)
                die ("send routing id");
            send_frame (x->s, "", 0, ZMQ_SNDMORE);
            send_payload (x->s, sizes[i], i + 1, 0);
        }
    }
}

/* DEALER talking to REP: the DEALER adds and strips the empty delimiter. */
static void run_dealer_rep (side_t *x, int role)
{
    for (unsigned i = 0; i < NSIZES; i++) {
        if (role == 0) {
            send_frame (x->s, "", 0, ZMQ_SNDMORE);
            send_payload (x->s, sizes[i], i, 0);
            expect_frame (x->s, "", 0, 1, x->peer);
            expect_payload (x->s, sizes[i], i + 1, 0, x->peer);
        } else {
            expect_payload (x->s, sizes[i], i, 0, x->peer);
            send_payload (x->s, sizes[i], i + 1, 0);
        }
    }
}

static void setup_dealer_router (side_t *x, int role)
{
    if (role == 0 && zmq_setsockopt (x->s, ZMQ_ROUTING_ID, "dealer-A", 8) == -1)
        die ("set routing id");
}

/* DEALER with an explicit routing id talking to ROUTER: the ROUTER must
 * see the id the DEALER announced in its handshake. */
static void run_dealer_router (side_t *x, int role)
{
    for (unsigned i = 0; i < NSIZES; i++) {
        if (role == 0) {
            send_payload (x->s, sizes[i], i, ZMQ_SNDMORE);
            send_str (x->s, "end", 0);
            expect_payload (x->s, sizes[i], i + 1, 1, x->peer);
            expect_str (x->s, "end", 0, x->peer);
        } else {
            expect_str (x->s, "dealer-A", 1, x->peer);
            expect_payload (x->s, sizes[i], i, 1, x->peer);
            expect_str (x->s, "end", 0, x->peer);
            send_str (x->s, "dealer-A", ZMQ_SNDMORE);
            send_payload (x->s, sizes[i], i + 1, ZMQ_SNDMORE);
            send_str (x->s, "end", 0);
        }
    }
}

static void setup_router_router (side_t *x, int role)
{
    const char *id = role == 0 ? "router-A" : "router-B";
    if (zmq_setsockopt (x->s, ZMQ_ROUTING_ID, id, strlen (id)) == -1)
        die ("set routing id");
    set_int (x->s, ZMQ_ROUTER_MANDATORY, 1);
}

/* Two ROUTERs with known ids: A retries until the handshake has made
 * router-B routable (ROUTER_MANDATORY reports EHOSTUNREACH until then). */
static void run_router_router (side_t *x, int role)
{
    if (role == 0) {
        const int64_t deadline = now_ms () + 5000;
        while (zmq_send (x->s, "router-B", 8, ZMQ_SNDMORE | ZMQ_DONTWAIT)
               == -1) {
            if (zmq_errno () != EHOSTUNREACH || now_ms () > deadline)
                die ("send to router-B");
            msleep (5);
        }
        send_str (x->s, "hello", 0);
        expect_str (x->s, "router-B", 1, x->peer);
        expect_str (x->s, "world", 0, x->peer);
    } else {
        expect_str (x->s, "router-A", 1, x->peer);
        expect_str (x->s, "hello", 0, x->peer);
        send_str (x->s, "router-A", ZMQ_SNDMORE);
        send_str (x->s, "world", 0);
    }
}

static void run_dealer_dealer (side_t *x, int role)
{
    run_pair (x, role);
}

/* PUSH streams every size several times; PULL checks order and content.
 * The PUSH side relies on ZMQ_LINGER to flush before it exits. */
static void run_push_pull (side_t *x, int role)
{
    for (unsigned round = 0; round < 10; round++)
        for (unsigned i = 0; i < NSIZES; i++) {
            if (role == 0)
                send_payload (x->s, sizes[i], round * 100 + i, 0);
            else
                expect_payload (x->s, sizes[i], round * 100 + i, 0, x->peer);
        }
}

/* Publish/subscribe. B subscribes to "T"; A publishes "T<seq>" and
 * "X<seq>" pairs, and B must only see the T messages, in order.
 *
 * An XPUB publisher first waits for the subscription to arrive (checking
 * its wire format), then publishes exactly 50 messages that B must all
 * receive. A PUB publisher cannot see subscriptions, so it publishes until
 * the subscriber disconnects, and B checks 20 consecutive messages. */
#define PUB_COUNT 50
#define SUB_COUNT 20

static int socket_type (void *s)
{
    int type;
    size_t len = sizeof type;
    if (zmq_getsockopt (s, ZMQ_TYPE, &type, &len) == -1)
        die ("getsockopt ZMQ_TYPE");
    return type;
}

static void setup_sub (side_t *x, int role)
{
    if (role == 1 && socket_type (x->s) == ZMQ_SUB
        && zmq_setsockopt (x->s, ZMQ_SUBSCRIBE, "T", 1) == -1)
        die ("subscribe");
}

static void publish (void *s, unsigned seq)
{
    char buf[16];
    snprintf (buf, sizeof buf, "X%u", seq);
    send_str (s, buf, 0);
    snprintf (buf, sizeof buf, "T%u", seq);
    send_str (s, buf, 0);
}

static void run_pubsub (side_t *x, int role)
{
    if (role == 0) {
        if (socket_type (x->s) == ZMQ_XPUB) {
            expect_str (x->s, "\x01T", 0, x->peer);
            for (unsigned seq = 0; seq < PUB_COUNT; seq++)
                publish (x->s, seq);
            return;
        }
        void *mon = monitor_open (x->ctx, x->s, ZMQ_EVENT_DISCONNECTED);
        const int64_t deadline = now_ms () + 10000;
        for (unsigned seq = 0; monitor_poll (mon) != ZMQ_EVENT_DISCONNECTED;
             seq++) {
            if (now_ms () > deadline)
                die ("subscriber never disconnected");
            publish (x->s, seq);
            msleep (2);
        }
        monitor_close (x->s, mon);
        return;
    }

    if (socket_type (x->s) == ZMQ_XSUB)
        send_frame (x->s, "\x01T", 2, 0);
    const int from_xpub = strcmp (x->peer, "XPUB") == 0;
    const unsigned count = from_xpub ? PUB_COUNT : SUB_COUNT;
    unsigned first = 0;
    for (unsigned n = 0; n < count; n++) {
        zmq_msg_t msg;
        recv_frame (x->s, &msg, 0, x->peer);
        char buf[16] = {0};
        const size_t size = zmq_msg_size (&msg);
        memcpy (buf, zmq_msg_data (&msg), size < 15 ? size : 15);
        zmq_msg_close (&msg);
        if (buf[0] != 'T')
            die ("received unsubscribed message %s", buf);
        const unsigned seq = (unsigned) strtoul (buf + 1, NULL, 10);
        if (n == 0)
            first = from_xpub ? 0 : seq;
        if (seq != first + n)
            die ("message %s out of order, expected T%u", buf, first + n);
    }
}

/* RADIO/DISH: like PUB/SUB, with groups. The dish joins a group too long
 * to fit inside a message (more than 14 bytes); the radio also sends to a
 * group nobody joined. */
#define DISH_GROUP "interop-group-name-longer-than-14"

static void setup_dish (side_t *x, int role)
{
    join_fn join = (join_fn) draft_function ("zmq_join");
    if (role == 1 && join (x->s, DISH_GROUP) == -1)
        die ("join");
}

static void radio_send (void *s, const char *group, const char *text)
{
    msg_set_group_fn set_group =
      (msg_set_group_fn) draft_function ("zmq_msg_set_group");
    zmq_msg_t msg;
    if (zmq_msg_init_size (&msg, strlen (text)) == -1)
        die ("msg_init_size");
    memcpy (zmq_msg_data (&msg), text, strlen (text));
    if (set_group (&msg, group) == -1)
        die ("msg_set_group");
    if (zmq_msg_send (&msg, s, 0) == -1)
        die ("send to group %s", group);
}

static void run_radio_dish (side_t *x, int role)
{
    if (role == 0) {
        void *mon = monitor_open (x->ctx, x->s, ZMQ_EVENT_DISCONNECTED);
        const int64_t deadline = now_ms () + 10000;
        for (unsigned seq = 0; monitor_poll (mon) != ZMQ_EVENT_DISCONNECTED;
             seq++) {
            if (now_ms () > deadline)
                die ("dish never disconnected");
            char buf[16];
            snprintf (buf, sizeof buf, "X%u", seq);
            radio_send (x->s, "other", buf);
            snprintf (buf, sizeof buf, "T%u", seq);
            radio_send (x->s, DISH_GROUP, buf);
            msleep (2);
        }
        monitor_close (x->s, mon);
        return;
    }

    msg_group_fn group = (msg_group_fn) draft_function ("zmq_msg_group");
    unsigned first = 0;
    for (unsigned n = 0; n < SUB_COUNT; n++) {
        zmq_msg_t msg;
        recv_frame (x->s, &msg, 0, x->peer);
        if (strcmp (group (&msg), DISH_GROUP) != 0)
            die ("message of group %s, expected %s", group (&msg), DISH_GROUP);
        char buf[16] = {0};
        const size_t size = zmq_msg_size (&msg);
        memcpy (buf, zmq_msg_data (&msg), size < 15 ? size : 15);
        zmq_msg_close (&msg);
        if (buf[0] != 'T')
            die ("received message %s of a group not joined", buf);
        const unsigned seq = (unsigned) strtoul (buf + 1, NULL, 10);
        if (n == 0)
            first = seq;
        if (seq != first + n)
            die ("message %s out of order, expected T%u", buf, first + n);
    }
}

/* RADIO/DISH over UDP: no connection and no delivery guarantee, so the
 * radio sends for a while instead of waiting for the dish to leave, and
 * the dish accepts gaps (but not reordering or other groups). */
static void run_radio_dish_udp (side_t *x, int role)
{
    if (role == 0) {
        const int64_t until = now_ms () + 3000;
        for (unsigned seq = 0; now_ms () < until; seq++) {
            char buf[16];
            snprintf (buf, sizeof buf, "X%u", seq);
            radio_send (x->s, "other", buf);
            snprintf (buf, sizeof buf, "T%u", seq);
            radio_send (x->s, DISH_GROUP, buf);
            msleep (5);
        }
        return;
    }

    msg_group_fn group = (msg_group_fn) draft_function ("zmq_msg_group");
    long last = -1;
    for (unsigned n = 0; n < SUB_COUNT; n++) {
        zmq_msg_t msg;
        recv_frame (x->s, &msg, 0, NULL);
        if (strcmp (group (&msg), DISH_GROUP) != 0)
            die ("message of group %s, expected %s", group (&msg), DISH_GROUP);
        char buf[16] = {0};
        const size_t size = zmq_msg_size (&msg);
        memcpy (buf, zmq_msg_data (&msg), size < 15 ? size : 15);
        zmq_msg_close (&msg);
        if (buf[0] != 'T')
            die ("received message %s of a group not joined", buf);
        const long seq = strtol (buf + 1, NULL, 10);
        if (seq <= last)
            die ("message %s after T%ld", buf, last);
        last = seq;
    }
}

/* DGRAM: raw datagrams with an "ip:port" frame in front. The side that
 * "connected" (bound its own port) sends each size to the binder, which
 * echoes it to the address it came from. */
static const size_t dgram_sizes[] = {1, 7, 254, 255, 256, 1000, 4096, 8000};
#define NDGRAM (sizeof dgram_sizes / sizeof dgram_sizes[0])

static void run_dgram (side_t *x, int role)
{
    (void) role;
    if (x->connected) {
        for (size_t i = 0; i < NDGRAM; i++) {
            send_frame (x->s, x->peer_addr, strlen (x->peer_addr), ZMQ_SNDMORE);
            send_payload (x->s, dgram_sizes[i], (unsigned) i, 0);
            zmq_msg_t from;
            recv_frame (x->s, &from, 1, NULL);
            zmq_msg_close (&from);
            expect_payload (x->s, dgram_sizes[i], (unsigned) i, 0, NULL);
        }
        return;
    }
    for (size_t i = 0; i < NDGRAM; i++) {
        zmq_msg_t from, body;
        recv_frame (x->s, &from, 1, NULL);
        recv_frame (x->s, &body, 0, NULL);
        if (zmq_msg_size (&body) != dgram_sizes[i])
            die ("datagram of %zu bytes, expected %zu", zmq_msg_size (&body), dgram_sizes[i]);
        /* Echo to the sender, address frame as received. */
        if (zmq_msg_send (&from, x->s, ZMQ_SNDMORE) == -1 || zmq_msg_send (&body, x->s, 0) == -1)
            die ("echo datagram");
    }
}

/* Heartbeats: role A pings every 50 ms and drops the connection if it
 * hears nothing for 250 ms; B only answers. After an idle period well past
 * the timeout the connection must still be the original one. */
static void setup_heartbeat (side_t *x, int role)
{
    if (role == 0) {
        set_int (x->s, ZMQ_HEARTBEAT_IVL, 50);
        set_int (x->s, ZMQ_HEARTBEAT_TIMEOUT, 250);
    }
}

static void run_heartbeat (side_t *x, int role)
{
    void *mon = monitor_open (x->ctx, x->s, ZMQ_EVENT_DISCONNECTED);
    if (role == 0) {
        send_str (x->s, "1", 0);
        expect_str (x->s, "1", 0, x->peer);
        msleep (750);
        if (monitor_poll (mon) == ZMQ_EVENT_DISCONNECTED)
            die ("heartbeat timeout dropped an idle connection");
        send_str (x->s, "2", 0);
        expect_str (x->s, "2", 0, x->peer);
    } else {
        echo_frame (x->s, x->s, x->peer);
        echo_frame (x->s, x->s, x->peer);
        if (monitor_poll (mon) == ZMQ_EVENT_DISCONNECTED)
            die ("connection dropped while idle");
    }
    monitor_close (x->s, mon);
}

/* PLAIN: role A is a DEALER client, role B a ROUTER server whose ZAP
 * handler accepts admin/secret and names the user "admin-id". In "plain"
 * the server checks every message carries that User-Id; in "plain-denied"
 * the client sends a wrong password and both sides must report the 400
 * the handler answered (the client learns it from the server's ERROR). */
static const char plain_user[] = "admin";
static const char plain_password[] = "secret";
static const char plain_user_id[] = "admin-id";

static void zap_reply (void *zap,
                       const char *request_id,
                       const char *code,
                       const char *user_id)
{
    send_str (zap, "1.0", ZMQ_SNDMORE);
    send_str (zap, request_id, ZMQ_SNDMORE);
    send_str (zap, code, ZMQ_SNDMORE);
    send_str (zap, "", ZMQ_SNDMORE);
    send_str (zap, user_id, ZMQ_SNDMORE);
    send_frame (zap, "", 0, 0);
}

/* CURVE keys: the server pair is the published one from libzmq's
 * test_sodium; the client pair was made with zmq_curve_keypair. */
static const char curve_server_public[] =
  "Yne@$w-vo<fVvi]a<NY6T1ed:M$fCG*[IaLV{hID";
static const char curve_server_secret[] =
  "D:)Q[IlAW!ahhC2ac:9*A}h:p?([4%wOTJ%JR%cs";
static const char curve_client_public[] =
  "ImM*iwvA::ce0KVR(Tmp2(4^HH*DkEd>wd)Uv%n1";
static const char curve_client_secret[] =
  "tgkoUo&bfs%n6mEwW2qvCxXPHQ7!xA[3ta[w{D2(";
static const char curve_user_id[] = "curve-client";

/* ZAP handler: accepts PLAIN admin/secret and the CURVE client key above,
 * answering 400 to anything else. */
static void *zap_handler (void *ctx)
{
    void *zap = zmq_socket (ctx, ZMQ_REP);
    if (!zap || zmq_bind (zap, "inproc://zeromq.zap.01") == -1)
        die ("zap bind");
    for (;;) {
        /* version, request id, domain, address, routing id, mechanism,
         * credentials... */
        char f[8][256];
        size_t len[8];
        int n = 0, more = 1;
        while (more) {
            char buf[256];
            const int rc = zmq_recv (zap, buf, sizeof buf, 0);
            if (rc == -1) {
                if (zmq_errno () == ETERM)
                    goto done;
                die ("zap recv");
            }
            if (n < 8) {
                len[n] = (size_t) rc < sizeof buf ? (size_t) rc : sizeof buf;
                memcpy (f[n], buf, len[n]);
                f[n][len[n] < sizeof f[n] ? len[n] : sizeof f[n] - 1] = 0;
                n++;
            }
            size_t optlen = sizeof more;
            zmq_getsockopt (zap, ZMQ_RCVMORE, &more, &optlen);
        }
        const char *user = NULL;
        if (n == 8 && strcmp (f[0], "1.0") == 0 && strcmp (f[5], "PLAIN") == 0
            && strcmp (f[6], plain_user) == 0
            && strcmp (f[7], plain_password) == 0)
            user = plain_user_id;
        if (n == 7 && strcmp (f[0], "1.0") == 0 && strcmp (f[5], "CURVE") == 0
            && len[6] == 32) {
            char key[41];
            zmq_z85_encode (key, (uint8_t *) f[6], 32);
            if (strcmp (key, curve_client_public) == 0)
                user = curve_user_id;
        }
        zap_reply (zap, n > 1 ? f[1] : "", user ? "200" : "400",
                   user ? user : "");
    }
done:
    zmq_close (zap);
    return NULL;
}

static void start_zap_handler (side_t *x)
{
    if (pthread_create (&x->zap, NULL, zap_handler, x->ctx) != 0)
        die ("pthread_create");
    x->has_zap = 1;
}

static void setup_plain_common (side_t *x, int role, const char *password)
{
    if (role == 0) {
        if (zmq_setsockopt (x->s, ZMQ_PLAIN_USERNAME, plain_user,
                            strlen (plain_user))
              == -1
            || zmq_setsockopt (x->s, ZMQ_PLAIN_PASSWORD, password,
                               strlen (password))
                 == -1)
            die ("setsockopt PLAIN credentials");
    } else {
        start_zap_handler (x);
        set_int (x->s, ZMQ_PLAIN_SERVER, 1);
        if (zmq_setsockopt (x->s, ZMQ_ZAP_DOMAIN, "interop", 7) == -1)
            die ("setsockopt ZMQ_ZAP_DOMAIN");
    }
}

static void setup_plain (side_t *x, int role)
{
    setup_plain_common (x, role, plain_password);
}

/* The client gives up after an authentication failure, so the event is
 * only emitted once: monitor before connecting. */
static void setup_plain_denied (side_t *x, int role)
{
    setup_plain_common (x, role, "wrong");
    x->mon = monitor_open (x->ctx, x->s,
                           ZMQ_EVENT_HANDSHAKE_FAILED_AUTH
                             | ZMQ_EVENT_DISCONNECTED);
}

static void run_authenticated_echo (side_t *x, int role, const char *user)
{
    for (unsigned i = 0; i < NSIZES; i++) {
        if (role == 0) {
            send_payload (x->s, sizes[i], i, 0);
            expect_payload (x->s, sizes[i], i, 0, x->peer);
        } else {
            zmq_msg_t id;
            recv_frame (x->s, &id, 1, NULL);
            zmq_msg_t msg;
            recv_frame (x->s, &msg, 0, x->peer);
            const char *user_id = zmq_msg_gets (&msg, "User-Id");
            if (!user_id || strcmp (user_id, user) != 0)
                die ("User-Id is \"%s\", expected \"%s\"",
                     user_id ? user_id : "(none)", user);
            if (zmq_msg_send (&id, x->s, ZMQ_SNDMORE) == -1
                || zmq_msg_send (&msg, x->s, 0) == -1)
                die ("echo send");
        }
    }
}

static void run_plain (side_t *x, int role)
{
    run_authenticated_echo (x, role, plain_user_id);
}

static void run_plain_denied (side_t *x, int role)
{
    const uint32_t status =
      monitor_wait (x->mon, ZMQ_EVENT_HANDSHAKE_FAILED_AUTH, 5000);
    if (status != 400)
        die ("auth failure status %u, expected 400", status);
    /* The server reports the failure when the ZAP reply arrives, before it
     * sends ERROR: closing now could cut the ERROR off. Stay until the
     * connection is gone. */
    if (role == 1)
        monitor_wait (x->mon, ZMQ_EVENT_DISCONNECTED, 5000);
    monitor_close (x->s, x->mon);
}

/* CURVE: role A is the client, role B the server. Both sides first check
 * that their library derives the same public keys from the secrets. */
static void set_key (void *s, int option, const char *z85)
{
    if (zmq_setsockopt (s, option, z85, 40) == -1)
        die ("setsockopt CURVE key %d", option);
}

static void check_curve_public (const char *secret, const char *expected)
{
    char derived[41];
    if (zmq_curve_public (derived, secret) == -1)
        die ("zmq_curve_public");
    if (strcmp (derived, expected) != 0)
        die ("zmq_curve_public gives %s, expected %s", derived, expected);
}

/* `client_secret` NULL: a fresh keypair the ZAP handler doesn't know.
 * `server_public`: what the client believes the server's key is. */
static void setup_curve_common (side_t *x,
                                int role,
                                int zap,
                                const char *client_secret,
                                const char *server_public)
{
    check_curve_public (curve_server_secret, curve_server_public);
    check_curve_public (curve_client_secret, curve_client_public);
    if (role == 0) {
        char pub[41], sec[41];
        if (client_secret) {
            check_curve_public (client_secret, curve_client_public);
            memcpy (sec, client_secret, sizeof sec);
            memcpy (pub, curve_client_public, sizeof pub);
        } else if (zmq_curve_keypair (pub, sec) == -1)
            die ("zmq_curve_keypair");
        set_key (x->s, ZMQ_CURVE_SERVERKEY, server_public);
        set_key (x->s, ZMQ_CURVE_PUBLICKEY, pub);
        set_key (x->s, ZMQ_CURVE_SECRETKEY, sec);
    } else {
        set_int (x->s, ZMQ_CURVE_SERVER, 1);
        set_key (x->s, ZMQ_CURVE_SECRETKEY, curve_server_secret);
        if (zap) {
            start_zap_handler (x);
            if (zmq_setsockopt (x->s, ZMQ_ZAP_DOMAIN, "interop", 7) == -1)
                die ("setsockopt ZMQ_ZAP_DOMAIN");
        }
    }
}

static void setup_curve (side_t *x, int role)
{
    setup_curve_common (x, role, 1, curve_client_secret, curve_server_public);
}

static void run_curve (side_t *x, int role)
{
    run_authenticated_echo (x, role, curve_user_id);
}

/* Like plain-denied: the handler doesn't know a fresh client key. */
static void setup_curve_denied (side_t *x, int role)
{
    setup_curve_common (x, role, 1, NULL, curve_server_public);
    x->mon = monitor_open (x->ctx, x->s,
                           ZMQ_EVENT_HANDSHAKE_FAILED_AUTH
                             | ZMQ_EVENT_DISCONNECTED);
}

/* Encrypted subscriptions, without ZAP: the server lets any key in
 * ("Stonehouse"). Role A is the XPUB server, B the SUB client. */
static void setup_curve_xpub_sub (side_t *x, int role)
{
    /* Roles swap: the publisher (A) is the CURVE server. */
    setup_curve_common (x, 1 - role, 0, curve_client_secret,
                        curve_server_public);
    setup_sub (x, role);
}

/* The client has the wrong server key: the server can't open HELLO. */
static void setup_curve_bad_server_key (side_t *x, int role)
{
    setup_curve_common (x, role, 0, curve_client_secret, curve_client_public);
    x->mon = monitor_open (x->ctx, x->s, ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL);
}

static void run_curve_bad_server_key (side_t *x, int role)
{
    if (role == 1) {
        const uint32_t code =
          monitor_wait (x->mon, ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL, 5000);
        if (code != ZMQ_PROTOCOL_ERROR_ZMTP_CRYPTOGRAPHIC)
            die ("handshake failure 0x%x, expected CRYPTOGRAPHIC", code);
    } else {
        /* The server just drops the client, which keeps retrying. */
        msleep (300);
    }
    monitor_close (x->s, x->mon);
}

/* Raw TCP/IPC between two STREAM sockets: each side first sees the
 * [id, ""] connect notification, then A sends "ping" and B answers "pong".
 * The bytes may arrive in pieces, so both sides reassemble. */
static void stream_expect (void *s, const char *text)
{
    char buf[16];
    size_t got = 0;
    const size_t want = strlen (text);
    while (got < want) {
        zmq_msg_t id;
        recv_frame (s, &id, 1, NULL);
        zmq_msg_close (&id);
        zmq_msg_t data;
        recv_frame (s, &data, 0, NULL);
        const size_t size = zmq_msg_size (&data);
        if (size == 0 || got + size > want)
            die ("unexpected %zu-byte stream chunk", size);
        memcpy (buf + got, zmq_msg_data (&data), size);
        got += size;
        zmq_msg_close (&data);
    }
    if (memcmp (buf, text, want) != 0)
        die ("stream received %.*s, expected %s", (int) want, buf, text);
}

/* ------------------------------------------------------------------ */
/* Draft socket types (single-part messages only)                       */

static void send_payload_to (void *s, size_t size, unsigned seed, uint32_t id)
{
    zmq_msg_t msg;
    if (zmq_msg_init_size (&msg, size) == -1)
        die ("msg_init_size");
    unsigned char *data = (unsigned char *) zmq_msg_data (&msg);
    for (size_t i = 0; i < size; i++)
        data[i] = pattern (i, seed);
    msg_set_routing_id_fn set_id =
      (msg_set_routing_id_fn) draft_function ("zmq_msg_set_routing_id");
    if (set_id (&msg, id) == -1)
        die ("msg_set_routing_id %u", id);
    if (zmq_msg_send (&msg, s, 0) != (int) size)
        die ("send payload %zu to %u", size, id);
}

/* Receives a payload and returns the routing id the message came with. */
static uint32_t expect_payload_from (void *s, size_t size, unsigned seed, const char *peer_type)
{
    zmq_msg_t msg;
    recv_frame (s, &msg, 0, peer_type);
    msg_routing_id_fn get_id = (msg_routing_id_fn) draft_function ("zmq_msg_routing_id");
    const uint32_t id = get_id (&msg);
    if (id == 0)
        die ("message without a routing id");
    if (zmq_msg_size (&msg) != size)
        die ("payload of %zu bytes, expected %zu", zmq_msg_size (&msg), size);
    const unsigned char *data = (const unsigned char *) zmq_msg_data (&msg);
    for (size_t i = 0; i < size; i++)
        if (data[i] != pattern (i, seed))
            die ("payload of %zu bytes differs at offset %zu", size, i);
    zmq_msg_close (&msg);
    return id;
}

/* CLIENT sends, SERVER replies to the routing id the request came with. */
static void run_client_server (side_t *x, int role)
{
    for (unsigned i = 0; i < NSIZES; i++) {
        if (role == 0) {
            send_payload (x->s, sizes[i], i, 0);
            expect_payload (x->s, sizes[i], i + 1, 0, x->peer);
        } else {
            const uint32_t id = expect_payload_from (x->s, sizes[i], i, x->peer);
            send_payload_to (x->s, sizes[i], i + 1, id);
        }
    }
}

/* Two PEERs: the connecting one knows the other's routing id from
 * zmq_connect_peer and speaks first; the binding one replies. */
static void run_peer (side_t *x, int role)
{
    (void) role;
    for (unsigned i = 0; i < NSIZES; i++) {
        if (x->peer_id) {
            send_payload_to (x->s, sizes[i], i, x->peer_id);
            if (expect_payload_from (x->s, sizes[i], i + 1, x->peer) != x->peer_id)
                die ("reply from another routing id");
        } else {
            const uint32_t id = expect_payload_from (x->s, sizes[i], i, x->peer);
            send_payload_to (x->s, sizes[i], i + 1, id);
        }
    }
}

static void run_stream (side_t *x, int role)
{
    zmq_msg_t id;
    recv_frame (x->s, &id, 1, NULL);
    expect_frame (x->s, "", 0, 0, NULL);
    if (role == 0) {
        if (zmq_msg_send (&id, x->s, ZMQ_SNDMORE) == -1)
            die ("send stream id");
        send_str (x->s, "ping", 0);
        stream_expect (x->s, "pong");
    } else {
        stream_expect (x->s, "ping");
        if (zmq_msg_send (&id, x->s, ZMQ_SNDMORE) == -1)
            die ("send stream id");
        send_str (x->s, "pong", 0);
    }
}

static const scenario_t scenarios[] = {
  {"pair", {ZMQ_PAIR, ZMQ_PAIR}, NULL, run_pair},
  {"req-rep", {ZMQ_REQ, ZMQ_REP}, NULL, run_req_rep},
  {"req-router", {ZMQ_REQ, ZMQ_ROUTER}, NULL, run_req_router},
  {"dealer-rep", {ZMQ_DEALER, ZMQ_REP}, NULL, run_dealer_rep},
  {"dealer-router", {ZMQ_DEALER, ZMQ_ROUTER}, setup_dealer_router,
   run_dealer_router},
  {"dealer-dealer", {ZMQ_DEALER, ZMQ_DEALER}, NULL, run_dealer_dealer},
  {"router-router", {ZMQ_ROUTER, ZMQ_ROUTER}, setup_router_router,
   run_router_router},
  {"push-pull", {ZMQ_PUSH, ZMQ_PULL}, NULL, run_push_pull},
  {"pub-sub", {ZMQ_PUB, ZMQ_SUB}, setup_sub, run_pubsub},
  {"pub-xsub", {ZMQ_PUB, ZMQ_XSUB}, setup_sub, run_pubsub},
  {"xpub-sub", {ZMQ_XPUB, ZMQ_SUB}, setup_sub, run_pubsub},
  {"xpub-xsub", {ZMQ_XPUB, ZMQ_XSUB}, setup_sub, run_pubsub},
  {"heartbeat", {ZMQ_PAIR, ZMQ_PAIR}, setup_heartbeat, run_heartbeat},
  {"stream", {ZMQ_STREAM, ZMQ_STREAM}, NULL, run_stream},
  {"plain", {ZMQ_DEALER, ZMQ_ROUTER}, setup_plain, run_plain},
  {"plain-denied", {ZMQ_DEALER, ZMQ_ROUTER}, setup_plain_denied,
   run_plain_denied},
  {"curve", {ZMQ_DEALER, ZMQ_ROUTER}, setup_curve, run_curve},
  {"curve-denied", {ZMQ_DEALER, ZMQ_ROUTER}, setup_curve_denied,
   run_plain_denied},
  {"curve-xpub-sub", {ZMQ_XPUB, ZMQ_SUB}, setup_curve_xpub_sub, run_pubsub},
  {"curve-bad-server-key", {ZMQ_DEALER, ZMQ_ROUTER},
   setup_curve_bad_server_key, run_curve_bad_server_key},
  {"client-server", {ZMQ_CLIENT, ZMQ_SERVER}, NULL, run_client_server, 1},
  {"scatter-gather", {ZMQ_SCATTER, ZMQ_GATHER}, NULL, run_push_pull, 1},
  {"channel", {ZMQ_CHANNEL, ZMQ_CHANNEL}, NULL, run_req_rep, 1},
  {"peer", {ZMQ_PEER, ZMQ_PEER}, NULL, run_peer, 1},
  {"radio-dish", {ZMQ_RADIO, ZMQ_DISH}, setup_dish, run_radio_dish, 1},
  {"radio-dish-udp", {ZMQ_RADIO, ZMQ_DISH}, setup_dish, run_radio_dish_udp, 1, 1},
  {"dgram", {ZMQ_DGRAM, ZMQ_DGRAM}, NULL, run_dgram, 1, -1},
};
#define NSCENARIOS (sizeof scenarios / sizeof scenarios[0])

static const char *type_name (int type)
{
    switch (type) {
        case ZMQ_PAIR: return "PAIR";
        case ZMQ_PUB: return "PUB";
        case ZMQ_SUB: return "SUB";
        case ZMQ_REQ: return "REQ";
        case ZMQ_REP: return "REP";
        case ZMQ_DEALER: return "DEALER";
        case ZMQ_ROUTER: return "ROUTER";
        case ZMQ_PULL: return "PULL";
        case ZMQ_PUSH: return "PUSH";
        case ZMQ_XPUB: return "XPUB";
        case ZMQ_XSUB: return "XSUB";
        case ZMQ_STREAM: return "STREAM";
        case ZMQ_SERVER: return "SERVER";
        case ZMQ_CLIENT: return "CLIENT";
        case ZMQ_GATHER: return "GATHER";
        case ZMQ_SCATTER: return "SCATTER";
        case ZMQ_PEER: return "PEER";
        case ZMQ_CHANNEL: return "CHANNEL";
        case ZMQ_RADIO: return "RADIO";
        case ZMQ_DGRAM: return "DGRAM";
        case ZMQ_DISH: return "DISH";
        default: return "?";
    }
}

static const scenario_t *find_scenario (const char *name)
{
    for (size_t i = 0; i < NSCENARIOS; i++)
        if (strcmp (scenarios[i].name, name) == 0)
            return &scenarios[i];
    return NULL;
}

/* A UDP port nobody uses right now (UDP endpoints don't report the port
 * a wildcard bind got). */
static int free_udp_port (void)
{
    const int fd = socket (AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in a;
    memset (&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    socklen_t len = sizeof a;
    if (fd == -1 || bind (fd, (struct sockaddr *) &a, sizeof a) == -1
        || getsockname (fd, (struct sockaddr *) &a, &len) == -1) {
        perror ("free udp port");
        exit (2);
    }
    close (fd);
    return ntohs (a.sin_port);
}

static int run_side (const char *name,
                     const char *role_arg,
                     const char *mode,
                     const char *endpoint)
{
    const scenario_t *sc = find_scenario (name);
    if (!sc || (strcmp (role_arg, "A") != 0 && strcmp (role_arg, "B") != 0)) {
        fprintf (stderr, "unknown scenario or role: %s %s\n", name, role_arg);
        return 2;
    }
    g_scenario = sc->name;
    g_role = role_arg[0];
    const int role = role_arg[0] - 'A';

    side_t x;
    memset (&x, 0, sizeof x);
    x.ctx = zmq_ctx_new ();
    if (!x.ctx)
        die ("ctx_new");
    x.s = zmq_socket (x.ctx, sc->type[role]);
    if (!x.s)
        die ("socket");
    /* No Socket-Type to check from raw or connectionless peers. */
    x.peer = sc->type[1 - role] == ZMQ_STREAM || sc->udp_binder != 0
               ? NULL
               : type_name (sc->type[1 - role]);
    set_int (x.s, ZMQ_RCVTIMEO, 5000);
    set_int (x.s, ZMQ_SNDTIMEO, 5000);
    set_int (x.s, ZMQ_LINGER, 5000);
    if (strncmp (endpoint, "tcp://[", 7) == 0)
        set_int (x.s, ZMQ_IPV6, 1);
    if (strncmp (endpoint, "wss://", 6) == 0) {
        if (strcmp (mode, "bind") == 0) {
            if (zmq_setsockopt (x.s, ZMQ_WSS_CERT_PEM, wss_cert, strlen (wss_cert)) == -1
                || zmq_setsockopt (x.s, ZMQ_WSS_KEY_PEM, wss_key, strlen (wss_key)) == -1)
                die ("wss certificate options");
        } else if (zmq_setsockopt (x.s, ZMQ_WSS_TRUST_PEM, wss_cert, strlen (wss_cert)) == -1
                   || zmq_setsockopt (x.s, ZMQ_WSS_HOSTNAME, "localhost", 9) == -1)
            die ("wss trust options");
    }
    if (sc->setup)
        sc->setup (&x, role);

    if (strcmp (mode, "connect") == 0 && sc->type[role] == ZMQ_DGRAM) {
        /* DGRAM can't connect: bind a port of our own and send to the
         * binder's "udp://ip:port". */
        const char *scheme = strstr (endpoint, "://");
        snprintf (x.peer_addr, sizeof x.peer_addr, "%s", scheme ? scheme + 3 : endpoint);
        char own[64];
        snprintf (own, sizeof own, "udp://127.0.0.1:%d", free_udp_port ());
        if (zmq_bind (x.s, own) == -1)
            die ("bind %s", own);
        x.connected = 1;
    } else if (strcmp (mode, "bind") == 0) {
        if (zmq_bind (x.s, endpoint) == -1)
            die ("bind %s", endpoint);
        char last[256];
        size_t len = sizeof last;
        if (zmq_getsockopt (x.s, ZMQ_LAST_ENDPOINT, last, &len) == -1)
            die ("getsockopt ZMQ_LAST_ENDPOINT");
        printf ("%s\n", last);
        fflush (stdout);
    } else if (sc->type[role] == ZMQ_PEER) {
        connect_peer_fn connect_peer = (connect_peer_fn) draft_function ("zmq_connect_peer");
        x.peer_id = connect_peer (x.s, endpoint);
        if (x.peer_id == 0)
            die ("connect_peer %s", endpoint);
    } else if (zmq_connect (x.s, endpoint) == -1)
        die ("connect %s", endpoint);

    sc->run (&x, role);

    if (zmq_close (x.s) == -1)
        die ("close");
    if (zmq_ctx_term (x.ctx) == -1)
        die ("ctx_term");
    if (x.has_zap)
        pthread_join (x.zap, NULL);
    return 0;
}

/* ------------------------------------------------------------------ */
/* Driver                                                               */

static pid_t spawn (const char *exe, char *const argv[], int *stdout_fd)
{
    int fds[2] = {-1, -1};
    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init (&actions);
    if (stdout_fd) {
        if (pipe (fds) == -1) {
            perror ("pipe");
            exit (2);
        }
        posix_spawn_file_actions_adddup2 (&actions, fds[1], STDOUT_FILENO);
        posix_spawn_file_actions_addclose (&actions, fds[0]);
        posix_spawn_file_actions_addclose (&actions, fds[1]);
    }
    pid_t pid;
    const int rc = posix_spawn (&pid, exe, &actions, NULL, argv, environ);
    posix_spawn_file_actions_destroy (&actions);
    if (stdout_fd) {
        close (fds[1]);
        *stdout_fd = fds[0];
    }
    if (rc != 0) {
        fprintf (stderr, "spawn %s: %s\n", exe, strerror (rc));
        exit (2);
    }
    return pid;
}

/* Reads one line from fd within timeout_ms; returns 0 on success. */
static int read_line (int fd, char *buf, size_t size, int timeout_ms)
{
    size_t len = 0;
    const int64_t deadline = now_ms () + timeout_ms;
    while (len + 1 < size) {
        struct pollfd p = {fd, POLLIN, 0};
        const int64_t left = deadline - now_ms ();
        if (left <= 0 || poll (&p, 1, (int) left) <= 0)
            return -1;
        char c;
        if (read (fd, &c, 1) != 1)
            return -1;
        if (c == '\n') {
            buf[len] = 0;
            return 0;
        }
        buf[len++] = c;
    }
    return -1;
}

/* Waits for pid until deadline, then kills it. Returns its exit status, or
 * -1 if it had to be killed or died from a signal. */
static int reap (pid_t pid, int64_t deadline)
{
    int status;
    for (;;) {
        const pid_t rc = waitpid (pid, &status, WNOHANG);
        if (rc == pid)
            return WIFEXITED (status) ? WEXITSTATUS (status) : -1;
        if (rc == -1 && errno != EINTR)
            return -1;
        if (now_ms () > deadline) {
            kill (pid, SIGKILL);
            waitpid (pid, &status, 0);
            fprintf (stderr, "  (process %d timed out)\n", (int) pid);
            return -1;
        }
        msleep (5);
    }
}

static int ipv6_available (void)
{
    const int fd = socket (AF_INET6, SOCK_STREAM, 0);
    if (fd == -1)
        return 0;
    struct sockaddr_in6 addr;
    memset (&addr, 0, sizeof addr);
    addr.sin6_family = AF_INET6;
    addr.sin6_addr = in6addr_loopback;
    const int ok = bind (fd, (struct sockaddr *) &addr, sizeof addr) == 0;
    close (fd);
    return ok;
}

/* Prints which library implements zmq_version in this process. */
static int whoami (void)
{
    int major, minor, patch;
    zmq_version (&major, &minor, &patch);
    Dl_info info;
    const char *path = dladdr ((void *) zmq_version, &info) && info.dli_fname
                         ? info.dli_fname
                         : "?";
    printf ("%s %d.%d.%d %s\n", INTEROP_IMPL, major, minor, patch, path);
    return 0;
}

/* Exits 0 if this build's library exports the draft functions some
 * scenarios need. */
static int has_draft_functions (void)
{
    for (size_t i = 0; i < sizeof draft_functions / sizeof draft_functions[0]; i++)
        if (!draft_function (draft_functions[i]))
            return 1;
    return 0;
}

static int run_has_draft_functions (const char *exe)
{
    char *argv[] = {(char *) exe, "--has-draft-functions", NULL};
    return reap (spawn (exe, argv, NULL), now_ms () + 5000) == 0;
}

/* Whether `exe`'s library has a zmq_has capability. */
static int run_has (const char *exe, const char *capability)
{
    char *argv[] = {(char *) exe, "--has", (char *) capability, NULL};
    return reap (spawn (exe, argv, NULL), now_ms () + 5000) == 0;
}

static int capture_whoami (const char *exe, char *buf, size_t size)
{
    char *argv[] = {(char *) exe, "--whoami", NULL};
    int fd;
    const pid_t pid = spawn (exe, argv, &fd);
    const int rc = read_line (fd, buf, size, 5000);
    close (fd);
    return reap (pid, now_ms () + 5000) == 0 && rc == 0 ? 0 : -1;
}

typedef struct
{
    const char *name;
    const char *endpoint;
} transport_t;

static int drive (const char *self, const char *peer, const char *filter)
{
    char me[512], them[512];
    if (capture_whoami (self, me, sizeof me) || capture_whoami (peer, them, sizeof them)) {
        fprintf (stderr, "cannot run %s --whoami or %s --whoami\n", self, peer);
        return 2;
    }
    printf ("local: %s\npeer:  %s\n", me, them);
    /* Make sure the two builds really link different libraries. */
    if (strcmp (strrchr (me, ' '), strrchr (them, ' ')) == 0) {
        fprintf (stderr, "both sides use the same library\n");
        return 2;
    }
    const char *local_name = INTEROP_IMPL;
    const char *peer_name = them;
    *strchr (them, ' ') = 0;
    const int draft_ok = run_has_draft_functions (self) && run_has_draft_functions (peer);
    if (!draft_ok)
        printf ("%s is not a draft build, skipping the draft socket types\n",
                run_has_draft_functions (self) ? peer_name : local_name);

    /* A NULL endpoint: picked per run (udp). */
    transport_t transports[6];
    size_t ntransports = 0;
    transports[ntransports++] = (transport_t){"tcp", "tcp://127.0.0.1:*"};
    transports[ntransports++] = (transport_t){"ipc", "ipc://*"};
    if (ipv6_available ())
        transports[ntransports++] = (transport_t){"tcp6", "tcp://[::1]:*"};
    else
        printf ("IPv6 loopback unavailable, skipping tcp6\n");
    if (run_has (self, "WS") && run_has (peer, "WS"))
        transports[ntransports++] = (transport_t){"ws", "ws://127.0.0.1:*/interop"};
    else
        printf ("WebSocket missing on one side, skipping ws\n");
    if (run_has (self, "WSS") && run_has (peer, "WSS"))
        transports[ntransports++] = (transport_t){"wss", "wss://127.0.0.1:*/interop"};
    else
        printf ("WSS missing on one side, skipping wss\n");
    transports[ntransports++] = (transport_t){"udp", NULL};

    int runs = 0, failures = 0;
    for (size_t t = 0; t < ntransports; t++)
        for (size_t i = 0; i < NSCENARIOS; i++) {
            const scenario_t *sc = &scenarios[i];
            if (filter && !strstr (sc->name, filter))
                continue;
            if (sc->needs_draft_build && !draft_ok)
                continue;
            const int udp = transports[t].endpoint == NULL;
            if (udp != (sc->udp_binder != 0))
                continue;
            /* Raw TCP: no ZMTP to wrap in WebSocket frames. */
            if (sc->type[0] == ZMQ_STREAM && strncmp (transports[t].name, "ws", 2) == 0)
                continue;
            for (int local_role = 0; local_role < 2; local_role++)
                for (int local_binds = 1; local_binds >= 0; local_binds--) {
                    const char *roles[2] = {"A", "B"};
                    const char *binder_exe = local_binds ? self : peer;
                    const char *connecter_exe = local_binds ? peer : self;
                    const int binder_role =
                      local_binds ? local_role : 1 - local_role;
                    if (udp && sc->udp_binder >= 0 && binder_role != sc->udp_binder)
                        continue;
                    char udp_endpoint[64];
                    snprintf (udp_endpoint, sizeof udp_endpoint, "udp://127.0.0.1:%d",
                              udp ? free_udp_port () : 0);
                    const char *bind_endpoint = udp ? udp_endpoint : transports[t].endpoint;
                    char *bind_argv[] = {(char *) binder_exe,
                                         "--side",
                                         (char *) sc->name,
                                         (char *) roles[binder_role],
                                         "bind",
                                         (char *) bind_endpoint,
                                         NULL};
                    int out;
                    const int64_t deadline = now_ms () + 30000;
                    const pid_t binder = spawn (binder_exe, bind_argv, &out);
                    char endpoint[256];
                    int ok = read_line (out, endpoint, sizeof endpoint, 5000) == 0;
                    close (out);
                    int connecter_rc = -1;
                    if (ok) {
                        /* libzmq reports a UDP bind's ZMQ_LAST_ENDPOINT
                         * without the scheme. */
                        if (udp && !strstr (endpoint, "://")) {
                            char bare[256];
                            snprintf (bare, sizeof bare, "%s", endpoint);
                            snprintf (endpoint, sizeof endpoint, "udp://%s", bare);
                        }
                        char *connect_argv[] = {
                          (char *) connecter_exe,  "--side",
                          (char *) sc->name,       (char *) roles[1 - binder_role],
                          "connect",               endpoint,
                          NULL};
                        const pid_t connecter =
                          spawn (connecter_exe, connect_argv, NULL);
                        connecter_rc = reap (connecter, deadline);
                    }
                    const int binder_rc = reap (binder, deadline);
                    ok = ok && binder_rc == 0 && connecter_rc == 0;
                    runs++;
                    failures += !ok;
                    printf ("%s %-13s %-4s %s %s %s:%-6s <-> %s %s %s:%s\n",
                            ok ? "ok  " : "FAIL", sc->name, transports[t].name,
                            local_name, local_binds ? "bind   " : "connect",
                            roles[local_role], type_name (sc->type[local_role]),
                            peer_name, local_binds ? "connect" : "bind   ",
                            roles[1 - local_role],
                            type_name (sc->type[1 - local_role]));
                    fflush (stdout);
                }
        }
    printf ("%d/%d interop runs passed\n", runs - failures, runs);
    return failures ? 1 : 0;
}

int main (int argc, char *argv[])
{
    if (argc == 2 && strcmp (argv[1], "--whoami") == 0)
        return whoami ();
    if (argc == 2 && strcmp (argv[1], "--has-draft-functions") == 0)
        return has_draft_functions ();
    if (argc == 3 && strcmp (argv[1], "--has") == 0)
        return zmq_has (argv[2]) ? 0 : 1;
    if (argc == 6 && strcmp (argv[1], "--side") == 0)
        return run_side (argv[2], argv[3], argv[4], argv[5]);
    if (argc == 2 || argc == 3) {
        char self[4096];
        if (!realpath (argv[0], self)) {
            perror (argv[0]);
            return 2;
        }
        return drive (self, argv[1], argc == 3 ? argv[2] : NULL);
    }
    fprintf (stderr,
             "usage: %s <peer-exe> [scenario-filter]\n"
             "       %s --side <scenario> <A|B> <bind|connect> <endpoint>\n"
             "       %s --whoami\n",
             argv[0], argv[0], argv[0]);
    return 2;
}
