/* SPDX-License-Identifier: MPL-2.0 */
/* A ZeroMQ publisher on a secure WebSocket, for browsers (see index.html
 * and zws.js next to this file).
 *
 *   server [cert.pem] [key.pem] [endpoint]
 *
 * Defaults to cert.pem and key.pem in the current directory (gen-cert.sh
 * makes them) and port 8443, path /updates, on all interfaces. Publishes
 * three topics every
 * second, as two-frame messages [topic][payload]:
 *
 *   time      the current time
 *   counter   a number that goes up by one
 *   random    a random number
 *
 * An XPUB socket, so subscriptions from browsers show up here too.
 * Needs zlibzmq built with -Dwss=true (zmq_has ("WSS")).
 */

/* The ZMQ_WSS_* options are draft API, whose zmq_ppoll needs POSIX's
 * sigset_t (hidden by glibc under strict -std=c99). */
#define _POSIX_C_SOURCE 200809L
#define ZMQ_BUILD_DRAFT_API
#include <zmq.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define CHECK(expr)                                                            \
    do {                                                                       \
        if ((expr) == -1) {                                                    \
            fprintf (stderr, "%s:%d: %s failed: %s\n", __FILE__, __LINE__,     \
                     #expr, zmq_strerror (zmq_errno ()));                      \
            exit (1);                                                          \
        }                                                                      \
    } while (0)

/* Reads a whole file; exits on failure. */
static char *read_file (const char *path, size_t *size)
{
    FILE *f = fopen (path, "rb");
    if (!f) {
        perror (path);
        exit (1);
    }
    fseek (f, 0, SEEK_END);
    const long len = ftell (f);
    fseek (f, 0, SEEK_SET);
    char *data = malloc ((size_t) len);
    if (!data || fread (data, 1, (size_t) len, f) != (size_t) len) {
        perror (path);
        exit (1);
    }
    fclose (f);
    *size = (size_t) len;
    return data;
}

static void publish (void *pub, const char *topic, const char *payload)
{
    CHECK (zmq_send (pub, topic, strlen (topic), ZMQ_SNDMORE));
    CHECK (zmq_send (pub, payload, strlen (payload), 0));
}

int main (int argc, char *argv[])
{
    const char *cert_path = argc > 1 ? argv[1] : "cert.pem";
    const char *key_path = argc > 2 ? argv[2] : "key.pem";
    const char *endpoint = argc > 3 ? argv[3] : "wss://*:8443/updates";

    if (!zmq_has ("WSS")) {
        fprintf (stderr, "this libzmq has no wss:// (build zlibzmq with -Dwss=true)\n");
        return 1;
    }

    size_t cert_size, key_size;
    char *cert = read_file (cert_path, &cert_size);
    char *key = read_file (key_path, &key_size);

    void *ctx = zmq_ctx_new ();
    void *pub = zmq_socket (ctx, ZMQ_XPUB);
    CHECK (zmq_setsockopt (pub, ZMQ_WSS_CERT_PEM, cert, cert_size));
    CHECK (zmq_setsockopt (pub, ZMQ_WSS_KEY_PEM, key, key_size));
    /* Report every subscription, not just the first one per topic. */
    const int verbose = 1;
    CHECK (zmq_setsockopt (pub, ZMQ_XPUB_VERBOSE, &verbose, sizeof verbose));
    CHECK (zmq_bind (pub, endpoint));

    char bound[256];
    size_t bound_size = sizeof bound;
    CHECK (zmq_getsockopt (pub, ZMQ_LAST_ENDPOINT, bound, &bound_size));
    printf ("publishing on %s\n", bound);
    fflush (stdout);

    srand ((unsigned) time (NULL));
    unsigned long counter = 0;
    time_t next = time (NULL);
    while (1) {
        /* Wait for subscriptions until the next tick. */
        zmq_pollitem_t items[] = {{pub, 0, ZMQ_POLLIN, 0}};
        const long wait_ms = (long) (next - time (NULL)) * 1000;
        CHECK (zmq_poll (items, 1, wait_ms > 0 ? wait_ms : 0));
        if (items[0].revents & ZMQ_POLLIN) {
            char sub[256];
            const int n = zmq_recv (pub, sub, sizeof sub - 1, 0);
            CHECK (n);
            const int len = n < (int) sizeof sub - 1 ? n : (int) sizeof sub - 1;
            sub[len] = '\0';
            if (len > 0)
                printf ("%s \"%s\"\n", sub[0] == 1 ? "subscribe" : "unsubscribe",
                        sub + 1);
            fflush (stdout);
            continue;
        }

        const time_t now = time (NULL);
        if (now < next)
            continue;
        next = now + 1;

        char text[64];
        strftime (text, sizeof text, "%Y-%m-%d %H:%M:%S", localtime (&now));
        publish (pub, "time", text);
        snprintf (text, sizeof text, "%lu", ++counter);
        publish (pub, "counter", text);
        snprintf (text, sizeof text, "%d", rand () % 1000);
        publish (pub, "random", text);
    }
}
