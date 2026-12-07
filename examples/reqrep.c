/* SPDX-License-Identifier: MPL-2.0 */
/* REQ/REP round trip using only the public libzmq C API.
 *
 *   reqrep [endpoint] [round-trips]
 *
 * Defaults to inproc://reqrep and 5 round trips. Works unchanged against
 * zlibzmq or the reference libzmq (same zmq.h, same ABI).
 */

#include <zmq.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(expr)                                                            \
    do {                                                                       \
        if ((expr) == -1) {                                                    \
            fprintf (stderr, "%s:%d: %s failed: %s\n", __FILE__, __LINE__,     \
                     #expr, zmq_strerror (zmq_errno ()));                      \
            exit (1);                                                          \
        }                                                                      \
    } while (0)

#define CHECK_PTR(expr)                                                        \
    do {                                                                       \
        if ((expr) == NULL) {                                                  \
            fprintf (stderr, "%s:%d: %s failed: %s\n", __FILE__, __LINE__,     \
                     #expr, zmq_strerror (zmq_errno ()));                      \
            exit (1);                                                          \
        }                                                                      \
    } while (0)

int main (int argc, char *argv[])
{
    const char *endpoint = argc > 1 ? argv[1] : "inproc://reqrep";
    const int rounds = argc > 2 ? atoi (argv[2]) : 5;

    int major, minor, patch;
    zmq_version (&major, &minor, &patch);
    printf ("libzmq API %d.%d.%d, endpoint %s\n", major, minor, patch,
            endpoint);

    void *ctx;
    CHECK_PTR (ctx = zmq_ctx_new ());

    void *rep;
    CHECK_PTR (rep = zmq_socket (ctx, ZMQ_REP));
    CHECK (zmq_bind (rep, endpoint));

    void *req;
    CHECK_PTR (req = zmq_socket (ctx, ZMQ_REQ));
    CHECK (zmq_connect (req, endpoint));

    char buf[64];
    for (int i = 0; i < rounds; i++) {
        char request[32];
        snprintf (request, sizeof request, "ping %d", i);
        CHECK (zmq_send (req, request, strlen (request), 0));

        int n;
        CHECK (n = zmq_recv (rep, buf, sizeof buf - 1, 0));
        buf[n] = '\0';
        printf ("REP got: %s\n", buf);

        char reply[32];
        snprintf (reply, sizeof reply, "pong %d", i);
        CHECK (zmq_send (rep, reply, strlen (reply), 0));

        CHECK (n = zmq_recv (req, buf, sizeof buf - 1, 0));
        buf[n] = '\0';
        printf ("REQ got: %s\n", buf);

        if (strcmp (buf, reply) != 0) {
            fprintf (stderr, "unexpected reply\n");
            return 1;
        }
    }

    CHECK (zmq_close (req));
    CHECK (zmq_close (rep));
    CHECK (zmq_ctx_term (ctx));
    printf ("OK: %d round trips\n", rounds);
    return 0;
}
