/* SPDX-License-Identifier: MPL-2.0 */
/* Throughput over a transport, like libzmq's local_thr/remote_thr pair,
 * with the same PUSH/PULL loops and output, but the sender stays until the
 * receiver confirms it got every message (over a REQ/REP side channel).
 * libzmq's remote_thr exits right after zmq_ctx_term, which only waits
 * until the messages left the socket, not until they arrived: on a fast
 * loopback a few percent are still in flight and lost, and local_thr then
 * waits forever.
 *
 *   thr recv <data-endpoint> <ack-endpoint> <message-size> <message-count>
 *   thr send <data-endpoint> <ack-endpoint> <message-size> <message-count>
 *
 * The receiver binds both endpoints and prints "mean throughput: N [msg/s]".
 */

#include <zmq.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* From zmq_utils.h, which libzmq's own zmq.h no longer pulls in. */
void *zmq_stopwatch_start (void);
unsigned long zmq_stopwatch_stop (void *watch_);

#define CHECK(expr)                                                            \
    do {                                                                       \
        if ((expr) == -1) {                                                    \
            fprintf (stderr, "%s failed: %s\n", #expr, zmq_strerror (zmq_errno ()));\
            exit (1);                                                          \
        }                                                                      \
    } while (0)

int main (int argc, char *argv[])
{
    if (argc != 6 || (strcmp (argv[1], "recv") != 0 && strcmp (argv[1], "send") != 0)) {
        fprintf (stderr, "usage: thr recv|send <data-endpoint> <ack-endpoint> "
                         "<message-size> <message-count>\n");
        return 2;
    }
    const int receiver = strcmp (argv[1], "recv") == 0;
    const char *data_ep = argv[2], *ack_ep = argv[3];
    const size_t size = (size_t) atoi (argv[4]);
    const long count = atol (argv[5]);

    void *ctx = zmq_ctx_new ();
    void *data = zmq_socket (ctx, receiver ? ZMQ_PULL : ZMQ_PUSH);
    void *ack = zmq_socket (ctx, receiver ? ZMQ_REP : ZMQ_REQ);
    zmq_msg_t msg;
    char reply[8];

    if (receiver) {
        CHECK (zmq_bind (data, data_ep));
        CHECK (zmq_bind (ack, ack_ep));
        CHECK (zmq_msg_init (&msg));
        /* Timed from the first message, as local_thr does. */
        CHECK (zmq_msg_recv (&msg, data, 0));
        void *watch = zmq_stopwatch_start ();
        for (long i = 1; i < count; i++) {
            CHECK (zmq_msg_recv (&msg, data, 0));
            if (zmq_msg_size (&msg) != size) {
                fprintf (stderr, "message of incorrect size received\n");
                return 1;
            }
        }
        const unsigned long elapsed = zmq_stopwatch_stop (watch);
        CHECK (zmq_msg_close (&msg));
        CHECK (zmq_recv (ack, reply, sizeof reply, 0));
        CHECK (zmq_send (ack, "ok", 2, 0));
        const double throughput = elapsed ? (double) count / elapsed * 1000000 : 0;
        printf ("message size: %d [B]\n", (int) size);
        printf ("message count: %ld\n", count);
        printf ("mean throughput: %d [msg/s]\n", (int) throughput);
        printf ("mean throughput: %.3f [Mb/s]\n", throughput * size * 8 / 1000000);
    } else {
        CHECK (zmq_connect (data, data_ep));
        CHECK (zmq_connect (ack, ack_ep));
        for (long i = 0; i < count; i++) {
            CHECK (zmq_msg_init_size (&msg, size));
            CHECK (zmq_msg_send (&msg, data, 0));
        }
        /* Stay until the receiver has everything. */
        CHECK (zmq_send (ack, "done", 4, 0));
        CHECK (zmq_recv (ack, reply, sizeof reply, 0));
    }
    zmq_close (ack);
    zmq_close (data);
    zmq_ctx_term (ctx);
    return 0;
}
