/* SPDX-License-Identifier: MPL-2.0 */
/* The few libzmq internals test_security_curve links against: it builds
 * its own CURVE commands with libsodium through src/curve_client_tools.hpp,
 * whose asserts call zmq_abort, and brackets that with random_open/close. */
#include <sodium.h>
#include <stdio.h>
#include <stdlib.h>

namespace zmq
{
void zmq_abort (const char *errmsg_)
{
    fprintf (stderr, "%s\n", errmsg_);
    abort ();
}

void random_open ()
{
    if (sodium_init () < 0)
        zmq_abort ("sodium_init failed");
}

void random_close ()
{
}
}
