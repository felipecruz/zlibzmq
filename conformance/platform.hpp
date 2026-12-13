/* SPDX-License-Identifier: MPL-2.0 */
/* platform.hpp used when compiling upstream libzmq tests against zlibzmq. */

#ifndef __ZMQ_PLATFORM_HPP_INCLUDED__
#define __ZMQ_PLATFORM_HPP_INCLUDED__

#if defined(__APPLE__)
#define ZMQ_HAVE_OSX 1
#define ZMQ_IOTHREAD_POLLER_USE_KQUEUE 1
#elif defined(__linux__)
#define ZMQ_HAVE_LINUX 1
#define ZMQ_HAVE_VSOCK 1
#define ZMQ_IOTHREAD_POLLER_USE_EPOLL 1
#define ZMQ_HAVE_EVENTFD 1
#else
#error "zlibzmq supports macOS and Linux only"
#endif

#define ZMQ_POLL_BASED_ON_POLL 1
#define ZMQ_HAVE_PPOLL 1
#define ZMQ_HAVE_IPC 1
#define ZMQ_HAVE_CURVE 1
#define ZMQ_HAVE_WS 1
#define ZMQ_HAVE_UIO 1
#define ZMQ_HAVE_IFADDRS 1
#define ZMQ_HAVE_SO_KEEPALIVE 1
#define HAVE_FORK 1
#define HAVE_CLOCK_GETTIME 1
#define HAVE_MKDTEMP 1
#define ZMQ_USE_CV_IMPL_PTHREADS 1

#endif
