# SPDX-License-Identifier: MPL-2.0
# Sourced by czmq.sh and zyre.sh: fetches czmq at a pinned commit and
# builds it against an installed zlibzmq.
#
#   czmq_build <zlibzmq-prefix> <dir> [ON|OFF] [ON|OFF]
#
# The third argument is czmq's ENABLE_DRAFTS (default OFF), the fourth
# whether zlibzmq was built with its draft API (default: the third).
# Leaves the sources in <dir>/src and the build in <dir>/build, and sets
# zmq_lib (zlibzmq's shared library), czmq_lib, czmq_include and cflags.

CZMQ_REPO=${CZMQ_REPO:-https://github.com/zeromq/czmq.git}
# czmq's last release (v4.2.1) is from 2020; pin a master commit instead.
CZMQ_REF=${CZMQ_REF:-b669c7eb60cb8f587071ac6ece7cd68d30ac4017}

czmq_build() {
    # czmq's zactor.c calls pthread_setname_np without defining _GNU_SOURCE,
    # which newer GCCs reject (implicit declaration) whatever the libzmq.
    case $(uname -s) in
    Darwin) zmq_lib=$1/lib/libzmq.dylib czmq_lib=$2/build/libczmq.dylib cflags= ;;
    *) zmq_lib=$1/lib/libzmq.so czmq_lib=$2/build/libczmq.so cflags=-D_GNU_SOURCE ;;
    esac
    czmq_include=$2/src/include
    # czmq turns on libzmq's draft API (ZMQ_SERVER, zmq_msg_routing_id...)
    # only through the Cflags of a draft libzmq's pkg-config file, which is
    # bypassed here; without it a draft czmq loses routing ids and groups.
    # With a stable zlibzmq, czmq's own drafts still work without it.
    [ "${4:-${3:-OFF}}" = OFF ] || cflags="$cflags -DZMQ_BUILD_DRAFT_API"

    mkdir -p "$2/src"
    git -C "$2/src" init -q
    git -C "$2/src" fetch -q --depth 1 "$CZMQ_REPO" "$CZMQ_REF"
    git -C "$2/src" -c advice.detachedHead=false checkout -q FETCH_HEAD

    # Point CMake at zlibzmq only: no pkg-config (it would find a system
    # libzmq), and no optional dependencies (their include directories could
    # carry a system zmq.h).
    PKG_CONFIG_LIBDIR=/nonexistent cmake -S "$2/src" -B "$2/build" -DCMAKE_BUILD_TYPE=Release \
        -DENABLE_DRAFTS="${3:-OFF}" -DCMAKE_C_FLAGS="$cflags" \
        -Dlibzmq_INCLUDE_DIRS="$1/include" -Dlibzmq_LIBRARIES="$zmq_lib" \
        -DCMAKE_BUILD_RPATH="$1/lib" \
        -DCZMQ_WITH_UUID=OFF -DCZMQ_WITH_SYSTEMD=OFF -DCZMQ_WITH_LZ4=OFF \
        -DCZMQ_WITH_LIBCURL=OFF -DCZMQ_WITH_NSS=OFF -DCZMQ_WITH_LIBMICROHTTPD=OFF \
        > "$2/cmake.log" || { cat "$2/cmake.log"; exit 1; }
    cmake --build "$2/build" -j 4 > "$2/build.log" 2>&1 || { cat "$2/build.log"; exit 1; }
}

# check_loaded <binary> <library-name> <expected-dir>: fails unless the
# binary resolves lib<library-name> from <expected-dir>.
check_loaded() {
    case $(uname -s) in
    Darwin) loaded=$(DYLD_PRINT_LIBRARIES=1 "$1" --number 2>&1 | grep -o "/[^ ]*lib$2[.][^ /]*\$" || true) ;;
    *) loaded=$(ldd "$1" | awk -v n="lib$2.so" 'index($1, n) == 1 {print $3}') ;;
    esac
    echo "loaded: $loaded"
    case $(cd "$(dirname "$loaded")" 2>/dev/null && pwd -P) in
    "$(cd "$3" && pwd -P)") ;;
    *) echo "lib$2 was not loaded from $3"; exit 1 ;;
    esac
}
