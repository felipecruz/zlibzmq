#!/bin/sh
# SPDX-License-Identifier: MPL-2.0
# Build czmq from source against an installed zlibzmq and run its selftests.
#
#   downstream/czmq.sh <zlibzmq-prefix> <work-dir> [test names...]
#
# Run through `zig build czmq`. Needs git, cmake, a C compiler, perl (for the
# per-test watchdog) and network access for czmq. With no test names, runs
# every stable selftest.
set -eu
# zig build only shows a step's stderr.
exec 1>&2

CZMQ_REPO=${CZMQ_REPO:-https://github.com/zeromq/czmq.git}
# czmq's last release (v4.2.1) is from 2020; pin a master commit instead.
CZMQ_REF=${CZMQ_REF:-b669c7eb60cb8f587071ac6ece7cd68d30ac4017}

# Selftests expected to fail until zlibzmq grows the feature: test name,
# then the option czmq's assertion must name, then why. A listed test that
# passes, or fails some other way, fails the run.
xfail="
zauth   ZMQ_PLAIN_SERVER (PLAIN, Phase 5)
zproxy  ZMQ_PLAIN_SERVER (PLAIN, Phase 5)
zsock   ZMQ_SOCKS_PROXY (SOCKS5, Phase 6)
"

prefix=$(cd "$1" && pwd -P)
work=$2
shift 2

# czmq's zactor.c calls pthread_setname_np without defining _GNU_SOURCE,
# which newer GCCs reject (implicit declaration) whatever the libzmq.
case $(uname -s) in
Darwin) lib=$prefix/lib/libzmq.dylib cflags= ;;
*) lib=$prefix/lib/libzmq.so cflags=-D_GNU_SOURCE ;;
esac

rm -rf "$work"
mkdir -p "$work/src"
cd "$work"

git -C src init -q
git -C src fetch -q --depth 1 "$CZMQ_REPO" "$CZMQ_REF"
git -C src -c advice.detachedHead=false checkout -q FETCH_HEAD

# Point CMake at zlibzmq only: no pkg-config (it would find a system
# libzmq), and no optional dependencies (their include directories could
# carry a system zmq.h).
PKG_CONFIG_LIBDIR=/nonexistent cmake -S src -B build -DCMAKE_BUILD_TYPE=Release \
    -DENABLE_DRAFTS=OFF -DCMAKE_C_FLAGS="$cflags" \
    -Dlibzmq_INCLUDE_DIRS="$prefix/include" -Dlibzmq_LIBRARIES="$lib" \
    -DCMAKE_BUILD_RPATH="$prefix/lib" \
    -DCZMQ_WITH_UUID=OFF -DCZMQ_WITH_SYSTEMD=OFF -DCZMQ_WITH_LZ4=OFF \
    -DCZMQ_WITH_LIBCURL=OFF -DCZMQ_WITH_NSS=OFF -DCZMQ_WITH_LIBMICROHTTPD=OFF \
    > cmake.log || { cat cmake.log; exit 1; }
cmake --build build -j 4 > build.log 2>&1 || { cat build.log; exit 1; }
cd build

# Make sure the selftest resolves libzmq from the zlibzmq prefix.
case $(uname -s) in
Darwin) loaded=$(DYLD_PRINT_LIBRARIES=1 ./czmq_selftest --number 2>&1 | grep -o '/[^ ]*libzmq[^ /]*$' || true) ;;
*) loaded=$(ldd ./czmq_selftest | awk '/libzmq/ {print $3}') ;;
esac
echo "loaded: $loaded"
case $(cd "$(dirname "$loaded")" 2>/dev/null && pwd -P) in
"$prefix/lib") ;;
*) echo "libzmq was not loaded from $prefix"; exit 1 ;;
esac

tests=$*
[ -n "$tests" ] || tests=$(./czmq_selftest --list | awk '/- stable/ {print $1}')

failed=
for t in $tests; do
    reason=$(echo "$xfail" | awk -v t="$t" '$1 == t {$1 = ""; print substr($0, 2)}')
    # The subshell keeps the shell's "Abort trap" notice out of the output.
    if (perl -e 'alarm 120; exec @ARGV' ./czmq_selftest -t "$t"; exit $?) > "$t.log" 2>&1; then
        if [ -n "$reason" ]; then
            echo "XPASS $t (expected to fail: $reason; remove it from the xfail list)"
            failed="$failed $t"
        else
            echo "ok    $t"
        fi
    elif [ -n "$reason" ] && grep -q "zsock_set_$(echo "${reason%% *}" | sed 's/^ZMQ_//' | tr 'A-Z' 'a-z')" "$t.log"; then
        echo "xfail $t ($reason)"
    else
        echo "FAIL  $t"
        tail -20 "$t.log" | sed 's/^/      /'
        failed="$failed $t"
    fi
done

if [ -n "$failed" ]; then
    echo "czmq selftests failed:$failed"
    exit 1
fi
