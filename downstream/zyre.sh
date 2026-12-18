#!/bin/sh
# SPDX-License-Identifier: MPL-2.0
# Build czmq and then zyre from source against an installed zlibzmq and run
# zyre's selftests.
#
#   downstream/zyre.sh <zlibzmq-prefix> <work-dir> stable|draft [test names...]
#
# Run through `zig build zyre`. Needs what czmq.sh needs. Both are built
# with their drafts: zyre's add its private classes' selftests (zre_msg,
# zyre_peer, zyre_group, zyre_election, zyre_node), and czmq's the zgossip
# commands zyre's CURVE gossip sends (SET SECRETKEY, UNPUBLISH...), whether
# or not zlibzmq has its draft API (the third argument). With no test names,
# runs them all.
set -eu
# zig build only shows a step's stderr.
exec 1>&2

. "$(dirname "$0")/czmq-build.sh"

ZYRE_REPO=${ZYRE_REPO:-https://github.com/zeromq/zyre.git}
# zyre's last release (v2.0.1) is from 2020; pin a master commit instead.
ZYRE_REF=${ZYRE_REF:-f7167698e27416c896b8cf522db9ecb6a3616ca1}

prefix=$(cd "$1" && pwd -P)
rm -rf "$2"
mkdir -p "$2"
work=$(cd "$2" && pwd -P)
mode=$3
shift 3
case $mode in
stable) zmq_drafts=OFF ;;
draft) zmq_drafts=ON ;;
*) echo "mode must be stable or draft, not $mode"; exit 2 ;;
esac

czmq_build "$prefix" "$work/czmq" ON "$zmq_drafts"

mkdir -p "$work/src"
git -C "$work/src" init -q
git -C "$work/src" fetch -q --depth 1 "$ZYRE_REPO" "$ZYRE_REF"
git -C "$work/src" -c advice.detachedHead=false checkout -q FETCH_HEAD

PKG_CONFIG_LIBDIR=/nonexistent cmake -S "$work/src" -B "$work/build" -DCMAKE_BUILD_TYPE=Release \
    -DENABLE_DRAFTS=ON -DCMAKE_C_FLAGS="$cflags" \
    -Dlibzmq_INCLUDE_DIRS="$prefix/include" -Dlibzmq_LIBRARIES="$zmq_lib" \
    -Dczmq_INCLUDE_DIRS="$czmq_include" -Dczmq_LIBRARIES="$czmq_lib" \
    -DCMAKE_BUILD_RPATH="$prefix/lib;$work/czmq/build" \
    > "$work/cmake.log" || { cat "$work/cmake.log"; exit 1; }
cmake --build "$work/build" -j 4 > "$work/build.log" 2>&1 || { cat "$work/build.log"; exit 1; }
cd "$work/build"

# Make sure the selftest resolves libzmq from the zlibzmq prefix, and czmq
# from the one just built.
check_loaded ./zyre_selftest zmq "$prefix/lib"
check_loaded ./zyre_selftest czmq "$work/czmq/build"

tests=$*
[ -n "$tests" ] || tests=$(./zyre_selftest --list | awk '/ - (stable|draft)/ && $1 != "private_classes" {print $1}')

failed=
for t in $tests; do
    # The subshell keeps the shell's "Abort trap" notice out of the output.
    if (perl -e 'alarm 300; exec @ARGV' ./zyre_selftest -t "$t"; exit $?) > "$t.log" 2>&1; then
        # zgossip logs the commands it does not know instead of failing.
        if grep -q "unknown zgossip method" "$t.log"; then
            echo "FAIL  $t (czmq without its drafts?)"
            grep "unknown zgossip method" "$t.log" | sort -u | sed 's/^/      /'
            failed="$failed $t"
        else
            echo "ok    $t"
        fi
    else
        echo "FAIL  $t"
        tail -20 "$t.log" | sed 's/^/      /'
        failed="$failed $t"
    fi
done

if [ -n "$failed" ]; then
    echo "zyre selftests failed:$failed"
    exit 1
fi
