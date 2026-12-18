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

. "$(dirname "$0")/czmq-build.sh"

# Selftests expected to fail until zlibzmq grows the feature: test name,
# then the option czmq's assertion must name, then why. A listed test that
# passes, or fails some other way, fails the run.
xfail="
"

prefix=$(cd "$1" && pwd -P)
work=$2
shift 2

rm -rf "$work"
mkdir -p "$work"
czmq_build "$prefix" "$work"
cd "$work/build"

# Make sure the selftest resolves libzmq from the zlibzmq prefix.
check_loaded ./czmq_selftest zmq "$prefix/lib"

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
