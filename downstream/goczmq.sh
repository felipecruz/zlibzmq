#!/bin/sh
# SPDX-License-Identifier: MPL-2.0
# Build czmq from source against an installed zlibzmq, then run goczmq's
# test suite (cgo) over both.
#
#   downstream/goczmq.sh <zlibzmq-prefix> <work-dir> stable|draft [go test -run regexp]
#
# Run through `zig build goczmq`. Needs what czmq.sh needs, plus Go and
# libsodium (goczmq links it through pkg-config) and network access for
# goczmq and its Go modules. "draft" builds czmq with its drafts and goczmq
# with its draft tag (SERVER, CLIENT, RADIO, DISH, SCATTER, GATHER).
set -eu
# zig build only shows a step's stderr.
exec 1>&2

. "$(dirname "$0")/czmq-build.sh"

GOCZMQ_REPO=${GOCZMQ_REPO:-https://github.com/zeromq/goczmq.git}
# goczmq's last release (v4.2.2) predates czmq's master; pin a commit.
GOCZMQ_REF=${GOCZMQ_REF:-4e50cfc0edc9f02f25eb3b1f6948f0db93749a9b}

prefix=$(cd "$1" && pwd -P)
rm -rf "$2"
mkdir -p "$2"
work=$(cd "$2" && pwd -P)
mode=$3
shift 3
case $mode in
stable) drafts=OFF tags= ;;
draft) drafts=ON tags=draft ;;
*) echo "mode must be stable or draft, not $mode"; exit 2 ;;
esac

czmq_build "$prefix" "$work/czmq" "$drafts"

mkdir -p "$work/src"
git -C "$work/src" init -q
git -C "$work/src" fetch -q --depth 1 "$GOCZMQ_REPO" "$GOCZMQ_REF"
git -C "$work/src" -c advice.detachedHead=false checkout -q FETCH_HEAD

# cgo asks pkg-config for libczmq, libzmq and libsodium: describe the first
# two here, ahead of anything on the system, and take libsodium from there.
mkdir -p "$work/pkgconfig"
cat > "$work/pkgconfig/libzmq.pc" <<PC
Name: libzmq
Description: zlibzmq
Version: 4.3.6
Cflags: -I$prefix/include
Libs: -L$prefix/lib -Wl,-rpath,$prefix/lib -lzmq
PC
czmq_dir=$(dirname "$czmq_lib")
cat > "$work/pkgconfig/libczmq.pc" <<PC
Name: libczmq
Description: czmq built against zlibzmq
Version: 4.2.2
Cflags: -I$czmq_include $([ "$drafts" = ON ] && echo -DCZMQ_BUILD_DRAFT_API -DZMQ_BUILD_DRAFT_API)
Libs: -L$czmq_dir -Wl,-rpath,$czmq_dir -lczmq
PC
pkg-config --exists libsodium || { echo "goczmq needs libsodium's pkg-config file"; exit 1; }
export PKG_CONFIG_PATH="$work/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"

# Keep Go's module and build caches out of the home directory.
export GOPATH="$work/go" GOCACHE="$work/go-cache" GOFLAGS=-modcacherw
cd "$work/src"
go test -c -tags "$tags" -o goczmq.test . > "$work/go-build.log" 2>&1 || { cat "$work/go-build.log"; exit 1; }

# Make sure the test binary resolves libzmq from the zlibzmq prefix and czmq
# from the one just built.
check_loaded ./goczmq.test zmq "$prefix/lib"
check_loaded ./goczmq.test czmq "$czmq_dir"

run=
[ $# -eq 0 ] || run="-test.run=$1"
# Tests that hang with libzmq too (4.3.5, macOS: within a few runs). After
# polling, they send on a client the server rejected (NULL against CURVE, or
# a certificate zauth denies). Whether that client still has a pipe is a
# race: if it reads the server's greeting or ERROR before the connection
# drops, its session ends on a protocol error and takes the pipe with it,
# so the send blocks forever; if the drop comes first, it reconnects.
# TestProxy checks that nothing gets through after Proxy.Pause(), but
# Pause() only sends PAUSE without waiting for zproxy's reply, so the next
# message can be forwarded before the proxy reads the command (fails 46 of
# 300 runs with libzmq 4.3.5, macOS).
skip='^(TestAuthCurveAllow(Any|Certificate)|TestProxy)$'
# Go ignores SIGALRM, so no perl watchdog: -test.timeout panics with every
# goroutine's stack instead.
./goczmq.test -test.v -test.count=1 -test.timeout=10m -test.skip="$skip" $run > "$work/go-test.log" 2>&1 && status=0 || status=$?
grep -E '^(--- |ok|FAIL|PASS|panic)' "$work/go-test.log" | grep -v '^--- PASS' || true
# What the failing tests reported (t.Error and friends).
grep -E '^ +[A-Za-z0-9_]+_test\.go:[0-9]+: ' "$work/go-test.log" || true
echo "$(grep -c '^--- PASS' "$work/go-test.log") passed, $(grep -c '^--- FAIL' "$work/go-test.log") failed, $(./goczmq.test -test.list "$skip" | grep -c '^Test') skipped ($skip)"
if [ $status -ne 0 ]; then
    tail -40 "$work/go-test.log"
    echo "goczmq tests failed (exit $status)"
    exit 1
fi
