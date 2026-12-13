#!/bin/sh
# Builds the reference C libzmq with what the distribution packages leave
# out: the draft API, WebSocket (ws://) and WSS on GnuTLS, CURVE on
# libsodium. Interop against it covers the draft socket types, ws, wss and
# udp.
#
#   build-libzmq-ref.sh <libzmq-source> <install-prefix>
#
# Needs cmake, a C++ compiler, GnuTLS and libsodium (Debian/Ubuntu:
# libgnutls28-dev libsodium-dev; Homebrew: gnutls libsodium).
set -eu
src=$1
prefix=$2
build=$(mktemp -d)
cmake -S "$src" -B "$build" -DCMAKE_BUILD_TYPE=Release \
    -DENABLE_DRAFTS=ON -DENABLE_WS=ON -DWITH_TLS=ON \
    -DENABLE_CURVE=ON -DWITH_LIBSODIUM=ON \
    -DBUILD_TESTS=OFF -DBUILD_STATIC=OFF -DWITH_DOCS=OFF \
    -DCMAKE_INSTALL_PREFIX="$prefix" > "$build/cmake.log" ||
    { cat "$build/cmake.log"; exit 1; }
grep -q "Enable WSS transport" "$build/cmake.log" || { echo "GnuTLS not found: no wss://"; cat "$build/cmake.log"; exit 1; }
cmake --build "$build" -j 4 > "$build/build.log" 2>&1 || { tail -50 "$build/build.log"; exit 1; }
cmake --install "$build" > /dev/null
rm -rf "$build"
echo "installed libzmq (drafts, ws, wss, curve) in $prefix"
