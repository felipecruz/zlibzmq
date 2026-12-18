#!/bin/sh
# SPDX-License-Identifier: MPL-2.0
# Build pyzmq from source against an installed zlibzmq and run its test suite.
#
#   downstream/pyzmq.sh <zlibzmq-prefix> <work-dir> [pytest args...]
#
# Run through `zig build pyzmq`. Needs git, python3 (with venv) and network
# access for pyzmq and its build/test dependencies. Tests that need CURVE or
# the draft API skip themselves (zmq.has("curve") is false).
set -eu
# zig build only shows a step's stderr, and only pytest's stdout says what failed.
exec 1>&2

PYZMQ_REPO=${PYZMQ_REPO:-https://github.com/zeromq/pyzmq.git}
PYZMQ_REF=${PYZMQ_REF:-v27.3.0}

prefix=$(cd "$1" && pwd -P)
work=$2
shift 2

rm -rf "$work"
mkdir -p "$work"
cd "$work"

git -c advice.detachedHead=false clone -q --depth 1 --branch "$PYZMQ_REF" "$PYZMQ_REPO" src

python3 -m venv venv
venv/bin/python -m pip install -q --upgrade pip
ZMQ_PREFIX=$prefix PYZMQ_NO_BUNDLE=ON venv/bin/python -m pip install -q ./src
venv/bin/python -m pip install -q pytest pytest-asyncio pytest-rerunfailures pytest-timeout tornado

# pytest-rerunfailures honours pyzmq's @mark.flaky (e.g. test_retry_poll,
# whose EINTR retry truncates its clock to whole seconds).
# The tests must not run from the source tree: its unbuilt zmq/ package
# would shadow the installed one.
cp -R src/tests src/pytest.ini .
venv/bin/python - "$prefix" <<'EOF'
import os, sys, zmq
from zmq.backend.cython import _zmq
prefix = os.path.realpath(sys.argv[1])
print(f"pyzmq {zmq.__version__} on libzmq {zmq.zmq_version()} (curve={zmq.has('curve')}, draft={zmq.has('draft')})")
# Make sure the extension resolved libzmq from the zlibzmq prefix, not a
# system libzmq picked up by accident.
libs = [l.split()[-1] for l in open("/proc/self/maps")] if os.path.exists("/proc/self/maps") else None
if libs is None:
    import ctypes, ctypes.util
    dyld = ctypes.CDLL(None)
    dyld._dyld_image_count.restype = ctypes.c_uint32
    dyld._dyld_get_image_name.restype = ctypes.c_char_p
    libs = [dyld._dyld_get_image_name(i).decode() for i in range(dyld._dyld_image_count())]
zmqlibs = {os.path.realpath(l) for l in libs if "libzmq" in os.path.basename(l)}
print("loaded:", *sorted(zmqlibs))
if not zmqlibs or not all(l.startswith(prefix + os.sep) for l in zmqlibs):
    sys.exit(f"libzmq was not loaded from {prefix}")
EOF
# test_curve_keygen_secret passes a random Z85 secret as `--secret <key>`;
# one key in 85 starts with "-", which argparse takes for an option, so
# the subprocess exits with a usage error whatever the libzmq. This plugin
# marks it flaky like pyzmq's own flaky tests (retried; a real failure
# fails every time).
cat > zlibzmq_flaky.py <<'PY'
import pytest

def pytest_collection_modifyitems(items):
    for item in items:
        if item.nodeid.endswith("test_curve_keygen.py::test_curve_keygen_secret"):
            item.add_marker(pytest.mark.flaky(reruns=3))
PY
PYTHONPATH=. exec venv/bin/python -m pytest tests -p no:cacheprovider -p zlibzmq_flaky --timeout=120 -q -rfE "$@"
