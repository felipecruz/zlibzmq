#!/bin/sh
# SPDX-License-Identifier: MPL-2.0
# Runs libzmq's perf tools (perf/*.cpp in the libzmq checkout), built once
# against zlibzmq and once against the reference C libzmq, and prints the
# median of a few runs of each, side by side.
#
#   compare.sh <zlibzmq-bin-dir> <libzmq-bin-dir> [runs]
#
# `zig build perf -Doptimize=ReleaseFast` builds both sets and runs this.
# Latency is the average round trip / 2 in microseconds (lower is better);
# throughput is messages per second (higher is better).
set -eu
# Decimal points, whatever the locale.
export LC_ALL=C
ours=$1
theirs=$2
runs=${3:-3}
port=$((20000 + $$ % 20000))

# Prints the value of `label` ("average latency" or "mean throughput") from
# one run of a case for the binaries in directory $1.
one_run() {
    dir=$1 label=$2 kind=$3 shift_args=$4
    shift 4
    case $kind in
    inproc)
        tool=$1
        shift
        "$dir/$tool" "$@" ;;
    tcp | ipc)
        # $1 binds (and reports throughput), $2 connects (reports latency).
        bind=$1 connect=$2
        shift 2
        port=$((port + 2))
        if [ "$kind" = tcp ]; then
            ep="tcp://127.0.0.1:$port" ack="tcp://127.0.0.1:$((port + 1))"
        else
            ep="ipc:///tmp/zlibzmq-perf-$$-$port" ack="ipc:///tmp/zlibzmq-perf-$$-$port-ack"
        fi
        # perf/thr takes a second endpoint for its completion handshake.
        if [ "$bind" = "thr recv" ]; then
            "$dir/thr" recv "$ep" "$ack" "$@" > "$tmp/bind.out" &
            pid=$!
            sleep 0.2
            "$dir/thr" send "$ep" "$ack" "$@" > "$tmp/connect.out"
        else
            "$dir/$bind" "$ep" "$@" > "$tmp/bind.out" &
            pid=$!
            sleep 0.2
            "$dir/$connect" "$ep" "$@" > "$tmp/connect.out"
        fi
        wait $pid
        # Bound ipc endpoints leave their socket files behind.
        rm -f "/tmp/zlibzmq-perf-$$-$port" "/tmp/zlibzmq-perf-$$-$port-ack"
        cat "$tmp/bind.out" "$tmp/connect.out" ;;
    esac | awk -v label="$label" -F': ' '$1 == label { split($2, v, " "); print v[1]; exit }'
}

median() {
    sort -n | awk '{ v[NR] = $1 } END { print v[int((NR + 1) / 2)] }'
}

measure() { # dir label kind args...
    i=0
    while [ $i -lt "$runs" ]; do
        one_run "$@"
        i=$((i + 1))
    done | median
}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

printf '| %-30s | %14s | %14s | %8s |\n' "case" "libzmq" "zlibzmq" "ratio"
printf '|%s|%s|%s|%s|\n' "--------------------------------" "----------------" "----------------" "----------"
row() { # name label better kind args...
    name=$1 label=$2 better=$3
    shift 3
    a=$(measure "$theirs" "$label" "$@")
    b=$(measure "$ours" "$label" "$@")
    # ratio > 1: zlibzmq is better.
    r=$(awk -v a="$a" -v b="$b" -v better="$better" 'BEGIN { if (a + 0 == 0 || b + 0 == 0) print "n/a"; else if (better == "low") printf "%.2f", a / b; else printf "%.2f", b / a }')
    printf '| %-30s | %14s | %14s | %8s |\n' "$name" "$a" "$b" "$r"
}

row "inproc latency 1 B [us]" "average latency" low inproc x inproc_lat 1 200000
row "inproc latency 1 KiB [us]" "average latency" low inproc x inproc_lat 1024 200000
row "inproc throughput 64 B [msg/s]" "mean throughput" high inproc x inproc_thr 64 5000000
row "inproc throughput 64 KiB [msg/s]" "mean throughput" high inproc x inproc_thr 65536 100000
row "tcp latency 1 B [us]" "average latency" low tcp x local_lat remote_lat 1 20000
row "tcp throughput 64 B [msg/s]" "mean throughput" high tcp x "thr recv" "thr send" 64 5000000
row "tcp throughput 64 KiB [msg/s]" "mean throughput" high tcp x "thr recv" "thr send" 65536 50000
row "ipc throughput 64 B [msg/s]" "mean throughput" high ipc x "thr recv" "thr send" 64 5000000
row "proxy throughput 64 B [msg/s]" "mean throughput" high inproc x proxy_thr 64 1000000
echo
echo "ratio > 1: zlibzmq is better (median of $runs runs)"
