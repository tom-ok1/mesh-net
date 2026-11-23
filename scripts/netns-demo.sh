#!/bin/bash
# ADR 0007 Done 6 (Linux, run as root): five meshd in network namespaces on three
# bridged segments, discovering by IPv6 link-local multicast with only the trust list.
#
#   seg1: a b c     seg2: b c d     seg3: d e
#
# b and c are dual-homed between seg1 and seg2, d between seg2 and seg3. Every node
# reaches every other through them. Then b's seg2 leg goes down: a still reaches d and
# e through c. It comes back and b relinks on seg2.
#
# On a Mac, run it in Docker Desktop's Linux VM with a Linux meshd:
#   docker run --rm -v "$PWD":/src -w /src -e CARGO_TARGET_DIR=/src/target/linux \
#     rust:1-bookworm cargo build -p meshd
#   printf 'FROM rust:1-bookworm\nRUN apt-get update && apt-get install -y iproute2\n' \
#     | docker build -t mesh-net/netns-demo:local -
#   docker run --rm --privileged -v "$PWD":/src -w /src -e MESHD=target/linux/debug/meshd \
#     -e TMPDIR=/tmp mesh-net/netns-demo:local bash scripts/netns-demo.sh
set -u
M=$(realpath "${MESHD:-target/debug/meshd}")
D=$(mktemp -d "${TMPDIR:-/tmp}/netns-demo.XXXXXX")
NODES="a b c d e"
declare -A SEGS=([a]="1" [b]="1 2" [c]="1 2" [d]="2 3" [e]="3")
SW=mesh-sw

cleanup() {
  for n in $NODES; do [ -f $D/$n.pid ] && kill $(cat $D/$n.pid) 2>/dev/null; done
  for n in $NODES; do ip netns del mesh-$n 2>/dev/null; done
  ip netns del $SW 2>/dev/null
  rm -rf $D
}
trap cleanup EXIT

ip netns add $SW
for s in 1 2 3; do
  ip -n $SW link add br$s type bridge
  ip -n $SW link set br$s up
done
for n in $NODES; do
  ip netns add mesh-$n
  ip netns exec mesh-$n sysctl -qw net.ipv6.conf.all.disable_ipv6=0 net.ipv6.conf.default.disable_ipv6=0
  ip netns exec mesh-$n sysctl -qw net.ipv6.conf.all.accept_dad=0 net.ipv6.conf.default.accept_dad=0
  ip -n mesh-$n link set lo up
  for s in ${SEGS[$n]}; do
    ip link add $n-s$s type veth peer name sw-$n-$s
    ip link set $n-s$s netns mesh-$n
    ip link set sw-$n-$s netns $SW
    ip -n $SW link set sw-$n-$s master br$s
    ip -n $SW link set sw-$n-$s up
    ip -n mesh-$n link set $n-s$s up
  done
done
sleep 2

for n in $NODES; do head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > $D/$n.seed; done
T=$(for n in $NODES; do $M id $D/$n.seed; done | paste -sd, -)
id() { $M id $D/$1.seed; }
fd=3
for n in $NODES; do
  mkfifo $D/$n.in
  ip netns exec mesh-$n $M run --seed-file $D/$n.seed --trust $T < $D/$n.in >> $D/$n.out 2>&1 &
  echo $! > $D/$n.pid
  eval "exec $fd>$D/$n.in"; eval "FD_$n=$fd"; fd=$((fd + 1))
done
say() { local n=$1; shift; eval "echo \"\$*\" >&\$FD_$n"; }

sleep 6
for n in $NODES; do say $n status; done; sleep 0.5
say a "send $(id e) a-to-e-over-three-segments"; sleep 0.5
say e "send $(id a) e-to-a"; sleep 0.5

echo "[demo] b's seg2 leg down"
ip -n mesh-b link set b-s2 down
sleep 8
say a status; say b status; sleep 0.3
say a "send $(id e) a-to-e-around-b"; sleep 0.5

echo "[demo] b's seg2 leg up"
ip -n mesh-b link set b-s2 up
sleep 8
for n in $NODES; do say $n status; done; sleep 0.5

for n in $NODES; do echo "=== $n ($(id $n | cut -c1-8)) on seg ${SEGS[$n]}"; cat $D/$n.out; done
