#!/bin/bash
# Three meshd processes on 127.0.0.1 in a line a - b - c (static dials, no
# discovery, so c is only reachable through b): a publish at a is delivered at b
# and at c, never at a, and send still works (docs/adr/0005).
set -u
M=${MESHD:-target/debug/meshd}
D=$(mktemp -d "${TMPDIR:-/tmp}/flood-demo.XXXXXX")
for n in a b c; do head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > $D/$n.seed; done
T=$(for n in a b c; do $M id $D/$n.seed; done | paste -sd, -)
start() {
  local n=$1 port=$2 fd=$3; shift 3
  rm -f $D/$n.in; mkfifo $D/$n.in
  $M run --seed-file $D/$n.seed --listen 127.0.0.1:$port --trust $T --no-discovery "$@" \
    < $D/$n.in >> $D/$n.out 2>&1 &
  echo $! > $D/$n.pid
  eval "exec $fd>$D/$n.in"; eval "FD_$n=$fd"
}
say() { local n=$1; shift; eval "echo \"\$*\" >&\$FD_$n"; }
start c 7303 5
start b 7302 4 --dial 127.0.0.1:7303
start a 7301 3 --dial 127.0.0.1:7302
sleep 4
for n in a b c; do say $n status; done; sleep 0.5
say a "publish 7 state-from-a"; sleep 0.5
say c "publish 8 state-from-c"; sleep 0.5
say a "send $($M id $D/c.seed) direct-to-c"; sleep 0.5
for n in a b c; do say $n status; done; sleep 0.5
for n in a b c; do echo "=== $n ($($M id $D/$n.seed | cut -c1-8))"; cat $D/$n.out; done
for n in a b c; do kill $(cat $D/$n.pid) 2>/dev/null; done
rm -rf $D
