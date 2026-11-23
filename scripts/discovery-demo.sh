#!/bin/bash
# meshd processes on one Mac discovering each other over lo0 by IPv6 link-local
# multicast with only the trust list (docs/adr/0007): a, b, c discover, relay,
# survive SIGKILL of one and rejoin after restart. d is limited to one neighbour;
# e dials d statically and d refuses it and logs the refusal.
set -u
M=${MESHD:-target/debug/meshd}
D=$(mktemp -d "${TMPDIR:-/tmp}/discovery-demo.XXXXXX")
BEACON=${BEACON_PORT:-7790}
for n in a b c d e; do head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > $D/$n.seed; done
T=$(for n in a b c d e; do $M id $D/$n.seed; done | paste -sd, -)
start() {
  local n=$1 port=$2 fd=$3; shift 3
  rm -f $D/$n.in; mkfifo $D/$n.in
  $M run --seed-file $D/$n.seed --port $port --trust $T "$@" < $D/$n.in >> $D/$n.out 2>&1 &
  echo $! > $D/$n.pid
  eval "exec $fd>$D/$n.in"; eval "FD_$n=$fd"
}
lo0() { start "$@" --interface lo0 --beacon-port $BEACON; }
say() { local n=$1; shift; eval "echo \"\$*\" >&\$FD_$n"; }
lo0 a 7201 3; lo0 b 7202 4; lo0 c 7203 5
sleep 4
for n in a b c; do say $n status; done; sleep 0.5
say a "send $($M id $D/c.seed) hello-from-a"; sleep 0.5
echo "[demo] kill -9 b"; kill -9 $(cat $D/b.pid); sleep 6
say a status; sleep 0.3
echo "[demo] restart b"; lo0 b 7202 4; sleep 4
for n in a b c; do say $n status; done; sleep 0.5
say c "send $($M id $D/b.seed) hello-after-restart"; sleep 0.5
echo "[demo] start d with --max-neighbors 1, then e dialing d statically"
lo0 d 7204 6 --max-neighbors 1; sleep 4
start e 7205 7 --no-discovery --dial "[::1]:7204"; sleep 20
for n in d e; do say $n status; done; sleep 0.5
for n in a b c d e; do echo "=== $n ($($M id $D/$n.seed | cut -c1-8))"; cat $D/$n.out; done
for n in a b c d e; do kill $(cat $D/$n.pid) 2>/dev/null; done
rm -rf $D
