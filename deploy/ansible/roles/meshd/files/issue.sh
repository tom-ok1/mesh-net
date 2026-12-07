#!/bin/sh
# Puts the record of one node in the issuer's ledger unless the ledger already holds
# it, and prints which it did: "held" or "issued". meshd's own rules refuse a key the
# ledger shows under another node, and another key for a node it holds; this script
# rotates nothing.
#
# usage: issue.sh <meshd> <issuer seed file> <mesh> <ledger> <node> <key> <revision>
#
# meshd signs a record deterministically, so the record issued against an empty
# scratch ledger is the very line the ledger holds when it holds it. Issuing against
# the ledger itself would append that line a second time.
set -eu

meshd=$1 issuer_seed=$2 mesh=$3 ledger=$4 node=$5 key=$6 revision=$7

record() {
    "$meshd" issue --issuer-seed-file "$issuer_seed" --mesh "$mesh" --node "$node" \
        --key "$key" --revision "$revision" --ledger "$1"
}

scratch=$(mktemp "${TMPDIR:-/tmp}/meshd-issue.XXXXXX")
trap 'rm -f "$scratch"' EXIT

wanted=$(record "$scratch")
if [ -f "$ledger" ] && grep -qxF "$wanted" "$ledger"; then
    echo held
else
    record "$ledger" >/dev/null
    echo issued
fi
