#!/usr/bin/env bash
set -euo pipefail
dir="$(cd "$(dirname "$0")/.." && pwd)/references"
mkdir -p "$dir"
curl -fsSL https://microsoft.github.io/rust-guidelines/agents/all.txt -o "$dir/all.txt"
wc -c "$dir/all.txt"
