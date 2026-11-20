#!/usr/bin/env bash
# Installs the harness tools in Claude Code cloud sessions. Local machines use
# `cargo xtask` directly and get a clear error if a tool is missing.
set -euo pipefail

if [ "${CLAUDE_CODE_REMOTE:-}" != "true" ]; then
  exit 0
fi

cd "$CLAUDE_PROJECT_DIR"

if ! command -v ast-grep >/dev/null 2>&1; then
  npm install -g @ast-grep/cli >/dev/null 2>&1 || cargo install --locked ast-grep >/dev/null 2>&1
fi
for tool in cargo-nextest cargo-deny; do
  if ! cargo "${tool#cargo-}" --version >/dev/null 2>&1; then
    cargo install --locked "$tool" >/dev/null 2>&1
  fi
done

git config core.hooksPath .githooks
cargo build --quiet --package xtask
