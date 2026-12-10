#!/usr/bin/env bash
# Installs the harness tools in Claude Code cloud sessions. Local machines use
# `cargo xtask` directly and get a clear error if a tool is missing.
#
# The versions are the ones CI pins in .github/actions/setup/action.yml, read from
# there so the two cannot drift. A prebuilt binary is fetched where one is published,
# which takes seconds where `cargo install` compiles for minutes; if that fails, the
# same version is compiled, as it is when the binary fetched does not run or reports
# another version.
set -euo pipefail

if [ "${CLAUDE_CODE_REMOTE:-}" != "true" ]; then
  exit 0
fi

cd "$CLAUDE_PROJECT_DIR"

action=.github/actions/setup/action.yml
pinned() {
  sed -n "s/.*$1@\([0-9][0-9.]*\).*/\1/p" "$action" | head -n 1
}
nextest_version=$(pinned cargo-nextest)
deny_version=$(pinned cargo-deny)
ast_grep_version=$(pinned '@ast-grep\/cli')
for v in nextest_version deny_version ast_grep_version; do
  if [ -z "${!v}" ]; then
    echo "session-start: no ${v%_version} version in $action" >&2
    exit 1
  fi
done

bin="${CARGO_HOME:-$HOME/.cargo}/bin"
mkdir -p "$bin"

# Whether the command after the version prints that version first when asked for it.
# Its output is read whole, not piped, so that no reader leaving early can make a
# tool that prints several lines fail on a closed pipe.
installed() {
  local version=$1 output
  shift
  output=$("$@" --version 2>/dev/null) || return 1
  grep -qwF -- "$version" <<<"${output%%$'\n'*}"
}

# Extracts the binary $2 from the tarball at URL $1 into $bin.
fetch() {
  local url=$1 name=$2 tmp
  tmp=$(mktemp -d)
  if curl -fsSL --retry 3 "$url" | tar xz -C "$tmp"; then
    local found
    found=$(find "$tmp" -type f -name "$name" | head -n 1)
    if [ -n "$found" ]; then
      install -m 0755 "$found" "$bin/$name"
      rm -rf "$tmp"
      return 0
    fi
  fi
  rm -rf "$tmp"
  return 1
}

arch=$(uname -m)

if ! installed "$ast_grep_version" ast-grep; then
  { npm install -g "@ast-grep/cli@$ast_grep_version" >/dev/null 2>&1 &&
    installed "$ast_grep_version" ast-grep; } ||
    cargo install --locked --force --version "$ast_grep_version" ast-grep >/dev/null 2>&1
fi

if ! installed "$nextest_version" cargo nextest; then
  url=""
  [ "$arch" = x86_64 ] && url="https://get.nexte.st/$nextest_version/linux"
  [ "$arch" = aarch64 ] && url="https://get.nexte.st/$nextest_version/linux-arm"
  { [ -n "$url" ] && fetch "$url" cargo-nextest && installed "$nextest_version" cargo nextest; } ||
    cargo install --locked --force --version "$nextest_version" cargo-nextest >/dev/null 2>&1
fi

if ! installed "$deny_version" cargo deny; then
  url="https://github.com/EmbarkStudios/cargo-deny/releases/download/$deny_version/cargo-deny-$deny_version-$arch-unknown-linux-musl.tar.gz"
  { fetch "$url" cargo-deny && installed "$deny_version" cargo deny; } ||
    cargo install --locked --force --version "$deny_version" cargo-deny >/dev/null 2>&1
fi

# What the gates will run is what PATH finds first: an older copy ahead of the one
# installed here fails the session's start instead of passing unnoticed.
for tool in "$ast_grep_version ast-grep" "$nextest_version cargo nextest" "$deny_version cargo deny"; do
  # shellcheck disable=SC2086
  if ! installed $tool; then
    version=${tool%% *}
    command=${tool#* }
    echo "session-start: \`$command --version\` does not report $version, the version CI pins; PATH finds $(command -v "${command// /-}" || echo nothing)" >&2
    exit 1
  fi
done

cargo build --quiet --package xtask
