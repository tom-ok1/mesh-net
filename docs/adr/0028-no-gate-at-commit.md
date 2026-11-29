# 0028: No gate at commit; CI gates pull requests and main

Status: proposed. Amends ADR 0020 (the git `pre-commit` hook running `cargo xtask
check`) and ADR 0025 (a commit on `main` gated by `check`).

## Context

ADR 0020 made every commit that staged anything but Markdown run `cargo xtask
check`. ADR 0025 trimmed `check` to about 90 s with nothing to rebuild, and several
minutes after a change, on the owner's machine. Committing in small steps therefore
costs minutes per commit, while the CI workflow already runs the whole `cargo xtask
ci` on every pull request and on every push to `main`.

The commit hook also had two practical problems. It cannot run inside the agent
sandbox, because some tests bind sockets. Commits are SSH-signed, so they already
have to be made outside the sandbox, and the gate made each of those commits slow.

## Decision

- No git hook runs a gate. `.githooks/pre-commit`, `cargo xtask pre-commit` and
  `cargo xtask install-git-hooks` are removed. The cloud session start script no
  longer sets `core.hooksPath`.
- CI is the gate: `.github/workflows/ci.yml` runs `cargo xtask ci` on every pull
  request and every push to `main`, unchanged.
- The Claude Code Stop hook still runs `cargo xtask lint` and nothing else.
- `cargo xtask check` keeps its contents and stays the local definition of done
  (AGENTS.md). It runs when you ask for it, not when you commit.

## Consequences

- A commit, on `main` included, can break tests. On a pull request CI finds it
  before merge. On a direct push to `main` CI finds it after the push.
- Committing no longer waits for the tests.
- Nothing forces `check` to run before a push. The definition of done in AGENTS.md
  still asks for it, with evidence.

## Enforced by

- `.github/workflows/ci.yml`: `cargo xtask ci` on `pull_request` and on `push` to
  `main`.
- Nothing enforces that `check` runs before a push. Accepted.
