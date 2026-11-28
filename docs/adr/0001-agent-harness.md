# 0001: Agent harness before code

Status: accepted. Amended by ADR 0020: agent hooks run `cargo xtask lint` on stop, and
the git hook is pre-commit, not pre-push.

## Context

Most code will be written by coding agents (Claude Code primarily, Codex possibly).
Agents copy whatever patterns the codebase already contains, and prose rules are the
weakest form of control: nothing fails when they are ignored.

## Decision

Build the harness before any product code, following a trust pyramid:
architecture/types → lint/CI → tests → verification → prose → human review.

- One entry point, `cargo xtask`, used identically by agent hooks, the git pre-push hook and CI.
- Every correction becomes an enforced rule (docs/rules.md) with a proof that it fires
  (lint canary, ast-grep rule tests, xtask unit tests).
- Lint exceptions only via `#[expect(.., reason)]` under a per-file ratchet.
- Comments banned except `///`/`//!` docs (R-020).
- AGENTS.md is the shared instruction file; CLAUDE.md imports it. Skills live in
  `.claude/skills` and are exposed to Codex via `.agents/skills`.
- Harness files are CODEOWNERS-protected; agent-side permission denies are convenience only.

## Consequences

- Early PRs are slower; the first code is reviewed closely because agents will copy it.
- Verification skills (runtime, simulation, model checking) are added when there is code
  to verify, not before: a skill that was never executed is a draft.

## Enforced by

R-001..R-021, CI workflow, CODEOWNERS.
