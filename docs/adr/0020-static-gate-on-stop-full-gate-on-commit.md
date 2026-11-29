# 0020: Static gate when an agent stops, full gate on commit

Status: proposed, implemented. Amends ADR 0001 (one entry point used identically by
agent hooks, the git pre-push hook and CI). Amended by ADR 0025: `check` leaves the
100-node simulations to `ci`.

## Context

ADR 0001 made `cargo xtask` the one entry point for every gate. Until this decision
the Claude Code Stop hook ran the whole `cargo xtask check` (fmt, ast-grep,
arch-check, ratchet, clippy, tests, doctests) at the end of every turn that edited a
file, and the git pre-push hook ran the same command.

Two costs followed:

- Tests and doctests are most of the time of `check`, and the workspace grows. Every
  turn that touched a file waited for them, including turns in the middle of a change
  that was not meant to be finished yet.
- The post-edit hook marked the session as edited before it looked at the file, so a
  turn that edited only an ADR or docs/roadmap.md also ran the whole gate on stop.

Pre-push ran too late for an agent that commits several times before pushing: a
failing commit was found only at push time, under commits built on top of it.

## Decision

Two tiers, one step list.

- **`cargo xtask lint`**: fmt, comments (R-020), arch-check, ratchet, clippy. The
  Stop hook runs this and nothing else. Its blocking message says tests are not run
  there and run at commit.
- **`cargo xtask check`**: the same five steps, then tests and doctests. Its contents
  do not change. A new git `pre-commit` hook (`.githooks/pre-commit`) runs it through
  `cargo xtask pre-commit`. The `pre-push` hook is removed.
- **`cargo xtask pre-commit`** lists the staged paths
  (`git diff --cached --name-only --no-renames -z`) and skips `check` only when that
  list was read, is not empty and holds no path that can affect a gate. It prints one
  line saying so. An empty list, a failed git call, output that does not parse, or
  any other path runs `check`. `--no-renames` makes a rename of `x.md` to `x.rs`
  list both paths. The motivation is measured: `check` takes about 6 minutes on the
  owner's machine (tests alone 203 s), and commits that stage only docs are frequent.
- **`cargo xtask ci`** is unchanged and stays the backstop.
- The step list lives once in xtask/src/run.rs; `check` calls the same function as
  `lint` and adds the two test steps.
- The post-edit hook arms the Stop gate only when the edited file can affect it. The
  predicate is fail-safe: only an absolute path outside the repository root, or a
  file whose extension is `.md`, does not arm it. Everything else arms it, including a
  relative path and a hook input with no file path. A wrong answer costs an
  unnecessary gate run, never a skipped one. The pre-commit skip uses the same
  predicate, so "Markdown cannot affect a gate" is decided in one place.

AGENTS.md's definition of done is still that `cargo xtask check` passes. It is now
enforced when the work is committed rather than at the end of every turn.

### Considered and not chosen

- **Keeping pre-push next to pre-commit.** It would run the same command a second
  time over commits that already passed it.
- **Running a subset of tests on stop** (for example the crates touched). Which tests
  a change can break is not a function of which files it touched once the crates
  depend on each other, and a wrong subset is a silent gap.
- **A list of extensions that arm the gate.** A file type nobody thought of (a new
  config file, a script `build.rs` reads) would then skip the gate. Listing what
  cannot affect it fails safe instead.

## Consequences

- A turn can now end with failing tests or doctests. Accepted: they fail at the next
  commit, which cannot be made until they pass (or the hook is bypassed).
- Committing anything but Markdown takes as long as `check`. Small commits pay that
  each time.
- pre-commit runs on the working tree, not on the index. A commit of part of the
  changes is checked together with the unstaged rest, so it can pass with a fix that
  is not in it, or fail on a change that is not in it.
- `git commit --no-verify`, commits made by rebase, cherry-pick or merge without the
  hook, and clones that never ran `cargo xtask install-git-hooks` are caught only by
  CI (`cargo xtask ci`).
- A clone that already set `core.hooksPath` to `.githooks` picks up pre-commit
  without running anything again.
- The pre-commit skip is judged on the staged paths against HEAD. A
  `git commit --amend` that adds only Markdown to a commit containing code therefore
  skips the gate. Accepted: that code was gated when it was first committed, or is
  caught by CI.
- A Markdown file that a doctest or a gate reads (none does today) would turn both
  the Stop-hook predicate and the pre-commit skip into a gap: editing it would neither
  arm the Stop gate nor run `check` at commit. Whoever adds one changes the predicate.

## Enforced by

- xtask unit tests in xtask/src/hooks.rs for the predicate:
  `a_markdown_edit_inside_the_repo_does_not_arm_the_gate`,
  `an_edit_outside_the_repo_does_not_arm_the_gate`,
  `source_manifests_and_unknown_files_arm_the_gate`.
- xtask unit tests in xtask/src/hooks.rs for the pre-commit decision:
  `pre_commit_with_nothing_staged_runs_the_gate`,
  `pre_commit_with_only_markdown_staged_skips_the_gate`,
  `pre_commit_with_markdown_and_rust_staged_runs_the_gate`,
  `pre_commit_with_only_a_manifest_staged_runs_the_gate`,
  `pre_commit_with_a_markdown_file_renamed_to_rust_runs_the_gate`,
  `pre_commit_runs_the_gate_when_git_fails_or_its_output_does_not_parse`.
- That `check` runs every step of `lint` is structural: both call the same function.
- That `.githooks/pre-commit` runs `cargo xtask pre-commit` and that CI runs
  `cargo xtask ci` is CODEOWNERS review of `.githooks/` and `.github/`; no gate checks it.
