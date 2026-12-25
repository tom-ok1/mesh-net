@AGENTS.md

## Claude Code specifics

- Hooks (.claude/settings.json): every `.rs` edit is rustfmt'd and scanned for R-020;
  stopping a session that edited files (Edit/Write) runs `cargo xtask lint` (no tests), or only
  `cargo xtask documents` (R-104) when every edit was Markdown, and sends failures back to you.
  Fix them, do not work around them. Tests run in `cargo xtask check` (run it yourself) and in CI.
- CI also runs the guard (R-101) on every push to main and pull request: a test that is gone, ignored,
  `#[should_panic]` or under a new `#[cfg]` fails it. Before you push, run
  `cargo xtask guard --base origin/main`. Then `cargo xtask findings --base origin/main` (R-107).
- Skills: `/correct` when the human corrects you or a mistake repeats;
  `/rust-guidelines` for API/error-design judgment calls; `/maintain` for a round of upkeep.
- docs/SECURITY.md says who is trusted with what and what the mesh does not protect. Read it
  before you change identity, trust, discovery, a frame or a socket.
- Subagent `adversary`: spend the budget on tests, simulations and mutants first. Spawn the
  adversary for the whole change, from its merge base with origin/main, before you push it to
  main or open its pull request, and again after a commit that changes behaviour, only when the
  change:
  - changes what a node sends or accepts from a peer (frames, identity, trust, discovery),
  - changes ordering, delivery, retries, timers or a state machine in messaging or coordination,
  - changes how a link paces, windows or judges losses, or
  - changes the harness (`xtask/`, `harness/`, `.github/`, `.claude/`).
  Otherwise (docs, tests only, a change outside those) it is optional; when in doubt, run it.
  You spawn it: a worker you delegated to cannot. The commit message, or the Evidence
  section of the pull request, names the head it reviewed, or says why the change did not need it.
  Do not use agents debating or agreeing as evidence.
