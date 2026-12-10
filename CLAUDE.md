@AGENTS.md

## Claude Code specifics

- Hooks (.claude/settings.json): every `.rs` edit is rustfmt'd and scanned for R-020;
  stopping a session that edited files (Edit/Write) runs `cargo xtask lint` (no tests), or only
  `cargo xtask documents` (R-104) when every edit was Markdown, and sends failures back to you.
  Fix them, do not work around them. Tests run in `cargo xtask check` (run it yourself) and in CI.
- CI also runs the guard (R-101) on every pull request: a test of main that is gone, ignored,
  `#[should_panic]` or under a new `#[cfg]` fails it. Before you push, run
  `cargo xtask guard --base origin/main`. Then `cargo xtask findings --base origin/main` (R-107).
- Skills: `/correct` when the human corrects you or a mistake repeats;
  `/rust-guidelines` for API/error-design judgment calls.
- Subagent `adversary`: ask it to break the whole pull request, from its merge base with main,
  before you open it, and again after a commit that changes behaviour. You spawn it: a worker you
  delegated to cannot. The Verification section of the pull request names the head it reviewed.
