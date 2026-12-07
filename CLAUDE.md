@AGENTS.md

## Claude Code specifics

- Hooks (.claude/settings.json): every `.rs` edit is rustfmt'd and scanned for R-020;
  stopping a session that edited files other than Markdown (Edit/Write) runs `cargo xtask lint` (no tests)
  and sends failures back to you. Fix them, do not work around them. Tests run in `cargo xtask check` (run it yourself) and in CI.
- Skills: `/correct` when the human corrects you or a mistake repeats;
  `/rust-guidelines` for API/error-design judgment calls.
- Subagent `adversary`: ask it to break the whole pull request, from its merge base with main,
  before you open it, and again after a commit that changes behaviour. You spawn it: a worker you
  delegated to cannot. The Verification section of the pull request names the head it reviewed.
