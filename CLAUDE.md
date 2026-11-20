@AGENTS.md

## Claude Code specifics

- Hooks (.claude/settings.json): every `.rs` edit is rustfmt'd and scanned for R-020;
  stopping runs `cargo xtask check` and sends failures back to you. Fix them, do not work around them.
- Skills: `/correct` when the human corrects you or a mistake repeats;
  `/rust-guidelines` for API/error-design judgment calls.
- Subagent `adversary`: ask it to break your diff before opening a PR.
