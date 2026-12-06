# mesh

P2P mesh network in Rust: the daemon meshd (`api/`) over coordination (`coordination/`)
over messaging (`messaging/`), which share `model/`. docs/architecture.md says what each
crate is and may depend on; read it before adding a dependency or crossing a crate boundary.

Rules are enforced by tooling, not by this file. docs/rules.md maps each rule to its
enforcer. When a check fails, its message names the rule and the fix. Follow it.

Run `cargo xtask check` before you push; `cargo xtask` lists the other gates.

## What no tool enforces

- Scope: the types of a particular application (what a drone is, what GoTo means) stay in
  the application, out of this repository. Bodies and payloads are opaque bytes here.
- Prefer making a mistake impossible (types, crate boundaries) over adding a runtime check.
- Never weaken a lint, rule, test or arch entry to get green. If a check looks wrong, stop and say why.
- Write a failing test before fixing a bug.
- Done means `cargo xtask check` passes **and** you have evidence the behaviour works
  (test names, simulation seeds, command transcripts). "It compiles" is not evidence.
  A change whose behaviour depends on the size of the mesh also needs the 100-node
  simulations, which only `cargo xtask ci` runs.
- Design rationale goes in the commit message or the pull request, not in code comments
  and not in a document of its own. What is true now is docs/architecture.md, docs/rules.md and the code.
