# mesh

P2P mesh network in Rust: the daemon meshd (`api/`) over coordination (`coordination/`)
over messaging (`messaging/`), which share `model/`. harness/arch.toml says what each
crate may depend on. docs/DESIGN.md holds the principles: a thin driver over a pure state
machine, coordination as an application on messaging, and what each layer of tests is for.
Read it before you add logic to a driver, a call between layers or a test.

Rules are enforced by tooling, not by this file. docs/rules.md maps each rule to its
enforcer. When a check fails, its message names the rule and the fix. Follow it.
Two of them read like judgment and are checked: never weaken a check to get green (R-101:
`cargo xtask guard`, in CI on every pull request, refuses a test removed, ignored or
switched off, and harness files change only with their owner's review), and design
rationale goes in the commit message or the pull request, not in a document of its own
(R-104: `cargo xtask documents`, in lint).

## What no tool enforces

- Scope: the types of a particular application (what a drone is, what GoTo means) stay in
  the application, out of this repository. Bodies and payloads are opaque bytes here.
- Drivers decide nothing: messaging-runtime and messaging-sim each drive one
  `messaging_proto::Core` per node, turn what happened (a link came up or went down, bytes
  arrived, a timer fired) into one call, and carry out what the core gives back. If a
  driver needs state or an `if` to decide what to tell the core, that state and that
  decision belong in messaging-proto, so the simulator replays what the runtime runs.
- Prefer making a mistake impossible (types, crate boundaries) over adding a runtime check.
- A test that asserts less than it did is weaker though no tool sees it (R-101). If a
  check looks wrong, stop and say why.
- Write a failing test before fixing a bug.
- A commit that fixes what an adversarial review reproduced ends with `Found-by: adversary`
  and one `Finding: <kind>` per finding (R-107; the kinds are in docs/rules.md). No tool
  sees a fix that leaves them out, and `cargo xtask findings --report` cannot count it.
- Verification is required, review is not. Before you implement, write down what the change
  promises (what it does, what it keeps, what it never does) in the pull request.
  Done means `cargo xtask check` passes **and** each promise has executable evidence
  (test names, simulation seeds, command transcripts). "It compiles" is not evidence, and
  neither is an agent or a reviewer agreeing that it works.
  A change whose behaviour depends on the size of the mesh also needs the 100-node
  simulations: `cargo xtask simulations`, which `cargo xtask check` leaves out and CI runs.
- A test proves something only if it fails without the change: for a behaviour change,
  revert or mutate the line it is about and show the test fail.
- An adversarial review is for a risky change (CLAUDE.md says which). It reports a
  promise as PASS, FAIL or UNKNOWN; a FAIL needs a reproducer, and anything it cannot
  reproduce is a hypothesis to test, not a defect to fix.
- While you iterate, run the tests of what you touch, not the workspace or the whole crate:
  `cargo nextest run -p <crate> --lib`, and `--test <binary> -E 'test(<name>)'` for the
  integration tests about your change. They take seconds; a whole crate can take minutes,
  since its tests over real sockets and the real clock run for up to a minute each, the
  `real-clock` group one at a time. Run `cargo xtask check` once, when you think you are
  done, and again only after a fix.
