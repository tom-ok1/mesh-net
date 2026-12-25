# mesh

P2P mesh network in Rust: the daemon meshd (`api/`) over coordination (`coordination/`)
over messaging (`messaging/`), which share `model/`. harness/arch.toml says what each
crate may depend on. docs/DESIGN.md holds the principles: a thin driver over a pure state
machine, coordination as an application on messaging, and what each layer of tests is for.
Read it before you add logic to a driver, a call between layers or a test.

Rules are enforced by tooling, not by this file. docs/rules.md maps each rule to its
enforcer. When a check fails, its message names the rule and the fix. Follow it.
Two of them read like judgment and are checked: never weaken a check to get green (R-101:
`cargo xtask guard`, in CI on every push to main and pull request, refuses a test removed,
ignored or switched off, and harness files change only with their owner's agreement), and design
rationale goes in the commit message or the pull request, not in a document of its own
(R-104: `cargo xtask documents`, in lint).

## Landing a change

Work lands by a push straight to main; no pull request is needed. One is still welcome, when
the human asks for it or wants to read the change first, and CI runs on it as on main.

- CI judges a push after it has landed, so before it: `git fetch`, rebase onto origin/main or
  merge it, and run `cargo xtask check`,
  `cargo xtask guard --base origin/main` and `cargo xtask findings --base origin/main`.
- Push only your own commits: read `git log origin/main..HEAD` first. Never force push main,
  and never write `[skip ci]` or its like in a commit message: no check would see that push.
- After it, follow the CI of your commit to its end. If it is red, fixing it comes before any
  other work; if the fix is not quick, revert. The guard refuses a revert that takes tests
  with it, so that one goes through a pull request as below.
- A change that means to remove, ignore or switch off a test goes through a pull request,
  where a human approves it with the label `weakening-approved`, and is merged on GitHub, not
  by a local merge or a rebase. The guard compares a push
  with the main before it, so the next push is green again: a red guard is never left behind.
- A harness file (.github/CODEOWNERS lists them) is pushed only if its owner asked for the
  change or agreed to it.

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
  promises (what it does, what it keeps, what it never does); they go in the commit message,
  or in the pull request if there is one, with their evidence.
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
