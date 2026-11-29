# 0025: The commit gate leaves the 100-node simulations to CI, and a simulation checks each signature once

Status: proposed, implemented. Amends ADR 0020 (what `cargo xtask check` and
`cargo xtask ci` run).

## Context

ADR 0020 moved tests from the Stop hook to the commit, and said that the contents of
`cargo xtask check` do not change. It measured `check` at about 6 minutes, tests alone
203 s. The workspace has grown since. Measured on the owner's machine (10 cores) on
2026-11-29, while other gates ran on it:

- The static steps take about 4 s without clippy, and clippy 35 s after a change.
- The tests take 350 to 540 s of wall time and 5071 s summed over the tests.
- 37 of the 685 tests simulate a mesh of 100 nodes. They are 4663 s of the 5071 s,
  92%. The other 648 tests are 408 s together, and the longest of them takes about 65 s.
- The wall time is the summed time divided by the cores. Splitting a test by seed
  does not shorten it; only less work does.
- A sample of one 100-node test: 51% of its time is Ed25519 verification, 31%
  `BTreeMap` and `BTreeSet` operations, 3% SPF. Every node of the simulation verifies
  every LSA it is flooded, so one signature is verified up to a hundred times.

## Decision

Two changes. The first removes work and loses nothing; the second moves work to a
later gate.

### A simulation checks each signature once

`TrustedKeys::remembering_valid_signatures` returns the same trust list with a memory
of the signatures it found valid, shared by its clones. `messaging_sim::Sim` builds
its one trust list that way and hands a clone to every node, so a signature that one
node checked is not computed again by another.

- Only a valid signature is remembered, keyed by the signature, with its origin and
  the bytes it signs. A lookup answers only when all three are equal. Anything else,
  a failed check included, is verified as before. No answer changes.
- The memory holds 4096 signatures and is emptied when full. Emptying costs
  verifications, never an answer.
- A trust list built with `TrustedKeys::new` alone remembers nothing. messaging-node
  does not ask for the memory, so a real node verifies as before.
- The origin must still be in the trust list before the memory is consulted.

Measured on one 100-node test
(`every_task_costs_one_create_at_most_one_cancel_one_done_and_one_notification_per_change_on_100_nodes`):
29.8 s of CPU before, 16.3 s after. The 37 tests together: 215 s of wall time and
1589 s of CPU after.

### `check` runs every test but the 100-node simulations; `ci` runs them

- `cargo xtask check`: the static steps, every test whose name holds neither
  `100_node` nor `hundred_nodes`, then doctests.
- `cargo xtask ci`: `check`, then the tests whose name holds one of those, then the
  steps it had. Every test still runs in `ci`, each once.
- The two names live once, in `HUNDRED_NODE_TESTS` in xtask/src/run.rs. Both the
  nextest filter and the `cargo test` fallback are built from it.
- The split is by name and fails safe: a 100-node test named otherwise runs in
  `check`. A wrong name costs time, never a test that no gate runs.

Measured the same day, the machine still shared: the 648 tests of `check` take 31 to
39 s, and `check` with nothing to rebuild takes 87 s.

AGENTS.md's definition of done is still that `cargo xtask check` passes, with
evidence that the behaviour works. For a change to flooding, routing, storm budgets
or anything else whose behaviour depends on the size of the mesh, that evidence
includes the 100-node tests: run `cargo xtask ci`, or the tests by name.

### Considered and not chosen

- **Fewer seeds at commit, all seeds in `ci`.** `tasks` and `cancel` loop over three
  seeds inside one test, `publish` and `neighbours` have one test per seed. Two
  mechanisms for one knob, and a third of the cost still at every commit.
- **Splitting the 100-node tests by seed.** The suite already fills every core, so
  the wall time would not move.
- **Marking the tests `#[ignore]`.** `cargo test` in a crate would then skip them
  silently, and a new gate would have to remember `--run-ignored`. A filter in the
  gate keeps plain `cargo test` complete.
- **Choosing the tests by the crates a commit touches.** Rejected in ADR 0020 for the
  Stop hook, for the same reason here: which tests a change can break is not a
  function of the files it touched.
- **A cache of verdicts inside the simulator instead of in `TrustedKeys`.** The
  node, not the simulator, calls `verify`; the simulator has no place to stand
  between them without making the node generic over its verifier.

## Consequences

- A commit on `main` can break a 100-node test. It is found by CI after the push, not
  at the commit. The task and cancel scenarios still run at commit on a line and a
  ring over 20 seeds; what only a hundred nodes show (storm budgets, convergence and
  delivery at scale) is found late.
- `ci` takes as long as before, less what the memory saves.
- `TrustedKeys` holds a lock when it remembers. It is taken for one lookup or one
  insert, and never by a trust list that does not remember.

## Enforced by

- xtask unit tests `check_and_ci_split_the_tests_by_the_same_names_and_leave_none_out`
  and `without_nextest_the_same_names_are_skipped_or_selected`: the two gates split
  on the same names.
- messaging-identity tests
  `a_remembered_signature_does_not_vouch_for_other_bytes_another_origin_or_another_kind`,
  `a_signature_that_failed_is_not_remembered_as_valid` and the property
  `remembering_never_changes_an_answer`.
- Nothing enforces that a 100-node test carries one of the two names. Accepted: a
  test that does not is only slow in `check`.
