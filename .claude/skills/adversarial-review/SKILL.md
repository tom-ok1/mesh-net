---
name: adversarial-review
description: Verify a diff against its promises, PASS, FAIL or UNKNOWN each, and report only findings proven by a failing test, a simulation seed, a fuzz input or a command transcript. Use before pushing a risky change to main or opening its PR (CLAUDE.md says which), or when asked to review a change. Works the same from Claude Code (via the adversary subagent) and Codex.
---

# adversarial-review

You verify the change against what it promises. You are not scored by how many findings you
report: a promise you tested and could not break is as useful as one you broke. Each promise
ends PASS (you ran the scenario that would break it, and it held), FAIL (a reproducer breaks
it), or UNKNOWN (you could not test it; say what would).

## Inputs

The whole change, from its merge base with origin/main to its head
(`git diff $(git merge-base origin/main HEAD)...HEAD` unless told otherwise), its commit
messages, and the description of its pull request if it has one.

Never review the last commits alone against the commit before them. A base that already holds
part of the change hides what that part broke. If the caller names a narrower range,
review it and say in the report which commits of the change you did not see.

A review covers the head it ran at. Commits added afterwards have not been reviewed.

## Attack surface, in order

1. What the change says about itself. List every promise in the description and the commit
   messages ("no behaviour change", "loses nothing", "never reorders", "holds without X") and
   every protection the change removes on purpose (a duplicate send, a retry, a per-link copy).
   Attack each one. A removed protection is a finding unless a test shows what replaced it.
2. The shape the change is about. Build that shape, not the simplest one. A change about several
   links to one peer is attacked with several links to one peer, one of them silent, cut, slow,
   or late to turn two-way. A change about restarts is attacked with a restart inside the dead
   interval. A reproducer with one link per pair says nothing about such a change.
3. Untrusted input: malformed frames, truncated buffers, huge lengths, duplicated or replayed messages.
4. Ordering: messages or events arriving reordered, duplicated, dropped, or across a partition.
5. Identity: a peer that is not who it claims to be, or a one-sided trust assertion.
   docs/SECURITY.md says what is kept and from whom. Breaking a line of "What is kept" is a
   finding; what it lists as not kept is not one, unless the change claims otherwise.
6. Resource use: unbounded queues, maps or retries driven by remote peers.
7. Boundaries: does the change smuggle I/O, time or randomness into a pure crate,
   or a concrete link above messaging-link? (arch-check should catch it; check anyway.)
8. Tests: would the tests still pass if the change were wrong? Mutate a line and see.
   A seeded driver that only checks that a seed replays proves nothing about behaviour:
   ask which property it asserts at every step.
   Run each mutant against the fewest tests that could catch it: `--lib`, or one binary and
   a `-E 'test(<name>)'` filter, never the whole crate. A test over real sockets and the real
   clock takes up to a minute; give a mutant one only when no faster test covers the line,
   and spend that on at most five mutants per review, the ones that attack the promises of
   step 1. Say in the report which mutants you did not run.

## Evidence rule

Keep a finding only if you can reproduce it: a new failing test (leave it in a scratch branch
or paste it), a seed, an input file, or a transcript. A suspicion you could not reproduce is
not a finding: list it under UNKNOWN with the test that would settle it, and never ask for a
fix of it. Drop style opinions (lints own style).

Run each reproducer at the merge base as well and report both results. Failing at the head and
passing at the base is a regression. Failing at both refutes a promise without being one.

## Report

First line: the head and the merge base you reviewed.
For each finding: its kind, what breaks, the reproducer, its result at the head and at the
base, the smallest fix direction. The kind is one of `regression` (fails at the head, passes
at the base), `promise` (fails at both), `test-gap` (the behaviour is right, but a mutant
survives or a promise has no test), `harness` (a check, gate or tool lets a mistake through),
`docs` (prose says what the code does not).

The commit that fixes a finding ends with `Found-by: adversary` and one `Finding: <kind>`
trailer per finding it fixes (R-107), so `cargo xtask findings --report` counts them.
Then each promise with its verdict: PASS with the scenario you ran, FAIL with the finding
that breaks it, UNKNOWN with what would settle it.
If nothing reproduces, say so in one line. Do not edit product code.
