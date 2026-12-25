---
name: maintain
description: Do one round of the repository's upkeep and end in one pull request or one report. Topics are CI time, flaky tests, fuzzing with new random seeds, mutants, uncovered DDIL conditions, dead code, dependencies, stale documents and rules only prose enforces. Use for the weekly scheduled runs, or when asked for maintenance, cleanup, fuzzing, a dependency audit, a faster CI or a hunt for flaky tests.
---

# maintain

One round takes one topic, measures it, improves it and shows the measure again. A round
that finds nothing worth a change says so with its numbers and ends; that is a good round.

## Pick the topic

If the caller names a topic, take it. Otherwise measure CI time and flaky tests, which
takes one command each, and take the first of these that holds:

1. A test is flaky.
2. CI time is over its target.
3. The topic of the rest whose last round is the oldest. Find the rounds with
   `gh pr list --state all --search 'in:title "maintain:"'`; one with no round comes first.

Skip a topic that has an open `maintain:` pull request.

| Topic | Measure | Target |
|---|---|---|
| `ci-time` | p90 of successful first attempts of the workflow `ci` | 15 minutes (26 on 2026-12-25) |
| `flaky` | tests that failed and then passed on the same commit | none |
| `seeds` | runs of new seeds, and what they broke | every failure has a test |
| `mutants` | hand mutants of one module that no test fails on | none |
| `conditions` | DDIL conditions the simulator cannot play or no simulation plays | none we can name |
| `dead-code` | items, features, dependencies and config nothing uses | none |
| `dependencies` | advisories, yanked crates, updates left open, exceptions of deny.toml no longer needed | none |
| `documents` | statements in README.md, docs/ and the skills that are false | none |
| `rules` | rules of docs/rules.md that prose enforces and a commit broke twice | none |

## Topics

**ci-time.** `gh run list --workflow ci --limit 100 --json databaseId,attempt,conclusion,startedAt,updatedAt`
gives the p90. `gh run view <id> --json jobs` gives the job that ends last: only that job
shortens the run. Its log has the time of every test. Take time out by sharing work
better, building less or making the code under test faster, never by running fewer tests,
seeds or nodes.

**flaky.** Start from the runs whose `attempt` is over 1, and compare the failures of the
first attempt with the passes of the next. Find the cause and show it with a test that
fails every time. A retry, a longer timeout or `#[ignore]` hides the flake (R-101).

**seeds.** `cargo xtask ddil --seeds 10` plays seeds that CI, with 3, does not.
`PROPTEST_CASES=4096 cargo nextest run -p <crate> -E 'test(<name>)'` gives a property more
cases, unless its config fixes them. Take the decoders of what a peer sends in every round,
in messaging-wire and coordination-proto, and another property in turn. A failure becomes a test with its seed first, and a
fix second.

**mutants.** Take one module of messaging-proto or coordination-proto and make at most 20
mutants by hand, one at a time, each run against the fewest tests that could catch it.
Restore the file from git after each. Leave out comparisons of a deadline or an expiry: such
a mutant can spin at one instant and take all the memory. For a mutant that survives, write
the test that fails on it. A test that catches none of the mutants of the lines it is about
asserts more, or its removal is proposed in the report (R-101).

**conditions.** List what a DDIL network does to a mesh (loss, delay, jitter, reordering,
duplicates, low and changing rates, one-way links, short contacts, partitions, churn,
restarts, several interfaces, and mixes of them) against what messaging-sim models and its
hundred-node simulations play. Add the one most likely to break a promise, with the promise
it checks. Start from what `cargo xtask ddil-netns` found and the simulator did not.

**dead-code.** rustc does not report a `pub` item that no other crate uses. Look for those,
for dependencies no source names, and for lint exceptions no longer needed. mesh.proto and
admin.proto are published: something no caller here uses is not dead there.

**dependencies.** `cargo deny check` with a fresh advisory database: CI runs it only when
someone pushes. Dependabot opens the updates, so open none beside its own: read what its
pull request changes in the crates that see the network or keys (quinn, rustls, ring,
ed25519-dalek, tonic), and report what the owner must know before the merge. Look for a
crate that std or another dependency replaces, and for an entry of `skip` or `allow` in
deny.toml that nothing needs.

**documents.** Run the commands the documents give and check the names, defaults and limits
they state against the code. Correct or delete; add no document (R-104).

**rules.** Follow `/correct` for the rule.

## Limits

- Work in a worktree of your own from `origin/main`. Leave the worktrees, branches and
  processes of others alone.
- Run searches, mutants and seeds in the foreground, each with a bound on its time. No loop
  without an end, and nothing left running.
- The change follows AGENTS.md and CLAUDE.md like any other, the adversary included where
  CLAUDE.md asks for it: `ci-time` and `rules` mostly change the harness.
- One topic, one pull request, titled `maintain: <topic>: <what changed>`, with the measure
  before and after. Leave its merge to the owner.
- The repository is public. A defect that a peer or an outsider could use against a running
  node goes in the report to the owner alone: push no branch, test or pull request about it
  until the owner says so.
- Whatever else you notice goes in the report in one line each, not in the diff.

## Report

The topic and why it was picked, the measure before and after, the pull request or why
there is none, and what the owner has to decide.
