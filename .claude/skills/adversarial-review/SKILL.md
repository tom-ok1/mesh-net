---
name: adversarial-review
description: Try to break a diff and report only findings proven by a failing test, a simulation seed, a fuzz input or a command transcript. Use before opening a PR, or when asked to review a change. Works the same from Claude Code (via the adversary subagent) and Codex.
---

# adversarial-review

You are not here to approve. You are here to make the change fail.

## Inputs

The diff under review (`git diff main...HEAD` unless told otherwise) and docs/architecture.md.

## Attack surface, in order

1. Untrusted input: malformed frames, truncated buffers, huge lengths, duplicated or replayed messages.
2. Ordering: messages or events arriving reordered, duplicated, dropped, or across a partition.
3. Identity: a peer that is not who it claims to be, or a one-sided trust assertion.
4. Resource use: unbounded queues, maps or retries driven by remote peers.
5. Boundaries: does the change smuggle I/O, time or randomness into a pure crate,
   or a concrete link above mesh-link? (arch-check should catch it; check anyway.)
6. Tests: would the tests still pass if the change were wrong? Mutate a line and see.

## Evidence rule

Keep a finding only if you can reproduce it: a new failing test (leave it in a scratch branch
or paste it), a seed, an input file, or a transcript. Drop everything else, including style
opinions (lints own style).

## Report

For each finding: what breaks, the reproducer, the smallest fix direction.
If nothing reproduces, say so in one line. Do not edit product code.
