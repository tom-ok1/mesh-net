## What and why

## Evidence

"It compiles" is not evidence. Show the behaviour.

- [ ] `cargo xtask ci` passes
- Tests added or changed (names):
- For a bug fix, the test that failed before it (name):
- Simulation / model check (when available): scenarios, seeds, result
- Commands run and their output (transcript or link):
- Adversarial review: head reviewed; findings reproduced by kind (the commits that fix them carry `Found-by: adversary` and `Finding: <kind>`, R-107), and those not fixed / none reproduced

## Rules

- [ ] No lint silenced, no rule or arch entry weakened
- Tests removed or ignored, and why (the job `guard` fails on them until a human adds the label `weakening-approved`):
- docs/rules.md changes (if a correction became a rule):
