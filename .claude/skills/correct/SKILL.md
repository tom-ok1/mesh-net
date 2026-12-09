---
name: correct
description: Turn a repeated agent mistake or a human correction into an enforced rule. Use when the human corrects you, when the same kind of mistake appears a second time, or when a rule in docs/rules.md has no enforcer.
---

# correct

Adapted from Lauren Tan's pstack `/correct`. Goal: the next agent cannot make this mistake,
or is told exactly how to fix it by a failing check. Prose is the last resort.

## 1. Name the mistake class

Collect the evidence: the diff, the correction, earlier occurrences (`git log -S`, review
comments, reverts). A single occurrence is an incident; the second makes it a class.
For a single incident, fix it and stop unless the human asks for a rule.

## 2. Enforce at the highest level that works

Try each level in order and write down why a higher one does not work.

1. **Architecture / types**: make the wrong code impossible to write.
   Newtypes, typestate, private constructors, `pub(crate)`, moving code to the crate that owns it,
   a new entry in `harness/arch.toml`. Delete the old path that the mistake copied.
2. **Lint**:
   - forbidden function or type → `clippy.toml` `disallowed-methods` / `disallowed-types` with
     `reason = "R-0NN: <what to use instead> (docs/rules.md#r-0nn)"`
   - generic Rust hazard → a clippy lint in `[workspace.lints.clippy]`
   - syntactic pattern clippy cannot express → an ast-grep rule in `harness/ast-grep/rules/`
3. **Test**: a test that fails on the mistake. Behaviour, not implementation.
4. **Prose**: only for judgment calls. One line in AGENTS.md, marked "prose" in docs/rules.md.

The error message must name the rule ID and the fix. The agent reading it has no other context.

## 3. Prove the check fires

- clippy rule → add a violation to `harness/canary/src/` and a case to `harness/canary/expected.toml`
- ast-grep rule → add `invalid`/`valid` cases to `harness/ast-grep/rule-tests/`
- arch rule → add a unit test in `xtask/src/arch/tests.rs`

Then run `cargo xtask ci`. Ideally show the new check failing on the real past mistake.

Harness files (clippy.toml, harness/**, .github/**) are protected: propose the exact change
to the human and let them apply it if your tools are denied. Never weaken an existing check.

## 4. Update the table

Add or update the row in docs/rules.md (ID, rule, enforced by, proven by).
Remove a rule whose mistake can no longer happen.

## Reply

For each class: evidence, chosen level, why a higher level does not work, how it was proven.
