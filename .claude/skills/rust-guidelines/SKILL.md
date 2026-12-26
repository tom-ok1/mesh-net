---
name: rust-guidelines
description: Look up Microsoft's Pragmatic Rust Guidelines for judgment calls that lints cannot decide, such as public API shape, error type design, panics vs errors, features, docs. Use before designing a new public type, trait, error enum or crate boundary.
---

# rust-guidelines

Reference only. Mechanical rules are already enforced by lints (docs/rules.md); this is for
design judgment. Do not load the whole file into context.

## Update the reference (it is in the repository)

    .claude/skills/rust-guidelines/scripts/fetch.sh

This downloads `references/all.txt` (~34k tokens) from
https://microsoft.github.io/rust-guidelines/agents/all.txt.

## Use

Find guideline IDs by topic, then read only the one you need:

    grep -n "^## \|(M-" .claude/skills/rust-guidelines/references/all.txt | grep -i "<topic>"
    grep -n -A 40 "(M-PANIC-ON-BUG)" .claude/skills/rust-guidelines/references/all.txt

Known starting points: M-PANIC-IS-STOP, M-PANIC-ON-BUG, M-FEATURES-ADDITIVE.
List the rest with `grep -o "(M-[A-Z-]*)" references/all.txt | sort -u`.

If a guideline should hold everywhere and can be checked mechanically, it belongs in a lint:
run `/correct` instead of relying on this lookup.
