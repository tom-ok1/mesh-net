# mesh

P2P mesh network layer in Rust, inspired by Anduril Lattice Mesh.
Scope: links, identity, membership, dissemination. Payloads are opaque bytes.
Entity/Task APIs are out of scope; do not add them.

## Commands (identical locally, in hooks, in pre-push and in CI)

- `cargo xtask check`: fast gate (fmt, comments, arch-check, ratchet, clippy, tests, doctests)
- `cargo xtask ci`: check + lint-selftest + ast-grep rule tests + cargo-deny
- `cargo xtask fmt`: format
- `cargo xtask install-git-hooks`: once per clone

Done means `cargo xtask check` passes **and** you have evidence the behaviour works
(test names, simulation seeds, command transcripts). "It compiles" is not evidence.

## Architecture

Read docs/architecture.md before adding a dependency or crossing a crate boundary.

    mesh-wire ← mesh-identity ← mesh-proto (sans-IO) ← mesh-runtime ← mesh-node ← meshd
                                                        mesh-link ← mesh-link-quinn ← mesh-node

- mesh-proto never touches time, randomness, sockets or tasks; they are inputs and outputs.
- mesh-runtime is generic over the mesh-link contract. Only mesh-node (embedded by meshd) picks a concrete link.

## Rules

Rules are enforced by tooling, not by this file. docs/rules.md maps each rule to its enforcer.
When a check fails, its message names the rule and the fix. Follow it.

Judgment rules (the only ones without an enforcer):
- Prefer making a mistake impossible (types, crate boundaries) over adding a runtime check.
- Never weaken a lint, rule, test or arch entry to get green. If a check looks wrong, stop and say why.
- Write a failing test before fixing a bug.
- Design rationale goes in docs/adr/, not in code comments.
