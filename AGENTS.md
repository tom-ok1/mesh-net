# mesh

P2P mesh network in Rust, inspired by Anduril Lattice Mesh. Two layers (docs/adr/0010):

| Layer | What it does | Where |
|-------|--------------|-------|
| Messaging | Entities (shared state) and tasks (commands); bodies are opaque bytes (docs/adr/0011) | `messaging/` |
| Mesh | Links, identity, membership, dissemination: `send`, `publish` | `mesh/` |

Mesh crates never interpret payloads. Entities and tasks live in `messaging/`.
The types of a particular application (what a drone is, what GoTo means) are out of
scope for the whole repository; they stay in the application.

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
    mesh-wire ← messaging-proto (sans-IO) ← messaging-sim (+ mesh-sim)
                                          ← messaging-node (+ mesh-node) ← messaging-sdk
                                          ← messaging-model (standard entity, ADR 0012) ← messaging-sdk

- mesh-proto and messaging-proto never touch time, randomness, sockets or tasks; they are inputs and outputs.
- mesh-runtime is generic over the mesh-link contract. Only mesh-node (embedded by meshd) picks a concrete link.
- Dependencies point downward only. Messaging reaches the mesh only through mesh-node,
  mesh-sim and mesh-wire (R-017).

## Rules

Rules are enforced by tooling, not by this file. docs/rules.md maps each rule to its enforcer.
When a check fails, its message names the rule and the fix. Follow it.

Judgment rules (the only ones without an enforcer):
- Prefer making a mistake impossible (types, crate boundaries) over adding a runtime check.
- Never weaken a lint, rule, test or arch entry to get green. If a check looks wrong, stop and say why.
- Write a failing test before fixing a bug.
- Design rationale goes in docs/adr/, not in code comments.
