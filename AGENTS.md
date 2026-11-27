# mesh

P2P mesh network in Rust, inspired by Anduril Lattice Mesh. Two layers (docs/adr/0010):

| Layer | What it does | Where |
|-------|--------------|-------|
| Coordination | Entities (shared state) and tasks (commands); bodies are opaque bytes (docs/adr/0011, docs/adr/0012) | `coordination/` |
| Mesh | Links, identity, membership, dissemination: `send`, `publish` | `mesh/` |

Mesh crates never interpret payloads. Entities and tasks live in `coordination/`.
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

    mesh-types ← mesh-wire ← mesh-identity ← mesh-proto (sans-IO) ← mesh-runtime ← mesh-node ← meshd
                                                        mesh-link ← mesh-link-quinn ← mesh-node
                                                        mesh-link ← mesh-link-memory (tests)
    mesh-types ← coordination-proto (sans-IO) ← coordination-sim (+ mesh-sim)
                                           ← coordination-node (+ mesh-node)

- mesh-proto and coordination-proto never touch time, randomness, sockets or tasks; they are inputs and outputs.
- mesh-runtime is generic over the mesh-link contract. Only mesh-node (embedded by meshd) picks a concrete link.
- Dependencies point downward only. Coordination reaches the mesh only through mesh-node,
  mesh-sim and mesh-types, and through mesh-link-memory in dev dependencies only (R-017).
- Applications start coordination with `coordination_node::start(Config)`; an embedder with
  its own link builds the mesh node with mesh-node and calls `start_on` (docs/adr/0015).

## Rules

Rules are enforced by tooling, not by this file. docs/rules.md maps each rule to its enforcer.
When a check fails, its message names the rule and the fix. Follow it.

Judgment rules (the only ones without an enforcer):
- Prefer making a mistake impossible (types, crate boundaries) over adding a runtime check.
- Never weaken a lint, rule, test or arch entry to get green. If a check looks wrong, stop and say why.
- Write a failing test before fixing a bug.
- Design rationale goes in docs/adr/, not in code comments.
