# mesh

P2P mesh network in Rust, inspired by Anduril Lattice Mesh. Two layers over a model layer they share, and an API layer above them (docs/adr/0010, docs/adr/0016, docs/adr/0022, docs/adr/0027):

| Layer | What it does | Where |
|-------|--------------|-------|
| API | The daemon meshd, one node served over gRPC on a Unix domain socket, and its contract mesh.proto (docs/adr/0027) | `api/` |
| Coordination | Entities (shared state) and tasks (commands); bodies are opaque bytes (docs/adr/0011, docs/adr/0012) | `coordination/` |
| Messaging | Links, identity, membership, dissemination: requests, notifications, `publish` (docs/adr/0021) | `messaging/` |
| Model | What both share: the plain values of the messaging contract and the port `Messaging`, a messaging node as its owner sees it (docs/adr/0022) | `model/` |

Messaging crates never interpret payloads, and meshd never decodes a body. Entities and tasks live in `coordination/`.
The types of a particular application (what a drone is, what GoTo means) are out of
scope for the whole repository; they stay in the application.

## Commands (identical locally, in hooks and in CI)

- `cargo xtask lint`: static gate (fmt, comments, arch-check, ratchet, clippy); runs when an agent stops
- `cargo xtask check`: fast gate (lint + tests but the 100-node simulations, doctests); run it yourself before you push; no git hook runs it (docs/adr/0025, docs/adr/0028)
- `cargo xtask ci`: check + the 100-node simulations + lint-selftest + ast-grep rule tests + cargo-deny; CI runs it on every pull request and push to main,
  split into `cargo xtask ci-gate` and `cargo xtask simulations --partition K/4` jobs (docs/adr/0032)
- `cargo xtask fmt`: format

Done means `cargo xtask check` passes **and** you have evidence the behaviour works
(test names, simulation seeds, command transcripts). "It compiles" is not evidence.
A change whose behaviour depends on the size of the mesh also needs the 100-node
simulations, which only `cargo xtask ci` runs (docs/adr/0025).

## Architecture

Read docs/architecture.md before adding a dependency or crossing a crate boundary.

    api  ->  coordination  ->  model  <-  messaging

    model ← messaging-wire ← messaging-identity ← messaging-proto (sans-IO) ← messaging-runtime ← messaging-node
                                                             messaging-link ← messaging-link-quinn ← messaging-node
                                                             messaging-link ← messaging-link-memory (tests)
    model ← coordination-proto (sans-IO) ← coordination-sim (+ messaging-sim)
                                      ← coordination-node (+ messaging-node)
    model ← messaging-proto, messaging-runtime, messaging-node, coordination-sim, coordination-node
    api-grpc (mesh.proto, no workspace dependency) ← meshd → coordination-node

- messaging-proto and coordination-proto never touch time, randomness, sockets or tasks; they are inputs and outputs.
- messaging-runtime is generic over the messaging-link contract. Only messaging-node picks a concrete link.
- model is pure: no workspace dependency, no tokio, no frame. Its trait `Messaging` is the port: messaging-runtime's
  `LinkRuntime` implements it, messaging-node hands a started node out as `Box<dyn Messaging>`.
- Dependencies point downward only, and any crate may depend on model. Coordination reaches the messaging layer
  only through messaging-node and messaging-sim, and through messaging-link-memory in dev dependencies only (R-017).
  meshd depends on api-grpc and coordination-node only, and its tests on messaging-node and messaging-link-memory
  besides; coordination-node re-exports what meshd needs from below, `node_id` among it.
- An application uses the mesh in one of two ways. In Rust it embeds coordination-node and starts a node with
  `coordination_node::start(Config)`; an embedder with its own link builds the mesh node with messaging-node and
  passes it, a `Box<dyn Messaging>`, to `start_on` (docs/adr/0015, docs/adr/0022). In any language it runs
  `meshd` and talks to it over gRPC, with a client generated from `api/api-grpc/proto/mesh/v1/mesh.proto`
  (docs/adr/0027).

## Rules

Rules are enforced by tooling, not by this file. docs/rules.md maps each rule to its enforcer.
When a check fails, its message names the rule and the fix. Follow it.

Judgment rules (the only ones without an enforcer):
- Prefer making a mistake impossible (types, crate boundaries) over adding a runtime check.
- Never weaken a lint, rule, test or arch entry to get green. If a check looks wrong, stop and say why.
- Write a failing test before fixing a bug.
- Design rationale goes in docs/adr/, not in code comments.
- An accepted ADR is never edited and may be stale; a change to it is a new ADR (docs/adr/README.md).
  What is true now is docs/architecture.md, docs/rules.md and the code.
