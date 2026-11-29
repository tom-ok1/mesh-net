# mesh

P2P mesh network layer in Rust, inspired by Anduril Lattice Mesh.
Status: MVP done (Phase 1 and 2); predefined nodes find each other on the segment (ADR 0004).
See docs/adr/0002 and 0003; what comes next is in docs/roadmap.md.

## Use it

The repository ships libraries and no binary (ADR 0018). An application depends on
coordination-node and starts a node with one call, from a key, a listen address and
the nodes it trusts (ADR 0015); the example at the top of
`coordination/coordination-node/src/lib.rs` is compiled with the tests. Nodes that
trust each other find each other on the segment by IPv6 link-local multicast and
relay for the ones out of reach (ADR 0007).

Whole meshes run in one process in the tests:

- `coordination/coordination-node/tests/three_nodes.rs`: entities and tasks across
  three nodes, over the in-memory link and over QUIC on loopback.
- `messaging/messaging-node/tests/custom_link.rs`: the messaging layer over an
  embedder's own link, with nodes moving in and out of range.
- `messaging/messaging-node/tests/embed.rs`: the messaging layer over QUIC.

## Setup

Requires rustup, plus `ast-grep`, `cargo-nextest`, `cargo-deny`:

    npm install -g @ast-grep/cli        # or: cargo install --locked ast-grep
    cargo install --locked cargo-nextest cargo-deny
    cargo xtask install-git-hooks

## Gates

    cargo xtask lint     # static gate, runs when an agent stops
    cargo xtask check    # fast gate (lint + tests but the 100-node simulations), runs on pre-commit unless only Markdown is staged
    cargo xtask ci       # full gate, what CI runs

See AGENTS.md (agent instructions), docs/rules.md (every rule and its enforcer),
docs/architecture.md (crate boundaries) and docs/adr/.
