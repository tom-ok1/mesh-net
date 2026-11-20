# mesh

P2P mesh network layer in Rust, inspired by Anduril Lattice Mesh.
Status: Phase 1 (protocol running in deterministic simulation; no sockets yet). See docs/adr/0003.

## Setup

Requires rustup, plus `ast-grep`, `cargo-nextest`, `cargo-deny`:

    npm install -g @ast-grep/cli        # or: cargo install --locked ast-grep
    cargo install --locked cargo-nextest cargo-deny
    cargo xtask install-git-hooks

## Gates

    cargo xtask check    # fast gate, also runs on pre-push and when an agent stops
    cargo xtask ci       # full gate, what CI runs

See AGENTS.md (agent instructions), docs/rules.md (every rule and its enforcer),
docs/architecture.md (crate boundaries) and docs/adr/.
