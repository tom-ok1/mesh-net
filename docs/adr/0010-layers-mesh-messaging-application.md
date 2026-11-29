# 0010: Three layers: mesh, messaging, application

Status: accepted. Amended by ADR 0012: the upper layer is named coordination and the
contract crates are mesh-node, mesh-sim and mesh-types. Amended by ADR 0016: the
lower layer is named messaging, in `messaging/`, and its crates are messaging-*.
Amended by ADR 0022 (a model layer in `model/` below both layers, which any crate
may depend on; the contract crates are messaging-node and messaging-sim).

## Context

This repository has been one layer: it delivers opaque bytes between nodes. AGENTS.md
keeps Entity/Task out of scope. ADR 0005 split the work in two, messaging in
drone-mesh's meshd and delivery here, and docs/roadmap.md planned to bring the
messaging layer here later behind an ADR that changes the scope.

drone-mesh now runs on this mesh. Its messaging code (entity and task stores, the
owner table, retransmission, anti-entropy) has nothing about drones in its logic,
only in its data types, and any second application would need the same code. It is
also tested only against a real mesh in one process, not in deterministic
simulation, because the simulator lives here.

The human owner's model has three layers: applications use the system, the platform
is the interface they program against, and the network carries the bytes. From an
application the two lower layers together are the platform, so each gets a name that
says what it holds: mesh, and messaging, the word ADR 0005 already uses for what a
message means, with delivery below it.

Today every crate sits flat in `crates/`, with the one binary in `bins/`. Nothing in
the tree says which crates may know what an entity is. The only guard is a sentence
in AGENTS.md.

## Decision

### Layers

| Layer | What it does | What it knows | Where it lives |
|-------|--------------|---------------|----------------|
| Application | Uses messaging: flies a drone, draws a map | Its domain: what a drone is, what GoTo means | Other repositories (drone-mesh) |
| Messaging | The interface applications program against: shared state (entities) and commands (tasks) | That an entity has an owner and a version and that a task has a state. Not what is inside them | `messaging/` (ADR 0011) |
| Mesh | Links, identity, membership, dissemination: `send`, `publish`, deliveries (ADR 0005) | Nodes, links, routes. Payloads are opaque bytes | `mesh/` |

1. Dependencies point downward only. A crate may depend on crates of its own layer
   and of the layers below it, never on a layer above.
2. Messaging reaches the mesh layer through its contract: mesh-node when running,
   mesh-sim when simulated, and the plain types of mesh-wire (`NodeId`). It does not
   depend on mesh-proto's state machines, mesh-runtime or any link crate; the two
   contract crates re-export what their APIs name. The per-crate lists in
   harness/arch.toml state this for normal and build dependencies, as they do
   today; they do not see dev dependencies, so R-017 checks those as well.
3. The mesh layer never interprets a payload. "Payloads are opaque bytes" and "no
   Entity/Task" stop being rules about the repository and become rules about
   `mesh/`. Rule 1 enforces the second: a mesh crate cannot name a messaging type.
   That a mesh crate does not parse payload bytes on its own stays with review.
4. Domain types stay in the application. Messaging carries them as opaque bytes
   in its turn (ADR 0011), so no type of one application enters this repository.

### Directory layout

    mesh/        mesh-wire  mesh-identity  mesh-proto  mesh-link  mesh-link-tls
                 mesh-link-quinn  mesh-runtime  mesh-sim  mesh-node  meshd
    messaging/   the crates of ADR 0011
    apps/        not created until an application lives in this repository
    harness/  xtask/  docs/  scripts/        unchanged

- `crates/` and `bins/` go away. A product crate sits directly under the directory
  of its layer, binaries included.
- meshd moves to `mesh/`. It is a console over mesh-node and knows nothing above
  the mesh layer.
- mesh-sim stays a mesh crate: it models the network below mesh-proto. Simulating
  messaging is a messaging crate that drives it (ADR 0011).
- Package names do not change. The `mesh-` prefix names the mesh layer, as the
  directory does.
- The layer of a crate is its directory. It is declared nowhere else, so the two
  cannot disagree. What xtask holds as constants is the order of the layers, the
  names of the contract crates and the names of the tooling crates.
- xtask and harness/canary are tooling, outside the layers (R-014 as today).

### Scope

AGENTS.md's scope paragraph is rewritten to the table above. "Entity/Task APIs are
out of scope; do not add them" becomes: mesh crates never interpret payloads; the
types of a particular application are out of scope for the whole repository. That
entities and tasks live in `messaging/` is added by ADR 0011, with the directory.

### R-017

A new rule in docs/rules.md, enforced by `cargo xtask arch-check`:

- Every workspace member other than the tooling crates lives directly under a layer
  directory.
- No crate depends on a crate of a higher layer. The check reads layers from manifest
  paths and follows normal, build and dev dependencies, so a mesh-layer test cannot use
  messaging either.
- A crate above the mesh layer depends directly on no mesh crate other than the
  contract crates of rule 2 (mesh-node, mesh-sim, mesh-wire), dev dependencies
  included.

### Order of work

1. Move the crates with `git mv`. Update the workspace members and paths in
   Cargo.toml, the `files:` globs of the ast-grep rules (R-016, R-020),
   harness/expect-baseline.toml, .github/CODEOWNERS, docs/architecture.md, AGENTS.md
   and docs/rules.md. No source file changes. `cargo xtask ci` passes. Worktrees
   still on the old layout (adr-0005-flood, adr-0008-start-with,
   adr-0009-secured-links) are closed first. Paths written in earlier ADRs (ADR 0003
   names `crates/mesh-sim/tests/scenarios.rs`) stay as they are: an ADR records the
   tree of its day.
2. Add R-017 to arch-check with unit tests: a crate outside the layer directories is
   rejected, and so are a mesh crate that depends on a messaging crate and a
   messaging crate whose dev dependency is mesh-proto.
3. drone-mesh changes its path to mesh-node from `crates/` to `mesh/` and pins
   the new revision.
4. ADR 0011 fills `messaging/`.

## Consequences

- Every source path changes once. History needs `git log --follow`, and branches or
  worktrees still open on the old layout conflict.
- An embedder that names a crate by path changes one line. Package names and APIs
  are untouched, so no embedder code changes.
- The move stands without ADR 0011. If that ADR is rejected, `messaging/` simply does
  not exist and the mesh crates are grouped under one name.
- A directory shows the layer of a crate but not the order inside the layer.
  harness/arch.toml still decides that, crate by crate.
- Applications live in other repositories, where arch-check does not run. Rule 4
  holds here because messaging's interface takes bytes; nothing stops an
  application from copying messaging logic into itself.
- The repository is named mesh-net and now holds more than the mesh layer. Renaming it
  is not part of this decision.

## Enforced by

- R-017 (new, `xtask arch-check`): layer directories, downward dependencies, and
  the contract crates of rule 2 across dev dependencies.
- R-014: every crate still declares its allowed dependencies, which is how rule 2 is
  stated per messaging crate for normal and build dependencies.
- R-016 and R-020: their file globs cover `mesh/` and `messaging/`.
- Rule 4 has no enforcer beyond the shape of messaging's interface. Accepted.
