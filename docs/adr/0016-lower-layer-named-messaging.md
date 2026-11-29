# 0016: The lower layer is named messaging

Status: proposed, implemented. Amends ADR 0010 (the lower layer's name, its directory
and crates) and ADR 0012 (the contract crates of R-017, the names of the types
coordination-node re-exports). ADRs 0001 to 0015 keep the names of their day.
Amended by ADR 0022 (messaging-types leaves the messaging layer as model, and the
contract crates of R-017 are messaging-node and messaging-sim).

## Context

ADR 0012 observed that "messaging" names the layer that carries messages, and that in
this repository that layer is the mesh: `send`, `publish`, deliveries. It moved the
upper layer off that name, to coordination. The lower layer kept the name mesh.

Mesh is also the name of the product and of the network a node joins. So "mesh"
meant three things: the product, the network of nodes, and one of its two layers.
"mesh-node" was a crate; "a mesh node" was any node. A sentence about the layer and a
sentence about the network read the same.

The owner's model of the stack, top down:

- an SDK or API, not yet built and outside this layer, that applications call;
- coordination, a library distributed from this repository;
- the messaging layer below it, which carries messages between nodes.

## Decision

### The lower layer, its directory and its crates

| Before | After |
|--------|-------|
| mesh layer, `mesh/` | messaging layer, `messaging/` |
| mesh-types, mesh-wire, mesh-identity, mesh-proto | messaging-types, messaging-wire, messaging-identity, messaging-proto |
| mesh-link, mesh-link-tls, mesh-link-quinn, mesh-link-memory | messaging-link, messaging-link-tls, messaging-link-quinn, messaging-link-memory |
| mesh-runtime, mesh-sim, mesh-node | messaging-runtime, messaging-sim, messaging-node |
| `mesh_node::…` and the other underscore forms | `messaging_node::…` |
| `mesh/meshd` | `messaging/meshd` |

A crate's directory, package name and prefix change together.

### Identifiers

| Before | After |
|--------|-------|
| `MeshHandle` | `MessagingHandle` |
| `MeshParts` | `MessagingParts` |
| `MeshStatus` | `MessagingStatus` |
| `MeshStartError` | `MessagingStartError` |
| `MeshTime` (coordination-sim) | `MessagingTime` |
| `mesh_status` | `messaging_status` |
| coordination-node's `StartError::Mesh` | `StartError::Messaging` |

### What keeps its name

- meshd. The product is still called mesh, and meshd is its binary.
- Locals, fields, parameters and methods named `mesh`, `mesh_mut`, `mesh_with` and
  `mesh_subscriptions`, and test names that contain "mesh". There "mesh" is the
  network of nodes, which keeps its name.
- Prose that names the network or the product: "a mesh", "the mesh", "a mesh node",
  "join a mesh".
- Everything on the wire: the signing tags (`mesh-announce-v1`, `mesh-lsa-v2`,
  `mesh-publish-v1`, `mesh-link-proof-v1`), the ALPNs `mesh/1` and `mesh-raw/1`,
  and the TLS server name `mesh`.
- The upper layer: `coordination/`, coordination-proto, coordination-sim,
  coordination-node, `CoordinationHandle`, `CoordinationSim`.

### The upper layer stays coordination

- A facade is the role of one crate, not the name of a layer. The layer still holds
  entities and tasks, so ADR 0012's reason for the name stands.
- ADR 0015 already makes coordination-node the one crate an application depends on.
- If a distribution entry point is needed once the SDK or API has a shape, it is
  added as one crate that re-exports coordination-node, by its own ADR.

Names considered for the upper layer and rejected:

| Name | Why not |
|------|---------|
| sdk, api | name the caller above the layer, not the layer |
| core, platform | name a position, not what the layer holds |
| the `mesh-` prefix | mesh-node would mean the opposite layer from ADRs 0001 to 0015 |
| control, state, sync | each covers only tasks or only entities |

## Consequences

- Between ADR 0011 and ADR 0012 the names messaging-proto, messaging-sim and
  messaging-node meant today's coordination crates. ADRs 0010 and 0011 use them that
  way and are read with the names of their day.
- The wire format is unchanged: old and new nodes interoperate.
- drone-mesh, the one consumer, changes its crate paths, its crate names and the
  renamed identifiers.
- Open worktrees on the old layout (adr-0014-typed-tasks) conflict with the move and
  are rebased by hand.
- `.claude/skills/adversarial-review/SKILL.md` line 21 still says mesh-link. It is
  edited by hand.
- The repository is still named mesh-net.

## Enforced by

- R-017 (`xtask arch-check`): the layer directories are `messaging` and
  `coordination`, and the contract crates are messaging-node, messaging-sim,
  messaging-types and, as a dev dependency only, messaging-link-memory.
- harness/arch.toml: each entry is renamed with the same constraints.
- R-016 and R-020: their ast-grep file globs name `messaging/`.
- The names in prose are prose.
