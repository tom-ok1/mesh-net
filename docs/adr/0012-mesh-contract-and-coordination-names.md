# 0012: A narrower mesh contract, and the upper layer is named coordination

Status: accepted. Amends ADR 0010 (contract crates, layer name) and ADR 0011 (crate
names, start, interface names). ADRs 0010 and 0011 keep the names of their day.
Amended by ADR 0016: the mesh layer and its crates are named messaging, and
`MeshParts` and `MeshStatus` are `MessagingParts` and `MessagingStatus`.
Amended by ADR 0022 (messaging-types is model, in the model layer, and no longer a
contract crate; what `start_on` takes is no longer made by messaging-node only).

## Context

A review of the two layers after ADR 0011 was implemented found four gaps between
what the ADRs say and what the code makes impossible, and a set of names that
misled.

1. ADR 0010 lets the upper layer use "the plain types of mesh-wire (`NodeId`)", but
   R-017 allowed the whole crate, which also holds `Frame`, `Lsa`, `Hello` and
   `Flood`. An upper-layer crate could decode a mesh frame and arch-check passed.
2. A delivery carried `src: NodeId` for a send and for a publish alike. The origin of
   a publish is verified at every hop (ADR 0005); the `src` of a send is whatever
   the frame says (ADR 0003). Ownership of an entity rests on that difference
   (ADR 0011), and only the name of a parameter kept the two apart. Both drivers
   also sent any unknown way of addressing down the send path with a wildcard arm.
3. The upper node crate mirrored mesh-node's three start functions and re-exported
   thirteen of its configuration types. Every new way to start a mesh node had to
   be copied, the QUIC address became an `Option`, and mesh-node's notices were
   dropped on the way.
4. "Messaging" names the layer that carries messages. In this repository that is
   the mesh: `send`, `publish`, deliveries. The upper layer holds entities and
   tasks, and a reader met the two names the wrong way round. Inside it, `publish`
   meant an entity upsert above and a flood below, three types were called
   `Status`, the raw and typed forms of one operation had unrelated names, and
   lifetimes were bare integers in a positional argument.

## Decision

### mesh-types is the contract's vocabulary

A new pure crate, `mesh/mesh-types`, holds the plain values a layer above the mesh
names: `NodeId`, `Topic`, `MAX_PAYLOAD_LEN` and `Source`. It depends on nothing and
encodes nothing.

- mesh-wire depends on it and re-exports those names, so no mesh crate changes its
  imports. mesh-wire asserts at compile time that `MAX_PAYLOAD_LEN` is what fits
  in its largest header.
- The contract crates of R-017 become mesh-node, mesh-sim and mesh-types. mesh-wire
  is no longer one: a crate above the mesh that depends on it fails arch-check.
- coordination-proto also forbids mesh-wire anywhere in its dependency tree.

### A delivery says how far its source can be trusted

`Source` replaces `Addressed` and the bare `src`:

    Source::Sent { claimed: NodeId }
    Source::Published { origin: NodeId, topic: Topic }

- mesh-proto's `Output::Deliver`, mesh-runtime's `Delivery` and mesh-sim's `Arrival`
  carry `from: Source` in place of `src` and `to`.
- `Source::verified()` returns the origin of a publish and nothing for a send.
  `Source::claimed()` returns the node either way, for display and for replies.
- The engine has one entry, `receive(now, from, payload)`. It applies an entity
  only from `Published` and a task message only from `Sent`; a future variant is
  dropped and counted. A driver passes the delivery's `from` through and has no
  branch to get wrong.

This does not authenticate a send. A relay can still forge the creation of a task
(ADR 0011, Consequences). It makes the code say which node ids are claims.

### The upper node starts on a mesh node the caller started

    let mesh = mesh_node::start(config)?;
    let (parts, notices) = mesh.into_parts();
    let node = coordination_node::start(parts)?;

- mesh-node's `Started` and `StartedWith` each split into `MeshParts` (node id,
  handle, deliveries, runner) and the notices. Only mesh-node makes a `MeshParts`,
  so the four always belong to one node: the upper layer cannot be started with
  the id of one node and the handle of another.
- One `start` for QUIC and for the embedder's raw links, since both give the same
  parts. `start_with` and `start_with_static` exist in mesh-node only.
- The caller keeps `local_addr` and `notices` of the mesh node.
- coordination-node re-exports only the mesh types its own API names: `MeshParts`,
  `MeshStatus`, `NodeId`, `RuntimeError`. An application names mesh-node for
  configuration.
- The returned `Runner` still drives the mesh node, so there is one future to poll.
  It ends when the last `CoordinationHandle` is dropped or the mesh node stops,
  whichever comes first; a clone of the mesh handle kept by the application does
  not keep it running.
- Coordination still reads every delivery (ADR 0011, Interface). Taking the handle
  does not let an application send beside it.

### Names

The layer, its directory and its crates:

| Before | After |
|--------|-------|
| messaging layer, `messaging/` | coordination layer, `coordination/` |
| messaging-proto, messaging-sim, messaging-node | coordination-proto, coordination-sim, coordination-node |
| `Messaging` in `Started.messaging` | `CoordinationHandle` in `Started.handle`, as mesh-node has `MeshHandle` |
| `MessagingSim` | `CoordinationSim` |

"Coordination" is what the layer is for: nodes agree on what exists (entities) and
on who does what (tasks). The prefix is not `mesh-`, so a crate's name still shows
its layer. It promises no consensus; ADR 0011's rules are unchanged.

The interface:

| Before | After | Why |
|--------|-------|-----|
| `publish`, `publish_raw`, `publish_accepting` | `publish_entity`, `publish_entity_raw`, `publish_entity_accepting` | `publish` is the mesh's flood |
| `records()` | `entities_raw()` | the raw form of `entities::<E>()`, as `_raw` is elsewhere |
| `Record` | `EntityRecord` | says what it records |
| `Typed<T>` | `TypedTask<T>` | says what is typed |
| `wire::Status` | `wire::TaskStatus` | mesh-node has a `Status` too |
| mesh-node's `Status`, re-exported | `MeshStatus` | the same |
| `lifetime_ms: u64` | `lifetime: Duration` | the unit is in the type; the wire still carries milliseconds, rounded up, so a lifetime that is not zero never becomes zero |

`Agent`, `Seen`, `Watch`, `owner`, `author` and `assignee` stay.

## Consequences

- drone-mesh, the one consumer, changes its crate paths, starts mesh-node itself
  and renames the calls above. The wire format is unchanged: old and new nodes
  interoperate.
- An application now depends on mesh-node as well as coordination-node.
- There is one more crate. It exists so that a rule can name it.
- The rule stops a crate above the mesh from depending on mesh-wire and from
  decoding a frame. It does not stop coordination-sim from reading a value of a
  frame type that mesh-sim hands out (`Sim::node` gives the mesh-proto node, whose
  link-state database holds `LsaBody`), nor from `Sim::inject`. Scenarios use both
  to attack the mesh from above. Accepted; narrowing mesh-sim's surface is its own
  decision.
- An application can clone the mesh handle before it splits the node, and send or
  publish beside coordination. Only prose forbids it.
- `Source::claimed()` is an escape hatch: it gives a node id without saying whether
  it was verified. It is needed to answer a send and to print a delivery.
- A `send` still has nothing that tells two readers apart, so coordination still
  takes every delivery of its mesh node. A protocol number on `send` would lift
  that; it is not needed while tasks are the only use of `send`, and it would
  change what every node puts on the wire. Not done.
- The repository is still named mesh-net.

## Enforced by

- R-017 (`xtask arch-check`): the contract crates are mesh-node, mesh-sim and
  mesh-types; unit test `coordination_dependency_on_mesh_wire_is_rejected`.
- harness/arch.toml: mesh-types is pure (R-010) and may not reach mesh-wire;
  coordination-proto forbids mesh-wire transitively.
- R-016: its file list gains mesh-types.
- The compiler: a delivery has no bare `src` to read, `Source` is
  `#[non_exhaustive]`, so a reader states what it does with a new variant, and
  `MeshParts` cannot be built outside mesh-node.
- coordination-node test
  `the_runner_stops_with_the_last_handle_even_if_a_mesh_handle_is_kept` and
  coordination-proto test `a_lifetime_under_a_millisecond_is_not_zero`.
- coordination-proto test
  `an_entity_is_applied_only_from_a_publish_and_a_task_only_from_a_send`.
- mesh-wire's compile-time assertion on `MAX_PAYLOAD_LEN`.
- The names are prose.
