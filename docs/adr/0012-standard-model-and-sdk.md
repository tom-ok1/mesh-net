# 0012: A standard entity model and an SDK

Status: proposed. Depends on ADR 0011.

## Context

ADR 0011 gave applications a typed entry: implement `EntityType` and `TaskType` for
your own types, write `accepts!`, start messaging-node, poll its runner. Reading
what an application then has to write (messaging-node's `three_nodes` test,
drone-mesh's `mesh-model`) showed the cost:

1. Every type needs a kind number and a hand-written `encode` and `decode`.
2. Every application defines its own entity type, so two applications on one mesh
   cannot read each other's entities: a map cannot draw a drone it has no type for.
3. Reading is in envelopes and events. Following a task to its end is a loop over
   `Event`s matched by id; the agent updates a task by id with a state and bytes.
4. drone-mesh's entity is already generic in shape: one type with a description and
   optional parts for what it is (ontology), where it is (location) and how
   healthy it is. Only part of its health (flight mode, armed) and its task types
   are about drones.

Anduril's Lattice, the reference, splits the same way: one entity model with
optional components for every integration, and task definitions that each
integration brings. It is a reference only; its model is far larger than anything
this mesh needs, and not all of it fits a mesh where every publish is a flood.

Agreed with the human owner on 2026-11-25: ship a standard model if it covers what
drone-mesh does today, keep tasks definable by the application, offer it as a Rust
crate. An HTTP form stays out (ADR 0011, Interface).

## Decision

### Crates

Both in `messaging/`.

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| messaging-model | The standard entity body, its codec, and the `Task` and `Component` traits. Pure | messaging-proto |
| messaging-sdk | What an application depends on: messaging-node's handle, typed with messaging-model | messaging-model, messaging-node |

messaging-model is pure for the reason the traits of ADR 0011 are: a tool that only
reads entities (a map, a recorder) uses the types without tokio or mesh-node.

The engine, the wire and messaging-sim do not change. They still see kinds and
bytes. The SDK is a second typed entry beside the one of ADR 0011, not a second
engine, and messaging-node's `Messaging` stays reachable through `Node::messaging`
for kinds the model does not cover.

### The standard entity

One entity kind, number 1, whose body is:

| Part | Holds |
|------|-------|
| description | text for people |
| ontology | a template (asset, track, geo, operator) and the application's platform type |
| location | latitude, longitude; optionally altitude (MSL, relative), heading, ground speed |
| health | a status (ok, degraded, failed), optionally battery and a message |
| components | the application's own parts, by name |

- Every part is optional.
- What the envelope already says is not repeated in the body: id, owner, version,
  lifetime, the live flag, and the accepted task kinds, which are Lattice's task
  catalog.
- An application adds state the model lacks as a component: a type that derives
  serde's traits and names itself (`impl Component for Flight { const NAME = "flight"; }`).
  A node that does not know a name carries it untouched and can list it.
- The model grows by adding parts. A part moves from an application's component
  into the model when a second application needs it.

### Tasks

Tasks stay the application's. A task type is a type that derives serde's traits and
names its kind: `impl Task for GoTo { const KIND = TaskKind::from_raw(7); }`. No
codec is written.

Which tasks an entity takes is said per entity, at run time:
`node.own("drone-1", lifetime)?.accepting::<GoTo>()`. All standard entities share
one Rust type, so the compile-time `Accepts` check of ADR 0011 has nothing to hold
on to. The envelope's list still decides (`KindNotAccepted`).

### Encoding

Bodies and specs are JSON.

- A part or field added later is ignored by nodes that do not know it; an enum
  value added later reads as `Unknown`. So the model can grow without every node
  changing together, which a positional binary format would not allow.
- The bytes are fixed by golden strings in messaging-model's tests.
- JSON has no NaN and no infinity. An entity whose location or health holds one
  does not encode, so the publish fails at the owner instead of flooding a body no
  node can read; a body with a number too large for its field does not decode. A
  component is refused when it would not read back.
- A change old nodes cannot read takes a new kind number (ADR 0011).

### Interface

    let node = messaging_sdk::start(config)?        or  run(config, async |node| ..)

    let drone = node.own("drone-1", lifetime)?.accepting::<GoTo>();
    drone.publish(&Entity::new(Template::Asset, "Quadcopter").at(location)).await?;
    drone.delete().await?;
    let mut tasks = drone.tasks().await?;           each: Offer
    offer.spec::<GoTo>()                            None for another type
    offer.start(detail) -> Running                  .progress / .succeed / .fail
    offer.refuse(detail)

    node.entities() / node.entity(&id)              Seen<Entity>
    node.watch()                                    Updated, Deleted, Expired, Undecodable
    let task = node.request(&id, lifetime, &GoTo { .. }).await?;
    task.changed().await?                           each state or detail
    task.finished().await?                          Ok, Failed (cause), Lost

- Lifetimes are `Duration`s.
- `changed` follows the node's task events and nothing else, so details come once
  and in the node's order. A caller that fell behind is told so by the watch,
  subscribes again and continues from the task as the node holds it then.
- An inbox hands out only the tasks of its own entity, so a node that owns two
  entities runs two agents.
- `run` drives the node for as long as the application's future runs. `start`
  returns the runner, as messaging-node does. Neither spawns (R-003).
- The SDK reads no clock and keeps no timer (R-001, R-002).

## Consequences

- Rule 4 of ADR 0010, "domain types stay in the application", now reads: the types
  of one application stay there. A vocabulary that every application shares lives
  in messaging-model. The line between the two is a judgment made part by part.
- Entity kind 1 and each component name are taken for every mesh that uses the SDK.
  Task kind numbers and component names are still registries kept by the
  applications.
- JSON is several times larger than the binary bodies ADR 0011 had in mind, and
  every publish is a flood (ADR 0005). A drone with location, health and one
  component is about 300 bytes. If that costs too much on a radio, a compact
  self-describing format (CBOR) takes a new kind number.
- serde and serde_json enter the product's dependency tree, in the two new crates
  only.
- A wrong task type for an entity is found at run time, not at compile time.
- An agent's dispatch on the task type is still written by hand, as a chain of
  `offer.spec::<T>()`.
- The owner must still publish again within the lifetime, and a node that joins
  later sees an entity only at its next publish (ADR 0011). The SDK cannot do this
  for the application without a timer. Republishing from the engine's own timers
  needs its own decision.
- An entity can be seen before its owner is routable: the flood arrives before the
  route. `request` then fails with `NoRoute` and the application asks again, as
  the quickstart example does.
- `task.finished()` returns at the first Lost. A Status that arrives after that is
  still applied by the engine (ADR 0011) and is seen only by a `changed()` on a
  handle the application kept.
- An optional number inside an application's component that is not finite is
  written as null and reads back as absent. Only the standard parts are checked
  field by field.
- Bodies that fail to decode are counted when read with `entities`, not when they
  pass a watch.
- serde reads a struct from a JSON array as well as from an object, so one value
  has more than one accepted encoding. Only the object form is written.
- messaging-sdk's API is consumed by other repositories, like messaging-node's.
- drone-mesh's `mesh-model` maps onto this: its entity onto the standard one, with
  flight mode, armed and GPS state as a component and the mesh-node part as
  another; each variant of its `TaskSpec` becomes a `Task` type.

## Enforced by

- R-014, harness/arch.toml: messaging-model depends on messaging-proto only and has
  no runtime in its tree; messaging-sdk depends on messaging-model and
  messaging-node only, so it cannot reach an engine or a mesh crate (R-017).
- R-016: its file list gains messaging-model.
- R-001, R-002, R-003 (clippy): the SDK cannot read a clock, sleep or spawn.
- messaging-model `tests/body.rs`: golden bytes, a body from a later version,
  components by name, task specs, numbers that are not finite.
- messaging-sdk `tests/sdk.rs`: three nodes on a line; a typed task for a standard
  entity is followed through a relay to DONE, a kind the entity does not accept and
  an unknown entity are refused, a refusal and a failure reach the requester, a
  watcher sees updates and the deletion, each inbox gets its own entity's tasks,
  and an entity of another kind is not read as a standard one; `finished` returns
  for a reader that fell behind by more than the event queue, `changed` reports
  each detail once and in order, and an entity with a NaN is refused at publish.
- `cargo run -p messaging-sdk --example quickstart`.
- That a new part belongs in the model rather than in an application's component
  is prose. Accepted.
