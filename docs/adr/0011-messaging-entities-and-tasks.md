# 0011: The messaging layer: entities and tasks

Status: proposed. Depends on ADR 0010.

## Context

ADR 0010 gives this repository a messaging layer between applications and the mesh
layer. This ADR decides what is in it.

The starting point is drone-mesh, which already runs the layer on this mesh
(ADR 0005, "How a messaging layer uses this"): its `messaging` crate is a sans-IO
engine over entity and task stores, `mesh-model` holds the data types, and its
`meshd` serves them to local applications over HTTP (drone-mesh docs/meshd-api.md).
Agreed with the human owner on 2026-11-21 (docs/roadmap.md): the owner of an entity
is the node that publishes it; a task is created by `send` to that node and fails at
once if the entity is unknown or unreachable; task kinds are static types, and an
agent declares the kinds it accepts in its entity.

Reading that implementation showed what has to change on the way in:

1. The logic is generic but bound to drone types (`Components` with flight mode
   and battery, a `TaskSpec` enum of Arm, Takeoff, GoTo) and to JSON.
2. Ownership is not enforced. Any node's entity replaces the stored one if its
   timestamp is newer, and any node's task version replaces the stored one if its
   number is higher.
3. The task rules (only the owner writes, forward only, nothing after a terminal
   state) are in the HTTP handlers, not in the engine. A second interface would
   have to copy them.
4. Decisions compare the clocks of different nodes: an entity's `expiry_ms` and a
   task's `expires_ms` are set by one node's clock and judged by another's. A
   companion computer that boots without clock sync then drops every task as
   expired, or never expires one.
5. The owner of an entity not yet heard is guessed from a table of node names.
6. The task store never forgets a task.
7. It is tested over a real mesh in one process with the wall clock. Partition,
   loss and restart cannot be replayed from a seed.

From the mesh layer (ADR 0005): the origin of a `publish` is verified at every hop; the
`src` of a `send` is not authenticated (ADR 0003).

## Decision

### Crates

All in `messaging/`.

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| messaging-proto | Envelopes, their codec, the stores and the engine. Sans-IO: deliveries, local requests, the time and random task ids are inputs; publishes, sends and events are outputs | mesh-wire |
| messaging-sim | Deterministic: one messaging-proto engine per node of a mesh-sim network | messaging-proto, mesh-sim, and the mesh crates mesh-sim's API names |
| messaging-node | The composition: starts mesh-node, drives the engine on the embedder's tokio runtime. Its API is the interface applications program against | messaging-proto, mesh-node |

messaging-proto follows the rules of mesh-proto: no tokio, no sockets, no OS
randomness in its dependency tree, and no OS-facing std API (R-016).

### Envelope and body

Messaging reads the envelope and carries the body. It never decodes a body.

| | Envelope (messaging) | Body (application, opaque bytes) |
|---|---|---|
| Entity | id, version, live flag, lifetime, accepted task kinds | everything else: position, health, description |
| Task | id, author, owner, assignee, kind, remaining lifetime, state, version, cause | spec (the parameters, fixed at creation), detail (set with each status) |

- An entity id is 1 to 64 bytes of UTF-8, chosen by the application.
- A task kind is a `u16` chosen by applications, like a topic. Messaging compares
  kinds and never interprets them. An application maps its static types to a kind
  and a body in its own code.
- A task id is 16 random bytes; the randomness is an input (R-004).

### Entities

- The owner of an entity is the node whose `publish` carries it. Receivers take the
  owner from the flood origin, which the mesh has verified. The envelope has no
  owner field to forge.
- Messaging on the owner assigns the version: one counter per node, across all
  the entities it publishes, starting from the wall-clock time at process start as
  the flood seq does (ADR 0005). Applications never choose a version.
- A receiver applies an entity when:
  - it holds no record of that id; or
  - the origin is the recorded owner and the version is higher; or
  - the origin is another node and the record has expired (the entity changed
    hands); or
  - the origin is another node with a lower `NodeId` than the recorded owner (two
    nodes publish the same id at once; every node settles on the same one).

  Anything else is dropped and counted. The same rule runs on the publishing node,
  so a publish that would lose fails with `OwnedElsewhere`.
- The envelope carries a lifetime, not a time of day. A receiver's record expires
  that long after it arrived, by the receiver's clock.
- An expired record is no longer listed, and is kept for a retention period so its
  owner and version are remembered. Then it is forgotten.
- A publish with the live flag off deletes: it is a record like any other, reported
  as a deletion, and expires the same way.
- Nothing is retransmitted. The application republishes at its own rate, and each
  publish takes a new version and restarts the lifetime. A node that joins later
  learns an entity at its next publish.

### Tasks

States, as in drone-mesh:

    SENT → MACHINE_RECEIPT → WILCO → EXECUTING → DONE_OK
                                               → DONE_NOT_OK   (from any state)
                                               → REPLACED      (from any state)

- **Creation**, on the author's node. The engine looks up the record of the
  assignee, expired or not. No record: `UnknownAssignee`. The kind is not among the
  entity's accepted kinds: `KindNotAccepted`. Otherwise the task (SENT, version 1,
  owner = the entity's owner) goes by `send` to the owner; `NoRoute` fails the
  creation and nothing is stored. If this node is the owner the task is taken
  locally.
- **Arrival**, on the owner's node. Version 1 is accepted only if the delivery's
  `src` is the task's author, its owner field is this node, and this node owns the
  assignee. A kind the entity does not accept is answered with DONE_NOT_OK.
- **Who writes.** The author writes version 1. Every later version is written by
  the owner, through the agent: a local application that attached for an entity
  this node owns. The engine hands it each SENT task and applies its status updates
  under these rules, which are the engine's and not the interface's: an expected
  version that is not current is `StaleVersion`; a task in a terminal state is
  `Terminal`; a state earlier than the current one is `InvalidTransition`; the same
  state with a new detail is allowed; a node that does not own the assignee gets
  `NotOwner`.
- **Status** is published. A receiver applies a published task only if the flood
  origin is the task's owner field and the version is higher than the one it
  holds. The owner of a task it already holds never changes. Receivers do not check
  transitions: versions may be missed, so any higher version from the owner is the
  truth.
- **Lifetime.** A task carries its remaining lifetime. The author recomputes it for
  every transmission and stops at zero; the owner sets its deadline from the first
  copy it receives. A task still SENT at the owner's deadline is moved to
  DONE_NOT_OK by the engine, with or without an agent attached. After
  MACHINE_RECEIPT the task is the agent's. On the author's node a task still SENT
  at the deadline is reported as unconfirmed; the author cannot write a status.
- **Cause.** A status says who ended the task: the agent, the engine because it
  expired, or the engine because the kind was not accepted.
- **Retransmission**, as in drone-mesh. The author sends version 1 again on an
  interval while the task is SENT and has lifetime left. The owner publishes the
  current version again when it receives a lower one, and republishes every
  version it wrote within a window after writing it.
- **Retention.** A task in a terminal state, or unconfirmed past its deadline, is
  forgotten after a retention period.

### Time

No rule compares the clock of one node with the clock of another. Lifetimes are
durations, and a version is a counter with one writer. The local time is an input
to messaging-proto (R-001).

### Wire format

- Binary. The first byte is the format version, the second the message kind (entity
  or task); fields follow in a fixed order with explicit lengths. Golden byte
  strings live in messaging-proto's tests, and decoding rejects truncation, trailing
  bytes, oversize and an unknown version, as mesh-wire does.
- One message fits one payload (`MAX_PAYLOAD_LEN`).
- Entities are published on topic 1 and task status on topic 2, the values
  drone-mesh uses today. Task creation uses `send`.

### Interface

messaging-node offers these operations as a Rust API. Names are settled with the
implementation.

| Operation | Result |
|-----------|--------|
| Publish an entity (id, lifetime, accepted kinds, body), or delete it | applied, or `OwnedElsewhere` |
| Read or watch entities | the current records, then each change |
| Create a task (assignee, kind, lifetime, spec) | the task, or `UnknownAssignee`, `KindNotAccepted`, `NoRoute` |
| Read or watch tasks | the current tasks, then each change |
| Attach as the agent of entities this node owns | each SENT task for them |
| Update a task's status (expected version, state, detail) | the new version, or `NotOwner`, `StaleVersion`, `Terminal`, `InvalidTransition` |
| Mesh status | mesh-node's `Status`, unchanged |

- messaging-node is started like mesh-node: with QUIC, or with the embedder's raw
  links and beacon (ADR 0008, ADR 0009).
- messaging-node holds the mesh-node handle and reads every delivery. It does not
  offer raw `send` and `publish` beside messaging: a `send` has no topic, so two
  readers cannot share it.
- The HTTP and SSE form of this interface (drone-mesh docs/meshd-api.md) stays in
  drone-mesh as an adapter over messaging-node. Moving it here needs its own ADR.

### What stays in drone-mesh

Its domain types (`Location`, `Health`, `TaskSpec`), encoded into bodies; the HTTP
adapter; the node entity that shows neighbours, built from the mesh status; and
the table of node names, which messaging no longer needs.

### Order of work

1. messaging-proto: envelopes, codec and golden vectors; the stores and their
   rules, with property tests; the engine.
2. messaging-sim and its scenarios.
3. messaging-node and a test that starts nodes in one process.
4. drone-mesh replaces its `messaging` crate with messaging-node and keeps its HTTP
   interface.

### Done when

- messaging-sim, on a line, a ring and a 100-node mesh over 20 seeds:
  - a published entity is held by every node that had a path, with the same owner
    and version; after a partition heals, the next publish converges;
  - two nodes that publish the same id converge: every node holds the entity of the
    lower `NodeId`, and the other's publish fails;
  - a task created at A for an entity of C, relayed by B, reaches C, and every
    status version reaches A; with the first copy lost the retransmission delivers
    it; with a terminal status lost the owner's republish delivers it;
  - a task that cannot reach its owner within its lifetime is never executed and is
    reported unconfirmed at the author;
  - a status published by a node that is not the task's owner is applied nowhere;
  - at every node, the versions seen for one task only rise and its state never
    moves backwards;
  - each node's clock is offset by a different amount, up to hours, in every run.
- messaging-proto: golden vectors; property tests feed duplicated and reordered
  versions to both stores and never see an older one applied.
- messaging-node: a test that starts three nodes in one process, publishes an
  entity, creates a task through a relay and follows it to DONE_OK.
- drone-mesh's tests and its relay simulation check pass on messaging-node.

## Consequences

- The wire format is not the JSON drone-mesh sends today. All nodes of a mesh
  change together.
- Messaging cannot check a body. Two applications that disagree on an encoding,
  or on what a kind number means, fail in the application. Kind numbers are a
  registry kept outside this repository.
- Entity ids are global and any trusted node can take one: by publishing after the
  record expires, or at once with a lower `NodeId`. The trust list is the only
  admission (ADR 0003). Ids that carry their owner would make this impossible, at
  the price of an id applications cannot choose; not done.
- An entity never heard gives `UnknownAssignee`. drone-mesh answers `NO_ROUTE`
  there today by guessing the node from its name.
- A relay on the path can forge the creation of a task, since the `src` of a
  `send` is not authenticated (ADR 0003). Messaging holds no keys and trusts the
  delivery's `src`; the fix is the roadmap's end-to-end authenticity of Data, in
  the mesh layer. Status is not affected: it is published, and floods are signed.
- An owner that restarts with its clock set back publishes versions below the ones
  receivers remember, and is ignored until their records are forgotten. The same
  limit as flood seqs (ADR 0005); ADR 0006 does not cover it.
- A lifetime ignores the time a message spends in transit. A task that waits in a
  relay's queue lives that much longer.
- Every entity publish is still a flood. The cost in ADR 0005 stands.
- The engine fails a task it was never able to hand to an agent. An agent that
  takes a task and then stops leaves it open; as today.
- There are two simulators. messaging-sim depends on mesh-sim, never the reverse.
- messaging-node's API is consumed by another repository; changing it breaks that
  consumer. A second application has no HTTP interface until that moves here.

## Enforced by

To be written with the implementation:

- R-017 (ADR 0010): no mesh crate can name an entity or a task.
- harness/arch.toml entries for the three crates: messaging-proto pure, like
  mesh-proto (R-011); messaging-sim without a runtime (R-013); messaging-node the only
  one that depends on mesh-node. R-016's file list gains messaging-proto and
  messaging-sim.
- R-001 and R-004: the time and task ids reach messaging-proto as inputs.
- Golden vectors and the store property tests in messaging-proto.
- The messaging-sim scenarios of the done criterion, including the clock offsets,
  which keep "no rule compares clocks" true.
- The messaging-node test.
- Topic values 1 and 2 and the registry of task kinds are prose: the mesh assigns no
  topic values (ADR 0005), so a mesh that mixes messaging nodes with other embedders
  must keep the others off those topics.
