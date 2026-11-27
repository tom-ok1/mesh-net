# 0011: The messaging layer: entities and tasks

Status: accepted. Depends on ADR 0010. Amended by ADR 0012: the crates are
coordination-proto, coordination-sim and coordination-node, the node starts on a mesh
node the caller started, and several interface names changed. ADR 0013 changes how
entities are published and read: on the topic that is their id, with no id in the
envelope, and only by the nodes whose subscriptions cover them. ADR 0014 changes the
typed entry, the kinds, the task messages and outcomes, the wire format and the
interface: bodies are derived with serde and encoded as CBOR, a kind is the hash of
a type's name, a task can be cancelled, and handlers are the accept list.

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
| messaging-proto | Envelopes, their codec, the stores and the engine; the traits an application's types implement (Typed entry). Sans-IO: deliveries, local requests, the time and random task ids are inputs; publishes, sends and events are outputs | mesh-wire |
| messaging-sim | Deterministic: one messaging-proto engine per node of a mesh-sim network | messaging-proto, mesh-sim, mesh-wire |
| messaging-node | The composition: starts mesh-node, drives the engine on the embedder's tokio runtime. Its API is the interface applications program against | messaging-proto, mesh-node |

messaging-proto follows the rules of mesh-proto: no tokio, no sockets, no OS
randomness in its dependency tree, and no OS-facing std API (R-016).

mesh-sim changes in two ways:

- It re-exports the types its API names (`Config`, `Time`, `NodeKey`, `LinkId`,
  `Addressed`, `SendError`), as mesh-node does for its own, so messaging-sim names
  no mesh-proto or mesh-identity type directly and rule 2 of ADR 0010 holds as
  written.
- It gains a method that advances time to the next delivery at any node, or to a
  given time if no delivery comes first, and returns that delivery (node, source,
  `Addressed`, payload). messaging-sim calls it with the earliest engine timer as
  the limit, so an engine sees each delivery at the instant it arrives. `delivered`
  and `flooded`, which are logs without times, stay for mesh-sim's own scenarios.

### Clock and timers

messaging-node is the runtime of the messaging layer, as mesh-runtime is the
runtime of the mesh layer, and each reads its own clock. mesh-node's API gains
nothing for it.

- `messaging-node/src/sys.rs` reads the monotonic clock, waits for the engine's
  timers, and once at start reads the wall clock and 32 bytes from the OS random
  source. No other file in the layer does.
- R-001 and R-002 name two files instead of one: `mesh-runtime/src/sys.rs` and
  `messaging-node/src/sys.rs`. harness/expect-baseline.toml gains a budget for the
  second. This is a change of the rules decided here, not a check weakened to get
  green.
- messaging-node spawns nothing (R-003 is untouched). Like mesh-node it returns a
  future that the embedder polls, which drives mesh-node's runner and its own loop.
- Task ids come from a seeded generator inside the engine. The seed is an input:
  the 32 bytes read from the OS at start; messaging-sim derives it from the
  scenario seed. Ids must be unique, not secret. A seed made from the wall clock
  would repeat on a node that starts twice with the same clock, and the owner
  would answer the second process's Create with the first one's task.

### Envelope and body

Messaging reads the envelope and carries the body. It never decodes a body.

| | Envelope (messaging) | Body (application, opaque bytes) |
|---|---|---|
| Entity | id, entity kind, version, live flag, lifetime, accepted task kinds | everything else: position, health, description |
| Task | id, author, owner, assignee, kind, remaining lifetime, state, outcome and cause | spec (the parameters, fixed at creation), detail (set with each status) |

- An entity id is 1 to 64 bytes of UTF-8, chosen by the application.
- An entity kind and a task kind are each a `u16` chosen by applications, like a
  topic. Messaging compares kinds and never interprets them.
- A kind names an encoding as well as a meaning: a body of one kind is decoded one
  way. Keeping a kind's body readable across versions is the application's job, and
  a change that old nodes cannot read takes a new number.
- The entity kind tells a receiver how to decode the body. A node that does not
  know a kind still stores, lists and relays the record as bytes.
- A publish that changes the kind of an id is a new version like any other.
- An entity lists at most 255 accepted task kinds.
- A task id is 16 random bytes; the randomness is an input (R-004).

### Entities

- The owner of an entity is the node whose `publish` carries it. Receivers take the
  owner from the flood origin, which the mesh has verified. The envelope has no
  owner field to forge.
- Messaging on the owner assigns the version: one counter per node, across all
  the entities it publishes, starting from the wall-clock time at process start in
  milliseconds times 1000, as the flood seq does (ADR 0005). Applications never
  choose a version.
- A receiver applies an entity when:
  - it holds no record of that id; or
  - the origin is the recorded owner and the version is higher; or
  - the origin is another node with a lower `NodeId` than the recorded owner (two
    nodes publish the same id at once; every node settles on the same one).

  Anything else is dropped and counted. The same rule runs on the publishing node,
  so a publish that would lose fails with `OwnedElsewhere`.
- The envelope carries a lifetime, not a time of day. A receiver's record expires
  that long after it arrived, by the receiver's clock.
- An expired record is forgotten, owner and version included. The next publish of
  that id is then accepted from any node at any version: the entity changed hands,
  or its owner restarted with a clock that went backwards. There is no retention
  period for entities.
- A publish with the live flag off deletes logically: it is a record like any
  other. Reads return it with the flag off and a watch reports it as a deletion. It
  keeps its owner and its accepted kinds, so a task can still be created for it,
  and it expires the same way. An owner that wants no more tasks publishes an
  empty list of accepted kinds.
- Nothing is retransmitted. The application republishes at its own rate, and each
  publish takes a new version and restarts the lifetime. A node that joins later
  learns an entity at its next publish.

### Tasks

States:

    PENDING → RUNNING → DONE (ok or failed)

| State | Meaning |
|-------|---------|
| PENDING | Created; no agent has started it |
| RUNNING | An agent on the owner's node took it |
| DONE | Ended, ok or failed. A failure names its cause: the agent, expired, or kind not accepted |

drone-mesh's finer states (SENT, MACHINE_RECEIPT, WILCO, EXECUTING, REPLACED) are
dropped. That the owner has the task is not a state: the author knows it from the
first Status. Progress inside RUNNING goes in the detail. Replacing a task is
cancelling it and creating another; cancelling is not part of this decision.

A task is held by two nodes only, its author and its owner, and nothing about a
task is published. ADR 0005 left that choice to messaging. Publishing status made
every node store every task, with no way to forget one whose end it missed, and
let a status be lost on a path where the creation got through. Three messages, all
by `send`:

| Message | From, to | Carries |
|---------|----------|---------|
| Create | author to owner | the whole task |
| Query | author to owner | the task id |
| Status | owner to author | the task's envelope and detail as they are now, or "unknown" for an id the owner does not hold |

- **Creation**, on the author's node. The engine looks up the record of the
  assignee. No record: `UnknownAssignee`. The kind is not among the entity's
  accepted kinds: `KindNotAccepted`. Otherwise the task (PENDING, owner = the
  entity's owner) goes as a Create to the owner; `NoRoute` fails the creation and
  nothing is stored. If this node is the owner the task is taken locally.
- **Arrival**, on the owner's node. A Create is accepted only if the delivery's
  `src` is the task's author, its owner field is this node, and this node holds a
  record of the assignee that it published itself. The engine stores the task and
  answers with a Status. A kind the entity does not accept is stored as DONE,
  failed. So is a Create with no lifetime left (cause: expired), which is never
  handed to the agent; an earlier copy that arrives after it with lifetime left
  finds the id held and changes nothing. A Create for an id the owner already holds is answered with the current
  Status and changes nothing. A Create that fails the checks is dropped and
  counted.
- **The agent** is a local application that attached for an entity this node
  owns. The engine hands it each PENDING task. It moves the task to RUNNING and
  then to DONE, and may change the detail while RUNNING. The rules are the
  engine's, not the interface's: a move backwards, or any change to a DONE task,
  is `InvalidTransition`; a task this node does not own is `UnknownTask`. Only the
  owner's node ever changes a task. Ownership of the assignee is checked at
  arrival only: a task stays with the node that accepted it, even if the entity
  later expires or changes hands.
- **Status.** The owner sends a Status to the author with each change of a task.
  The author applies a Status only if the delivery's `src` is the task's owner,
  the task it holds is not DONE, and the Status is not in an earlier state than
  the one it holds. A task has no version: its state only moves forward, so the
  state orders the Statuses. Two Statuses in RUNNING are not ordered, and the
  one that arrives last sets the detail.
- **What the author sends.** On an interval until the task is DONE: the Create
  again while no Status has arrived, a Query once one has. The author never sends
  a Query before the first Status: `send` does not keep order (ADR 0005), and a
  Query that overtook its Create would be answered "unknown" for a task the owner
  then runs. A Create sent after the lifetime ran out carries a remaining
  lifetime of zero. The owner answers each with a Status, so a lost Status is recovered
  by the next Query and the owner keeps no list of whom to tell. A Query never
  creates a task. The interval is 1 s (`TASK_RESEND_INTERVAL_MS`).
- **Query**, on the owner's node. For a task it holds, the owner answers only if
  the delivery's `src` is the task's author; any other Query is dropped and
  counted. For an id it does not hold it answers "unknown" to the `src`. A
  Query follows a Status, so that means the owner restarted.
- **Lifetime.** A Create carries the task's remaining lifetime. The author
  recomputes it for every transmission; the owner sets its deadline from the first
  copy it receives. A task still PENDING at the owner's deadline is moved to DONE,
  failed, by the engine, with or without an agent attached. A RUNNING task is the
  agent's and has no deadline.
- **Lost.** The author reports a task as lost, and stops, when the owner answers
  "unknown" (it restarted) or a retention period has passed since its last
  Status arrived, or since the creation if none has. This covers a task that
  never reached its owner and an owner that never comes back. Lost is not a state
  of the task: the author cannot write one. A Status from the owner that arrives
  after that is applied like any other, and the task is reported again.
- **Retention.** The owner forgets a task a retention period after it is DONE,
  and never before its own deadline for it, so a Create that arrives late cannot
  start it again. The author forgets a task a retention period after it is DONE or
  lost. The retention period is 60 s (`TASK_RETENTION_MS`). It and the interval
  are constants, not configuration, as the flood window is (ADR 0005).

### Time

No rule compares the clock of one node with the clock of another. Lifetimes are
durations, an entity's version is a counter with one writer, and a task is ordered
by its state. The local time is an input
to messaging-proto (R-001). It is monotonic, so a wall clock that jumps when the
node first synchronises moves no deadline. The wall clock is read once, for the
first entity version.

### Wire format

- Binary. The first byte is the format version, the second the message kind (entity,
  Create, Query or Status); fields follow in a fixed order with explicit lengths. Golden byte
  strings live in messaging-proto's tests, and decoding rejects truncation, trailing
  bytes, oversize and an unknown version, as mesh-wire does.
- One message fits one payload (`MAX_PAYLOAD_LEN`). A publish, a creation or an
  update whose message would not fit fails at the caller with `TooLarge`, as does
  a publish with more than 255 accepted kinds. Nothing is truncated.
- Entities are published on topic 1, the value drone-mesh uses today. The three
  task messages use `send`. Topic 2, drone-mesh's task status, is no longer used.

### Interface

messaging-node offers these operations as a Rust API. Names are settled with the
implementation.

| Operation | Result |
|-----------|--------|
| Publish an entity (id, lifetime, accepted kinds, body), or delete it | applied, or `OwnedElsewhere`, `TooLarge` |
| Read or watch entities | the current records, then each change |
| Create a task (assignee, kind, lifetime, spec) | the task, or `UnknownAssignee`, `KindNotAccepted`, `NoRoute`, `TooLarge` |
| Read or watch tasks | the tasks this node authored or owns, then each change |
| Attach as the agent of entities this node owns | each PENDING task for them |
| Update a task (state, outcome, detail) | applied, or `UnknownTask`, `InvalidTransition`, `TooLarge` |
| Mesh status | mesh-node's `Status`, unchanged |

- These operations take and return envelopes and bytes. They are what an adapter
  that learns kinds at run time uses, such as drone-mesh's HTTP adapter.
- messaging-node is started like mesh-node: with QUIC, or with the embedder's raw
  links and beacon (ADR 0008, ADR 0009).
- messaging-node holds the mesh-node handle and reads every delivery. It does not
  offer raw `send` and `publish` beside messaging: a `send` has no topic, so two
  readers cannot share it.
- The HTTP and SSE form of this interface (drone-mesh docs/meshd-api.md) stays in
  drone-mesh as an adapter over messaging-node. Moving it here needs its own ADR.

### Typed entry

An application that embeds messaging-node in Rust does not handle bytes itself.
The types below are a sketch; names are settled with the implementation.

    pub trait EntityType: Sized {
        const KIND: EntityKind;
        fn encode(&self) -> Vec<u8>;
        fn decode(body: &[u8]) -> Result<Self, DecodeError>;
    }
    pub trait AcceptList: EntityType {
        const ACCEPTS: &'static [TaskKind];
    }
    pub trait TaskType: Sized {
        const KIND: TaskKind;
        fn encode(&self) -> Vec<u8>;
        fn decode(spec: &[u8]) -> Result<Self, DecodeError>;
    }
    pub trait Accepts<T: TaskType>: EntityType {}

    node.publish("drone-a", lifetime, &Drone { .. })
    node.entities::<Drone>()             each item: Result<Seen<Drone>, Undecodable>
    node.create_task(&seen_drone, lifetime, &GoTo { .. })     where Drone: Accepts<GoTo>

- The traits and the kind types live in messaging-proto, which is pure, so a crate
  of domain types shared with client applications implements them without
  depending on tokio or mesh-node. messaging-node holds only the methods.
- Encoding and decoding happen inside these methods. The engine, the wire and
  messaging-sim see kinds and bytes, as before: the typed entry is a layer over the
  operations above, not a second engine.
- Kinds are an open set. A type is a number and a codec, declared where it is
  used; adding one changes no other node. This is why the engine is not generic
  over one closed set of domain types.
- `Accepts` and `ACCEPTS` are written once. Marker impls cannot be listed, so one
  macro in messaging-proto (`accepts!(Drone: GoTo, Arm)`) emits both the `Accepts`
  impls and the `AcceptList` impl. The list sits in its own trait because a macro
  cannot add a constant to the hand-written `EntityType` impl. It is the default
  for the envelope's accepted kinds, and a publish may narrow it for one entity.
  A type that accepts no task still needs the list, written `accepts!(Map:)`.
- Reading by type returns the records of that kind. A record of the right kind
  whose body does not decode is returned as an error with its id and owner, and
  counted; it is never skipped silently.
- `create_task` does not compile unless the entity type accepts the task type.
  That checks the caller's own code only. Whether the assignee accepts the kind is
  still decided at run time from the envelope it published (`KindNotAccepted`).
- An agent receives tasks as envelopes and branches on the kind itself, decoding
  with `TaskType::decode`.

### What stays in drone-mesh

Its domain types (`Drone`, `Location`, `Health`, the task types), with their kind
numbers and codecs; the HTTP
adapter; the node entity that shows neighbours, built from the mesh status; and
the table of node names, which messaging no longer needs.

### Order of work

1. messaging-proto: envelopes, codec and golden vectors; the stores and their
   rules, with property tests; the engine. AGENTS.md's scope gains "entities and
   tasks live in `messaging/`" (ADR 0010, Scope).
2. mesh-sim re-exports the types its API names and gains the step to the next
   delivery; messaging-sim and its scenarios.
3. messaging-node with its `sys.rs`, the R-001 and R-002 rows of docs/rules.md and
   the baseline entry; a test that starts nodes in one process.
4. drone-mesh replaces its `messaging` crate with messaging-node and keeps its HTTP
   interface.

### Done when

- messaging-sim, on a line, a ring and a 100-node mesh over 20 seeds:
  - a published entity is held by every node that had a path, with the same owner
    and version; after a partition heals, the next publish converges;
  - two nodes that publish the same id converge: every node holds the entity of the
    lower `NodeId`, and the other's publish fails;
  - an owner restarted with its clock set back is applied again everywhere once its
    old records expire;
  - a task created at A for an entity of C, relayed by B, reaches C, and its final
    state reaches A; with the first Create lost the retransmission delivers it;
    with a Status lost the next Query delivers it;
  - a task that cannot reach its owner within its lifetime is never executed; it
    is reported expired at the author if a Create reaches the owner later, and
    lost if none does;
  - a Create that arrives again, duplicated or delayed up to the task's lifetime,
    is handed to the agent once;
  - after the owner restarts, a Query is answered "unknown": the task is reported
    lost at the author and is not handed to the agent again;
  - no author sends a Query before the first Status of that task; a Create that
    first arrives after its lifetime is answered DONE, failed, expired, and an
    earlier copy that arrives after it is not handed to the agent;
  - a Status whose `src` is not the task's owner is not applied, and a Query whose
    `src` is not the task's author is not answered;
  - a task created for an entity whose newest record has the live flag off
    reaches its owner;
  - no node other than the author and the owner ever holds the task, and both
    forget it after it ends;
  - at the author, with Statuses duplicated and reordered, the state of a task
    never moves backwards and nothing changes after DONE; an owner restarted
    while the task was RUNNING, which runs it again from a late Create, does
    not move it back to PENDING at the author, and its DONE is applied;
  - a task that ends while its author and owner are partitioned for longer than
    the retention period is reported lost and its outcome never reaches the
    author;
  - each node's clock is offset by a different amount, up to hours, in every run.
- messaging-proto: golden vectors; a test that the macro's impls and list agree;
  property tests feed duplicated and reordered
  entity versions and task Statuses to the stores and never see an older version
  applied or a task's state move backwards; a publish, a
  creation and an update one byte over the limit each fail with `TooLarge`.
- messaging-node: a test that starts three nodes in one process, publishes an
  entity, creates a task through a relay and follows it to DONE, ok; two starts of
  the same node give different first task ids.
- drone-mesh's tests and its relay simulation check pass on messaging-node.

## Consequences

- The wire format is not the JSON drone-mesh sends today. All nodes of a mesh
  change together.
- Messaging cannot check a body. Two applications that disagree on an encoding,
  or on what a kind number means, fail in the application, as an undecodable
  record. Entity and task kind numbers are registries kept outside this
  repository; two applications on one mesh must not share a number.
- The compile-time check of the typed entry reaches only code that embeds
  messaging-node in Rust. drone-mesh's applications talk HTTP and JSON to its
  adapter, which learns kinds at run time, so for them a wrong task is still
  stopped by `KindNotAccepted`.
- An agent's dispatch on the task kind is a hand-written match.
- Entity ids are global and any trusted node can take one: by publishing after the
  record expires, or at once with a lower `NodeId`. The trust list is the only
  admission (ADR 0003). Ids that carry their owner would make this impossible, at
  the price of an id applications cannot choose; not done.
- An entity never heard gives `UnknownAssignee`. drone-mesh answers `NO_ROUTE`
  there today by guessing the node from its name.
- A relay on the path can forge the creation of a task and its status, since the
  `src` of a `send` is not authenticated (ADR 0003). Messaging holds no keys and
  trusts the delivery's `src`; the fix is the roadmap's end-to-end authenticity of
  Data, in the mesh layer. Publishing status would have signed it, at the price of
  every node storing every task.
- Only the author and the owner see a task. Another node that wants to know what
  an entity is doing reads it from the entity's body, which the owner publishes
  anyway.
- An author that restarts forgets its tasks and nobody tells it again. The owner
  carries on.
- An owner that restarts before its first Status reached the author takes the
  retransmitted Create as a new task and hands it to the agent again. After the
  first Status only Queries are sent, which never create. Across an owner restart
  inside that window a task is delivered at least once, not exactly once.
- A task cannot be cancelled or replaced. A cancel fits as a flag on the Query,
  which is already repeated; it needs its own decision.
- An owner that restarts with its clock set back publishes versions below the ones
  receivers remember, and is ignored until their records expire: one lifetime, and
  the 60 s of the flood window (ADR 0005; ADR 0006 does not cover floods).
- Once a record has expired, a recorded older publish of it replayed by a trusted
  node is accepted (ADR 0005, Consequences). If its origin is the present owner or
  has a higher `NodeId`, the owner's next publish replaces it. If its origin has a
  lower `NodeId` than the present owner, the replay wins: the owner's publishes
  fail with `OwnedElsewhere` until the replayed record expires, and the replay can
  be repeated once the mesh has forgotten that origin's floods (60 s). So a
  trusted node can take an id with the old publish of any node whose `NodeId` is
  lower than the owner's, not only with its own. Remembering versions past expiry
  would stop that and bring back the wait above; not done.
- Ownership moves unevenly. A node with a lower `NodeId` takes an id at once. A
  node with a higher one waits until every node's record has expired, a deletion
  included, since a record with the live flag off still has its owner.
- An owner that restarts forgets the tasks it held, the expired ones included. A
  Create still in transit with lifetime left is then run, and an author that had
  been told "unknown" and reported the task lost reports it again from the first
  Status that is not behind the state it holds. Until the second run catches up,
  the author shows RUNNING for a task that is PENDING at the owner. Lost
  therefore means the author stopped asking, not that the task can never run.
- A task has no version, so a Status in RUNNING that arrives late puts an older
  detail back. The answer to the next Query corrects it, within one interval. An
  application whose detail must never go back carries its own counter in it.
- The author stops asking a retention period after the owner's last Status. A
  task that ends during a longer partition is reported lost and its outcome
  never reaches the author, since the owner sends each Status once and forgets
  the task a retention period after it is DONE. For the same reason a task that
  has not reached its owner is given up after a retention period, whatever its
  lifetime.
- A task for an entity whose record just expired fails with `UnknownAssignee`. The
  application chooses a lifetime that covers the publishes it expects to lose.
- A lifetime ignores the time a message spends in transit. A task that waits in a
  relay's queue lives that much longer.
- Every entity publish is still a flood. The cost in ADR 0005 stands.
- The engine fails a task it was never able to hand to an agent. An agent that
  takes a task and then stops leaves it open on the owner, and the author keeps
  sending Queries for it; as today, but on two nodes instead of all.
- Each open task costs one Query and one Status per interval on the path between
  author and owner.
- There are two files that read a real clock, one per layer.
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
- R-001 and R-004: the time and the task id seed reach messaging-proto as inputs.
- R-001 and R-002, reworded: clippy still rejects a clock read or a sleep anywhere,
  and the only `#[expect]` budgets are the two `sys.rs` files (R-006 ratchet).
- Golden vectors and the store property tests in messaging-proto.
- The messaging-sim scenarios of the done criterion, including the clock offsets,
  which keep "no rule compares clocks" true.
- The messaging-node test.
- Topic value 1 and the registries of entity and task kinds are prose: the mesh
  assigns no topic values (ADR 0005), so a mesh that mixes messaging nodes with
  other embedders must keep the others off that topic.
