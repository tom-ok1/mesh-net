# 0014: Bodies are derived, kinds are names, and a task has feedback, a result and a cancel

Status: accepted. Builds on ADR 0013. Changes ADR 0011: the typed entry, the kinds,
the task messages and outcomes, the wire format and the interface. The names of
ADR 0012 stand. Independent of ADR 0015.

## Context

Asked by the human owner on 2026-11-27: an application must stop writing encoders
and decoders, and ROS 2 is the reference for how. Proposed and agreed the same day;
"What the implementation decided" below records the names and the points the
proposal left open.

What an application writes today for one entity type and one task type
(coordination-node `tests/three_nodes.rs`): a kind number, `encode` and `decode` for
each, an `accepts!` line, and on the owner a loop over `agent()` with a match on the
kind. Reading the typed entry of ADR 0011 against ROS 2 showed five gaps:

1. Each type carries a hand-written codec. Two applications that share a type share
   it by copying that code.
2. A kind is a `u16` from a registry kept outside this repository. Two applications
   that pick the same number find out when a body does not decode.
3. `TaskType` types the spec only. The detail is bytes in the typed entry too, and
   one field holds the progress while RUNNING and the result when DONE.
4. The accept list (`accepts!`) and the code that runs a task (a match in the
   agent) are written apart. A kind that is listed and not matched stays PENDING
   until it expires.
5. A task cannot be cancelled (ADR 0011, Consequences).

How ROS 2 arranges the same things:

| ROS 2 | What it means here |
|-------|--------------------|
| A type is written once, in `.msg` / `.srv` / `.action`, and a generator emits the code | The Rust type is the definition and `derive` is the generator |
| The middleware owns the bytes: generated type support serialises to CDR and no node handles a buffer | The typed entry owns one body format |
| A type is identified by its name (`sensor_msgs/msg/NavSatFix`); since Iron a hash of its description (RIHS01) travels in discovery | A kind is derived from a name |
| An action is three types: goal, feedback, result | A task type is a spec, a feedback and a result |
| A goal can be cancelled; the server decides how it ends | Cancel is a request the agent answers |
| `create_service(type, name, callback)` declares and implements in one line | Registering a handler is what puts a kind in the accept list |
| `create_client` and `wait_for_service` | A task client that holds the subscription and says when the assignee is ready |

ROS 2 sends a type's name and hash once, when endpoints discover each other. Here
publishers are not advertised (ADR 0013), so whatever identifies a type travels in
every envelope.

## Decision

The engine, the wire codec and the simulator still see kinds and bytes and never
decode a body (ADR 0011, Envelope and body). Everything about types below is in the
typed entry, which stays a layer over the raw operations.

### Bodies are derived

    #[derive(Clone, Serialize, Deserialize)]
    struct Drone { lat: f64, lon: f64, battery: f32 }

    impl EntityType for Drone {
        const NAME: &'static str = "drone-mesh/Drone";
    }

- `EntityType` and `TaskType` lose `encode` and `decode` and require serde's
  `Serialize` and `DeserializeOwned`. An application derives them and writes no
  codec.
- The typed entry encodes every body, spec, feedback and result as one CBOR item
  (RFC 8949), with a struct as a map keyed by field name. The format is the typed
  entry's choice, as CDR is the middleware's in ROS 2. It is not a parameter of a
  type.
- Decoding takes exactly one item. Bytes after it, or an item that is not the type,
  are a `BodyError`, and reading reports the record as `Undecodable`, as today.
- Compatibility across versions of a type, which ADR 0011 left to each hand-written
  codec, becomes three rules. A reader ignores a field it does not know. A field
  added later is an `Option` or has a default. Any other change takes a new name.
- The functions that encode and decode live in coordination-proto beside the traits,
  so a crate of domain types still depends on nothing that needs a runtime. An
  application names serde, and never the CBOR crate.
- The raw operations stay for adapters that learn kinds at run time. "A kind names
  an encoding" (ADR 0011) still holds: a kind made from a typed name means CBOR.

### Kinds are names

- `EntityKind` and `TaskKind` become `u64`: the FNV-1a 64-bit hash of the name's
  UTF-8 bytes, computed at compile time.
- A name is `<application>/<Type>`: `drone-mesh/Drone`, `drone-mesh/GoTo`. The name
  never travels; only the kind does.
- A type states its name and nothing else. Its kind is a function of the type
  (`EntityKind::of::<Drone>()`), not a constant an impl can set, so two types with
  one name are the only way to collide.
- `EntityKind::named("...")` and `from_raw` remain for adapters.

### A task type is three types

    impl TaskType for GoTo {
        const NAME: &'static str = "drone-mesh/GoTo";
        type Feedback = Leg;
        type Result = Arrived;
    }

- The type itself is the spec, as today. `Feedback` and `Result` are serde types;
  `()` serves a task that has none.
- The detail field of a Status is unchanged. While RUNNING it holds a feedback.
  In a DONE that the agent wrote it holds a result, whatever the outcome. In a DONE
  that the engine wrote (expired, kind not accepted, cancelled before it ran) it is
  empty. An empty detail means none: a CBOR item is never zero bytes.
- At the author a typed task is a stream of its steps (PENDING, RUNNING with the
  latest feedback, DONE with the outcome and the result, lost), decoded. A detail
  that does not decode is an error on that step, never skipped.

### Cancel

The author of a task may ask its owner to stop it.

- Create and Query each gain one byte of flags; bit 0 is "cancel requested". Once
  the author has asked, every Create and Query for the task carries it, and one is
  sent at once without waiting for the interval. Which of the two is sent follows
  ADR 0011: the Create until a Status has arrived, a Query after.
- At the owner the flag counts only if the delivery's `src` is the task's author,
  as a Query does. It is then applied by the task's state:

  | The owner holds | What happens |
  |-----------------|--------------|
  | no such task, and the message is a Create | stored as DONE, cancelled, and never handed to an agent |
  | PENDING | moved to DONE, cancelled, by the engine |
  | RUNNING | marked as cancel requested, once; the agent is told |
  | DONE | nothing |

  Every case is answered with a Status, as today. A Create for an id the owner
  holds still changes nothing else.
- A third outcome joins ok and failed: cancelled. The agent ends a RUNNING task as
  cancelled only if it is marked; otherwise the move is `InvalidTransition`. The
  agent may also end a marked task ok or failed: a cancel is a request, and the
  outcome tells the author what came of it.
- There is no CANCELING state. A task still moves PENDING, RUNNING, DONE, so the
  state orders Statuses as before.
- Cancelling a task this node did not author, one that is DONE, or one reported
  lost, fails at the caller.
- A failure gains one cause, spec undecodable: a typed server could not decode the
  spec. The handler is never called.

### Handlers are the accept list

    let (drone, tasks) = node.serve::<Drone>(&id)
        .on::<GoTo, _>(go_to)
        .on::<Arm, _>(arm)
        .start().await?;
    drone.publish(lifetime, &Drone { .. }).await?;

    async fn go_to(task: Running<GoTo>) -> Finished<GoTo> {
        task.feedback(&Leg { remaining_m: 40 }).await;
        if task.cancel_requested() {
            return task.cancelled(None);
        }
        task.succeed(&Arrived { error_m: 0.4 })
    }

- `on::<T>` compiles only if the entity type accepts `T` (`Accepts<T>`, from
  `accepts!`).
- Every publish through `drone` lists exactly the kinds that have a handler.
  `publish_entity` on the handle publishes an entity that accepts nothing, and
  `publish_entity_accepting`, `AcceptList` and `ACCEPTS` are removed. In the typed
  entry an accept list cannot name a kind nothing runs.
- A PENDING task for the entity goes to the handler of its kind. The server decodes
  the spec, moves the task to RUNNING, calls the handler, and writes DONE with what
  the handler returns. Ending a task consumes it, so a handler cannot end a task
  twice or return without ending it.
- `tasks` is a future the embedder polls, like the node's runner. Handlers run
  concurrently inside it and nothing is spawned (R-003). An application that wants
  one task at a time holds its own lock.
- One server per entity id on a node; a second `serve` fails. Tasks of a served
  entity are not offered to `agent()`, which stays for adapters.
- When a server is dropped, the engine ends the tasks its handlers held as DONE,
  failed, by the agent, before any later call of the same caller is served, as a
  dropped `Subscription` is closed (ADR 0013).

### A task client

    let go_to = node.task_client::<Drone, GoTo>(&id).await?;
    go_to.ready().await?;
    let mut task = go_to.create(lifetime, &GoTo { .. }).await?;
    task.cancel().await?;

- A client holds a subscription to the assignee's id for as long as it is open, so
  the record that creation needs (ADR 0013) is there without a separate call.
- `ready` resolves once this node holds a record of the assignee that accepts the
  task's kind. It does not time out; the caller bounds it.
- `create_task` with a `Seen<E>` stays.

### Wire format

    Entity  = kind:u64 version:u64 live:u8 lifetime_ms:u64 count:u8 accept:u64*count
              body_len:u16 body
    Create  = task:[u8;16] author:NodeId owner:NodeId id_len:u8 id kind:u64
              remaining_ms:u64 flags:u8 spec_len:u16 spec
    Query   = task:[u8;16] flags:u8
    Status  = task:[u8;16] held:u8 [author:NodeId owner:NodeId id_len:u8 id kind:u64
              state:u8 detail_len:u16 detail]

- The format version becomes 2 and a version 1 message is rejected.
- State codes 0 to 5 keep their meaning; 6 is DONE, cancelled, and 7 is DONE,
  failed, spec undecodable.
- A flags byte with any bit but bit 0 set is rejected.

### Interface

Changes to the table of ADR 0011, in the names of ADR 0012. Names are settled with
the implementation.

| Operation | Result |
|-----------|--------|
| Serve an entity type with handlers | a handle that publishes the entity, and the future that runs its tasks; or `AlreadyServed` |
| Open a task client for an entity and a task type | the client; `ready`, `create` |
| Cancel a task (raw and typed) | asked, or `UnknownTask`, `Ended` |
| Update a task (raw) | as today, with cancelled as an outcome |

### Considered and not chosen

- **postcard, or another positional format.** A body is then about as small as a
  hand-written one. No field can be added without a new name, a tool cannot print
  a body without the type, and another language needs a port of the format.
  Worth taking up again if airtime measured on a radio link says so.
- **CDR, as ROS 2.** The bytes alone give no interoperation with ROS: discovery,
  topic names and QoS differ. The layout is positional, with the costs above.
- **JSON.** What drone-mesh's applications speak to its HTTP adapter. Larger than
  CBOR, numbers as text, bytes as base64.
- **CBOR with numbered keys** (minicbor, `#[n(0)]`). Small and still evolvable, like
  protobuf field numbers. Every field is annotated by hand, and a type cannot reuse
  the serde derives a JSON adapter needs.
- **An IDL and a generator**, which is what ROS 2 actually does. It pays when
  several languages link the layer. Here one language embeds it and the others go
  through an adapter. CBOR keeps that door open: any language reads it.
- **A kind that hashes the type's schema as well as its name** (RIHS01;
  postcard-rpc's keys). A changed type is then never decoded as the old one. But
  every change, a compatible one included, splits a mesh into nodes that cannot
  read each other, and a schema needs a second derive. ROS 2's work on evolving
  message types (REP-2011) exists because of that limit.
- **The name in every envelope.** A tool could then print it. It costs the length
  of the name in each publish.
- **A codec chosen per type** (an associated type on the trait). Two formats under
  one typed entry means every reader and tool knows both. The raw operations are
  the way out for a type that needs its own bytes.
- **Our own derive** (`#[derive(Entity)]`). A proc-macro crate to save three lines.
- **A request and reply primitive** beside tasks (a ROS service). On a lossy path
  it needs the repeats and the duplicate handling a task already has. A task with a
  short lifetime does it.
- **A CANCELING state.** It would be a fourth state to order Statuses by, for
  something the author already knows: it asked.

### Not decided here

- A prefix per entity type, so that reading by type is a prefix subscription.
- Giving a late subscriber the current value of an entity that rarely changes.
- Publishing a task's status on a topic for observers. ADR 0011 rejected it because
  every node would store every task; since ADR 0013 a publish reaches subscribers
  only, and it would be signed.
- Descriptions of types that a tool can fetch, as ROS 2's `GetTypeDescription`.
- An HTTP adapter that turns any CBOR body into JSON without knowing its type.
- Authenticity of `send` (ADR 0003): a relay can forge a cancel as it can a Create.

### Order of work

1. coordination-proto: the body functions with serde and the CBOR crate, the traits
   without codecs, kinds as hashed names, `accepts!` reduced to the marker impls.
2. coordination-proto: wire format 2, the cancel flag and its rules in the engine,
   the two new state codes, golden vectors and property tests.
3. coordination-sim: the cancel scenarios below.
4. coordination-node: cancel, the typed task stream, `serve`, `task_client`; the
   tests' types lose their codecs.
5. ADR 0011's status line names this ADR; docs/roadmap.md follows; drone-mesh pins
   the new revision, deletes its codecs and names its kinds.

### Done when

- No type in this repository's tests implements `encode` or `decode`, and
  coordination-node's three-node test passes with derived types only.
- coordination-proto:
  - golden bytes for a sample body, so an upgrade of the CBOR crate cannot change
    the format unseen, and for each version 2 message; a version 1 message is
    rejected;
  - the kind of a known name equals a constant written in the test;
  - a body written by a type with one field more decodes as the older type, and a
    body without a defaulted field decodes as the newer; trailing bytes are a
    `BodyError`;
  - a cancelled PENDING task is never offered; the agent is told once of a cancel
    on a RUNNING task however many Queries carry it; ending a task as cancelled
    without a request is `InvalidTransition`; a cancel whose `src` is not the
    author is dropped and counted;
  - with Statuses duplicated and reordered, cancelled ones included, a task's
    state never moves backwards at the author.
- coordination-sim, on a line, a ring and a 100-node mesh over 20 seeds: a cancel
  whose first Query is lost is delivered by the next; a task cancelled before its
  Create reaches the owner is never handed to an agent, however late an earlier
  copy arrives; after the owner restarts, a cancel is answered "unknown" and the
  task is reported lost.
- coordination-node: an entity served with a handler for one of two accepted task
  types lists that kind only, and a task of the other fails at the author with
  `KindNotAccepted`; a feedback and then a result arrive typed at the author
  through a relay; a cancel ends the task as cancelled; dropping a server fails
  the task its handler held.

### What the implementation decided

- The CBOR crate is ciborium. It writes a float in the shortest form that keeps
  its value, so `1.5_f64` is three bytes; the golden body records that.
- `encode_body` returns a `Result`: a hand-written `Serialize` can fail. A typed
  call that cannot encode fails with `Error::Body`, which made coordination-node's
  `Error` no longer `Copy`.
- A typed kind is `EntityKind::of::<E>()` / `TaskKind::of::<T>()`; `named` and
  `from_raw` take any `u64` for adapters.
- The cancel request is visible at both ends as `TaskView::cancel_requested`. The
  owner reports it once as `Event::TaskCancelRequested`, which `watch_tasks` also
  delivers, for a raw agent. A task this node both authored and owns is cancelled
  in place.
- A handler polls nothing to learn of a cancel: `Running::until_cancel_requested`
  resolves when the author asks, beside `cancel_requested`. Without it a handler
  would need a timer, which R-002 forbids outside the runtime clock.
- A handler ends a task with `succeed(&result)`, `fail(Option<&result>)` or
  `cancelled(Option<&result>)`. An end the engine refuses, a cancel nobody asked
  for included, is written as DONE, failed, by the agent, so a served task never
  stays RUNNING.
- The future that runs a server's tasks is `Tasks`; it holds no strong handle, so
  it does not keep the node running, and it ends when the node stops.
- When `Tasks` is dropped, PENDING tasks it was handed go back to `agent()`, and
  the entity, if this node publishes it with a kind listed, is published again
  with none, so no record names a kind that nothing runs. Each server has a
  generation, and its handlers' updates carry it: once the server is released the
  node refuses them, so an update still queued at the drop cannot move a task to
  RUNNING with no handler (found by adversarial review,
  `a_server_dropped_with_its_running_update_queued_leaves_no_task_running`).
- At the author a typed task is `TypedTask<T>`. Its `next` yields
  `Step<T::Feedback, T::Result>` (`TaskStep<T>`): the current step first, then one
  per change, `None` after DONE. A creation through `TaskClient::create` and through
  `create_task` with a `Seen<E>` give the same type.

## Consequences

- An application writes a type, its derives and its name. The codec, the kind
  number and the agent's match are gone.
- Field names travel in every body. By count, not measured: a body of six short
  fields is about 75 bytes where a positional one is about 30. The frame of the
  publish that carries it is 108 bytes and the topic before the payload (ADR 0013).
- coordination-proto depends on serde and a CBOR crate. It stays pure only while
  neither brings a crate its arch entry forbids.
- serde attributes are part of a type's format. `deny_unknown_fields`, a renamed
  field or a changed enum representation break readers, and nothing checks the
  three compatibility rules.
- A map with no fixed order (`HashMap`) encodes differently from one run to the
  next. Nothing compares bodies across nodes.
- A raw publisher on the same mesh must write CBOR to be read by a typed reader.
- A kind is no longer readable: a tool that does not have the type shows a number.
  Two applications collide by choosing the same name, not the same number; the
  application prefix is a convention only.
- An entity accepts a kind while a server with that handler publishes it. A type
  declared in `accepts!` and not registered fails at the author with
  `KindNotAccepted` instead of expiring PENDING at the owner. Nothing forces a
  server to register every declared type.
- A cancel is a request. An agent that ignores it finishes the task as it would
  have, and a task that has not reached its owner when the cancel does is never
  run.
- The engine's own DONE carries no result, so every reader handles a DONE without
  one.
- An author learns that its cancel arrived only from the outcome.
- Each open task client holds one of the node's 64 patterns (ADR 0013).
- There are now four ways in: raw, typed, a server and a client. The raw one is the
  only one an adapter can use.
- The wire format changes again. All nodes of a mesh change together, and
  drone-mesh's bodies change with it.

## Enforced by

- The compiler: the traits have no codec to write; a kind cannot be set by an impl;
  `on::<T>` needs `Accepts<T>`; a handler returns a `Finished<T>`, which only the
  `Running<T>` it was given can make.
- coordination-proto `tests/codec.rs` (golden version 2 messages, version 1
  rejected, flags), `tests/body.rs` (golden body, the three compatibility rules,
  trailing bytes) and `tests/engine.rs` (`a_kind_is_the_hash_of_its_name` and the
  cancel tests).
- The engine: cancelled only after a request (`InvalidTransition`), and the `src`
  checks on the flag.
- coordination-sim `tests/cancel.rs`, on a line, a ring and 100 nodes over 20
  seeds, and coordination-node `tests/typed_tasks.rs`.
- harness/arch.toml, unchanged: coordination-proto's forbidden crates decide whether
  a CBOR crate may be used, and cargo-deny its licence.
- Names, the application prefix and the three compatibility rules are prose.
