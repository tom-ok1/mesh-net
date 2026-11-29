# 0017: Whoever uses a messaging node owns it and calls it

Status: proposed, implemented. Amends ADR 0005 (the contract an embedder programs against),
ADR 0012 (`MessagingParts`), ADR 0013 (where a publish is checked against the held
patterns after an unsubscribe) and ADR 0015 (what `start_on` takes). Amended by
ADR 0022 (the trait `Runtime` is `Messaging`, in model; `MessagingNode` is gone, a
started node is a `Box<dyn Messaging>`, and `start_on` takes one).

## Context

A messaging node is driven by messaging-runtime's `Runtime`, a loop that owns the
protocol state machine. Since ADR 0005 everything outside that loop reaches it
through two channels: `MessagingHandle` sends a command and waits for a reply, and
`Deliveries` reads a queue of 1024 payloads that the loop fills and, when the queue
is full, drops into.

coordination-node is written against that pair. It came from drone-mesh, where it
was an application on top of the mesh, and ADR 0010 moved it here as it was. Reading
the code on 2026-11-28 showed what that costs now that it is a layer of this
repository.

1. **Nothing is shared.** `start_on` tells the application not to send or publish on
   a clone of the handle, because coordination reads every delivery (ADR 0012).
   `MessagingParts` exists so that one layer takes the node over as a whole. The
   handle can be cloned and nobody may clone it.
2. **The two loops are one future.** `start_on` returns a `select!` over the
   runtime's loop and coordination's driver. Every publish of the engine crosses a
   command queue and a reply channel inside one task.
3. **Code exists only to make up for the queue between them.**
   - `Deliveries` reads a `watch` of the held patterns, so that a publish still in
     the queue after an unsubscribe is skipped (ADR 0013).
   - `Status::deliveries_dropped` counts what the full queue lost.
   - The driver's `flush` and `create` are `async` and wait for the runtime once
     per output. Between the engine's `create_task` and its `commit` sits an await.
   - Two command enums, two command queues.
4. **A burst can lose deliveries that nothing needed to lose.** The runtime takes
   every frame that is ready in one turn of the future, and the driver advances by
   one request to the runtime per turn. This is read from the code, not measured.
5. **The simulator already has the other shape.** coordination-sim owns a
   messaging-sim network and calls `publish`, `send` and `next_delivery` on it.
   Only the driver that ships is written differently.

The loop of `Runtime::run` awaits in one place, its `select!`. Everything it does
with an event or a command is synchronous. So nothing forces a channel in front of
it.

After coordination-node, the handle's users in this repository are meshd, which is
one loop over stdin and the deliveries, and the tests of messaging-runtime and
messaging-node.

## Decision

### A node is a value its user owns

messaging-runtime:

    trait Runtime                   one node as its owner sees it, whatever its link
        send(dst, payload)          -> Result<(), RequestError>
        publish(topic, payload)     -> Result<(), RequestError>
        subscribe(pattern)          -> Result<(), RequestError>
        unsubscribe(&pattern)
        status()                    -> Status
        node_id()                   -> NodeId
        next().await                -> Result<Delivery, RuntimeError>

    LinkRuntime<T, B>               the Runtime over a link
        LinkRuntime::new(node, transport, dial, config)
        LinkRuntime::with_discovery(node, transport, dial, discovery, beacon, config)

- `Runtime` is the abstract name and `LinkRuntime` the concrete one. Until now
  `Runtime` was the struct; it is generic over the link, so a node cannot be held
  without naming a link unless a trait stands in front of it.
- The trait has one implementation. It hides the link's type; it is not a place to
  exchange the runtime, which is what ADR 0015 declined between coordination and
  the mesh. messaging-node and the tests of messaging-runtime hold a
  `Box<dyn Runtime>`.
- `next` returns a boxed future, so that the trait can be used as `dyn`.

- The requests take `&mut self` and return at once. A send that has no route says
  so in its result, as before.
- `next` drives the node: it accepts and dials links, handles what they read,
  fires the protocol's timers, and returns when a payload is delivered to this
  node. Between two calls of `next` the links still read into the node's event
  queue, but no frame is handled and no timer fires, so the owner calls it again as
  soon as it has dealt with the delivery. It may be dropped at any await and called
  again; no delivery is lost by that.
- A node runs for as long as its owner calls `next` and stops when it is dropped.
  There is no handle whose last clone stops it.
- The rule of ADR 0013, that a publish is not delivered after the unsubscribe of
  the only pattern it matched, holds without a `watch`. A frame that arrived
  waits in the node's event queue until `next` handles it, the protocol checks
  the held patterns when it handles the frame, and `next` returns that delivery in
  the same call. One input to the protocol delivers at most once, so no publish
  waits inside the node across a request.
- `RequestError` is `HandleError` without `Stopped`: `NoRoute`, `PayloadTooLarge`,
  `TooManySubscriptions`.
- `Status` loses `deliveries_dropped`. No queue is left that could drop one.
- `Notices` stays a queue of 64 that drops when unread: a notice is for a log.

messaging-node:

    pub struct MessagingNode    one node over any link; not Clone, not generic
    Started     { node_id, local_addr, node: MessagingNode, notices }
    StartedWith { node_id,             node: MessagingNode, notices }

- `MessagingNode` has the methods of `Runtime` as its own. It hides the link: a
  node over QUIC and one over an embedder's channels have the same type, as `Runner`
  did for the loop.
- Behind it is a `Box<dyn Runtime>`, and each call of `next` boxes one future. A
  frame that arrives already costs several allocations.
- A layer above the messaging layer names `MessagingNode` and never the trait
  (R-017).
- `MessagingHandle`, `Deliveries`, `Runner`, `MessagingParts` and `into_parts` are
  removed. The parts of ADR 0012 were kept together by a type; now they are one
  value.

coordination-node:

    coordination_node::start_on(node: MessagingNode) -> Result<StartedOn, StartError>

- The driver owns the `MessagingNode`, in a field named `messaging`. ADR 0016 kept
  `mesh` for names that mean the network of nodes; this one is the node's messaging
  layer. Its one loop waits for a command of the application, a dropped
  subscription or server, the engine's timer, and `messaging.next()`.
- `flush` and `create` are synchronous: the engine's outputs become calls, and a
  remote task is created, sent and committed without an await between.
- `start(Config)` is unchanged for the application. `CoordinationHandle`, the one
  command channel left in the stack, stays: an application calls it from many tasks.
- Each layer keeps its own clock (R-001). The engine's timer and the node's timers
  are two sleeps in one loop.

meshd owned its node the same way, in a console loop that waited for a line and for
`node.next()`, until ADR 0018 removed it.

### Who needs a handle writes it

An embedder of messaging-node that sends from several tasks puts its own channel in
front of the node, in the task that owns it. How long that queue is and what happens
when it is full is then the embedder's decision. Until now messaging-runtime decided
it for everyone: 1024, and drop.

### Considered and not chosen

- **Keeping `MessagingHandle` as a thin loop over the owned node.** Two shapes of
  one layer would stay, and the `watch`, the dropped counter and the command enum
  with them. Its users would be meshd, which is shorter without it, and tests. It
  is used for one step of the work below, to show that the loop did not change.
- **A trait for the layer above, called from the runtime's loop** (`Upper` with
  `receive`, `poll_timeout`, `handle_timeout`, `poll_output`). coordination's driver
  is more than an engine: it takes 18 commands with replies, two channels of its own
  and a table of servers. The runtime's loop would have to wait on those as well,
  the runtime would gain a type parameter, and the lower layer would call the upper
  one. With an owned node, calls go the way dependencies go.
- **`start_on` generic over the link.** coordination would name `Transport` and
  `Beacon`, which ADR 0015 kept out of it.
- **A `poll_next` written by hand in place of the boxed future.** It saves one
  allocation per call and costs a `select!` written out as a state machine. To be
  done when a profile shows the allocation.
- **One clock and one timer for both layers.** messaging-node would have to expose
  the node's next deadline and coordination would read messaging's time. R-001
  keeps one clock per layer, and two sleeps cost nothing.
- **coordination-node depending on messaging-runtime to reach `Runtime` itself.**
  R-017 keeps coordination on messaging-node, and nothing here needs that changed.

### Order of work

1. messaging-runtime: the loop of `Runtime::run` becomes the owned type with
   `next` and the synchronous requests. `MessagingHandle` and `Deliveries` stay as a
   loop over it. No test changes; the tests of messaging-runtime, messaging-node and
   coordination-node pass as they are.
2. messaging-node gains `MessagingNode`; `Started` and `StartedWith` carry it.
   coordination-node's driver and meshd move onto it.
3. The tests of messaging-runtime and messaging-node move onto owned nodes.
   `MessagingHandle`, `Deliveries`, `Runner`, `MessagingParts`, `HandleError` and
   `Status::deliveries_dropped` are removed.
4. docs/architecture.md, docs/roadmap.md and the crate documentation.

Each step leaves `cargo xtask check` passing.

## Consequences

- An embedder of messaging-node changes how it holds a node: it calls `next` in its
  own loop where it kept `runner.run()` polled, and calls the node where it awaited
  the handle. An application of coordination-node that calls `start` changes
  nothing; one that calls `start_on` passes `started.node` in place of
  `into_parts()`.
- A slow owner now slows the node down where it used to lose deliveries. While the
  owner is not in `next`, no Hello is sent and no frame is handled; the links'
  readers fill the event queue (1024) and then wait. Work that takes long belongs
  in another task. The engine of coordination-node is synchronous and short, and it
  ran in the same task before.
- A test with several nodes has to turn all of them. The tests of messaging-runtime
  and of messaging-node each gain a helper, `Running`, that waits on `next` of every
  node and keeps what each was delivered. A test body is then a sequence of calls
  and waits, without a `select!` over the runtimes.
- Three tests were about the handle and are replaced. "The runtime stops when every
  handle is dropped" becomes "a dropped runtime stops its tasks"; "a queued publish
  is not yielded once no held pattern matches it" becomes "a publish that arrived
  before an unsubscribe is not returned after it"; and coordination-node's "the
  runner stops with the last handle even if a mesh handle is kept" loses its second
  half, which can no longer be written.
- If the protocol ever delivers twice for one input, the second delivery waits in
  the node across a request, and the rule of ADR 0013 needs a check where `next`
  returns it. Nothing enforces that today.
- meshd's `status` line lost `deliveries_dropped=`. Three meshd in a line still
  relayed a publish and a send (`scripts/publish-demo.sh`, run on 2026-11-28)
  before ADR 0018 removed both.
- The runtime's clock starts when the node is built, not when it is first polled,
  so the protocol's time zero and the clock's are the same instant.
- The wire format, the protocol, the engine, both simulators, every link crate and
  every crate boundary are unchanged. harness/arch.toml and R-017 are unchanged.
- `MessagingNode` is not a service type that is cheap to clone. That is the point:
  the type says there is one user.

## Enforced by

- The compiler: the requests and `next` take `&mut self` and `MessagingNode` is not
  `Clone`, so a node has one user. `start_on` takes a `MessagingNode`, which only
  messaging-node makes.
- R-017 (`xtask arch-check`), unchanged: coordination-node still names no messaging
  crate but messaging-node.
- Step 1: the tests of messaging-runtime (18), messaging-node (7) and
  coordination-node (13) passed unchanged over the rewritten loop, with the handle
  still in front of it.
- messaging-runtime `tests/memory.rs`, over owned runtimes:
  `a_publish_that_arrived_before_an_unsubscribe_is_not_returned_after_it`,
  `deliveries_survive_a_next_that_is_dropped` and
  `a_dropped_runtime_stops_its_tasks_and_is_seen_as_gone`.
- messaging-node `tests/embed.rs` and `tests/custom_link.rs`, over `MessagingNode`,
  on QUIC and on the in-memory link.
- coordination-node `tests/three_nodes.rs` and `tests/typed_tasks.rs`, unchanged but
  for `start_on(started.node)`, over the one loop.
- That an owner does not block between two calls of `next` is prose.
