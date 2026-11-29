# 0022: A model layer below messaging and coordination

Status: proposed, implemented. Amends ADR 0010 (the layers and R-017), ADR 0012
(messaging-types and the contract crates of R-017), ADR 0015 (a trait between
coordination and the messaging layer, which it did not choose), ADR 0016 (the crates
of the messaging layer and the contract crates of R-017), ADR 0017 (the `Runtime`
trait, `MessagingNode`, and what `start_on` takes), ADR 0019 (whom the promises of a
node and of the delivery of a publish bind) and ADR 0021 (where its vocabulary lives,
the `Runtime` and `MessagingNode` it extends, and what coordination-proto names).

## Context

ADR 0017 made a messaging node a value its owner holds and calls. messaging-runtime
defined it as a trait, `Runtime`, with one implementation, `LinkRuntime`.
messaging-node wrapped it in a struct, `MessagingNode`, so that a layer above the
messaging layer could hold a node without naming the trait: R-017 keeps coordination
away from messaging-runtime.

After ADR 0021, `MessagingNode` held a `Box<dyn Runtime>` and nothing else. Its eleven
methods (`node_id`, `request`, `notify`, `respond`, `open_channel`, `close_channel`,
`publish`, `subscribe`, `unsubscribe`, `status`, `next`) each called the same method
of the trait, and their docs repeated the trait's, give or take a sentence. Every
method ADR 0021 added was written twice.

The trait and the four types defined next to it, `NextEvent`, `Status`,
`RequestError` and `RuntimeError`, need neither tokio nor a frame. Besides each other
they name `NodeId`, `Topic`, `Pattern`, `ChannelId`, `RequestId`, `ResponseToken`
and `Event`, which ADR 0021 put in messaging-types, and `Counters`, which
messaging-proto defined.

messaging-types was already the crate both layers depend on. messaging-wire
re-exports it, and coordination-proto and coordination-sim name it directly. It lived
in `messaging/`, so R-017 named it among the messaging crates a coordination crate
may use.

## Decision

### Three layers

    coordination  ->  model  <-  messaging

| Layer | Directory | Crates |
|-------|-----------|--------|
| Coordination | `coordination/` | coordination-proto, coordination-sim, coordination-node |
| Messaging | `messaging/` | messaging-wire, messaging-identity, messaging-proto, messaging-link and its implementations, messaging-runtime, messaging-sim, messaging-node |
| Model | `model/` | model |

- messaging-types moves to `model/model` and is renamed model (`model::…`). Its values
  do not change. The vocabulary of ADR 0021 (`ChannelId`, `RequestId`,
  `ResponseToken`, `Event`) is model's from now on.
- model also holds the port, the `Runtime` of ADR 0017 under a new name, with the
  methods ADR 0021 gave it:

      trait Messaging: Send                         one messaging node as its owner sees it, whatever its link
          node_id()                                 -> NodeId
          request(dst, channel, payload, deadline)  -> Result<RequestId, RequestError>
          notify(dst, channel, payload)             -> Result<(), RequestError>
          respond(token, payload)                   -> Result<(), RequestError>
          open_channel(peer, channel)               -> Result<(), RequestError>
          close_channel(peer, &channel)
          publish(topic, payload)                   -> Result<(), RequestError>
          subscribe(pattern)                        -> Result<(), RequestError>
          unsubscribe(&pattern)
          status()                                  -> Status
          next()                                    -> NextEvent<'_>
      NextEvent<'a>                                 the boxed future of next
      Status, Counters, RequestError, RuntimeError

  The methods and what their docs promise do not change. The three sentences only
  `MessagingNode`'s docs had are added to the trait's: whatever answers a request may
  see several copies and answers each, a notification arrives as
  `Event::Notification`, and work that takes long belongs in another task.
- model stays pure (R-010, R-016): no tokio, no frame and no workspace dependency.
  The trait names `std::future::Future`, `std::pin::Pin` and `std::time::Duration`
  only.
- `Counters` moves with `Status`, which holds it. messaging-proto counts, so it
  depends on model and re-exports `Counters`; `messaging_proto::Counters` still
  names it. It stays `#[non_exhaustive]`: messaging-proto only adds to the fields of
  a default value. messaging-wire, which never encodes it, does not re-export it.
- An implementation lives in another crate and has to build these values. `Status`
  is no longer `#[non_exhaustive]`, so that the compiler makes every implementation
  fill every field. `RuntimeError` has a public constructor,
  `RuntimeError::new(detail)`; its field stays private. `RequestError` stays
  `#[non_exhaustive]`: an implementation only returns its variants.
- How a `MessageError` of messaging-proto becomes a `RequestError` is a private
  function of messaging-runtime, no longer a function of the type.
- `MAX_OPEN_CHANNELS` stays in messaging-proto, which model cannot name. The message
  of `RequestError::TooManyChannels` therefore no longer prints the number.
  `MAX_SUBSCRIPTIONS` was in messaging-types already, and the message of
  `TooManySubscriptions` keeps it.
- `dyn Messaging` implements `Debug` and shows the node's id, so that a type holding a
  `Box<dyn Messaging>` can derive `Debug`, as one holding a `MessagingNode` could.

### The forwarding wrapper goes

- messaging-runtime: the `Runtime` trait and the moved types are deleted.
  `LinkRuntime` implements `model::Messaging`; its name, its constructors and
  `take_notices` stay. Its public items are `LinkRuntime`, `Notice`, `Notices`,
  `RuntimeConfig`, `random_run` and `wall_clock_ms`. It re-exports nothing any more:
  the vocabulary, `Counters` and the limits of messaging-proto were there only for
  messaging-node and the crate's own tests, which take them from model and
  messaging-proto.
- messaging-node: `MessagingNode` is deleted. `Started.node` and `StartedWith.node`
  are `Box<dyn Messaging>`. messaging-node re-exports `Messaging` and `NextEvent`
  with everything it re-exported before, so an embedder that names only
  messaging-node still finds every name but `MessagingNode` there.
- coordination-node depends on model and names the port and its values from there:
  `start_on(messaging: Box<dyn Messaging>)`, and the driver's field
  `messaging: Box<dyn Messaging>`. It keeps messaging-node for what `start(Config)`
  composes and for what its signatures name from it: `Notices`, `Notice` and the
  start error. Its public name `MessagingNode` becomes `Messaging`;
  `MessagingStatus`, `RuntimeError` and `NodeId` keep their names and now come from
  model. `start(Config)` and `CoordinationHandle` do not change.

### What ADR 0019 and ADR 0021 now say

The implementation of ADR 0019 and ADR 0021 is unchanged; this section says how
their text reads with the port in model.

- ADR 0021, Vocabulary: "messaging-types stays the only messaging crate
  coordination-proto names (R-017)." Replaced: coordination-proto names no messaging
  crate, only model. The same holds for its Enforced by: "coordination-proto names
  messaging-types only" reads model.
- ADR 0021, The runtime and the node: where it says `Runtime` and `MessagingNode`,
  read `Messaging`. They gain nothing that `Messaging` does not have.
- The rows N1 to N18 of a node and D1 to D6 of the delivery of a publish (ADR 0019)
  are written as promises of the messaging layer. `start_on` accepts any
  `Box<dyn Messaging>`, so they are promises every implementation of `Messaging`
  must keep: coordination's fault model and its rows T1 to T10 rest on them.
  `LinkRuntime` is the implementation the tests of ADR 0019 and ADR 0021 check, as
  far as they check it (ADR 0019, Enforced by). Nothing checks another
  implementation; none exists.
- Results and notices reach the owner through `next` of the port (ADR 0021, The
  runtime and the node). Since `start_on` takes nothing but the port, that is the
  only way left to coordination. messaging-runtime's `Notices`, which drop when
  unread, stay with whoever built the node, as before.

### R-017

- Layers, lowest first: model, messaging, coordination. Every product crate lives
  directly under its layer's directory.
- No crate depends on a higher layer.
- Any crate may depend on a crate of the model layer.
- A coordination crate depends on no messaging crate but messaging-node and
  messaging-sim, and messaging-link-memory as a dev dependency only (ADR 0015).
  messaging-types leaves that list: as model, every layer may use it.

### Why here, and why this name

- The trait goes into a crate both layers already depend on. Dependencies keep
  pointing downward, and coordination names the port without depending on any
  messaging crate but the composition it already used.
- The crate now holds a port and not only values, so "types" no longer names it.
- "domain" was not chosen: in this repository the word means an application's own
  types, what a drone is and what GoTo means (ADR 0010, docs/architecture.md), which
  AGENTS.md keeps out of the repository. model holds none of them.

## Considered and not chosen

- **The trait in coordination-proto.** Dependency inversion: the user of the port
  defines it and the messaging layer implements it. messaging-runtime and
  messaging-node would depend on a crate of a higher layer, against R-017, and pull in
  its serde and ciborium. The port would belong to one of its two users: an embedder
  of messaging-node that runs no coordination would name a coordination crate to hold
  a node.
- **Keeping `MessagingNode`.** The public API would stay a concrete type that only
  messaging-node makes, and `start_on` would keep taking only what messaging-node
  built. The price is eleven methods that forward to the trait and docs that repeat
  it, written twice for every method added.
- **Keeping the crate under `messaging/`.** The trait would move into messaging-types
  where it is. Coordination would then reach its own port through a crate of the
  messaging layer, and R-017 would keep naming that crate as an exception. R-017 tells
  layers apart by directory (ADR 0010), so the crate both layers share gets one of its
  own.

## Consequences

- `start_on` now accepts any `Box<dyn Messaging>`, so the guarantee of ADR 0012 and
  ADR 0017, that only messaging-node makes what `start_on` takes, is given up. ADR
  0015 kept a trait between coordination and the messaging layer out because it
  would have one implementation. It still has one; an implementation that is not
  the messaging layer could now be passed to coordination. None is built here.
- The promises of ADR 0019 that coordination relies on become a contract of the
  trait, in ADR 0019 and pointed to from `start_on`'s docs, and only `LinkRuntime`
  is tested against it.
- `Counters` moved to model with `Status`. Its fields are named after the rules of
  ADR 0021 (M5, M10, M12 to M15, M17 to M19), and `Status` also counts writer
  queues, the neighbour limit, the beacon and messaging-runtime's `Notices`. The
  port's status is shaped by this messaging protocol and its runtime: another
  implementation would fill those fields with zeros or with counts the names do not
  describe. A count added to the protocol or to the runtime changes model.
- `Status` can no longer gain a field without breaking whoever builds it. Today that
  is `LinkRuntime` alone. `Counters` can, since it stays `#[non_exhaustive]`.
- The trait's docs keep `LinkRuntime`'s requirement that `next` be awaited inside a
  tokio runtime, and the requests called from the same one. model names no tokio,
  so that requirement is prose.
- An embedder names `model` where it named messaging-types, and `Box<dyn Messaging>`
  where it named `MessagingNode`. Calls on a node do not change: the methods of a
  `dyn Messaging` are found without the trait in scope. Code that calls them on a
  concrete `LinkRuntime` imports `model::Messaging`.
- An application of coordination-node that calls `start`, or `start_on` with
  `started.node`, changes nothing. One that named `coordination_node::MessagingNode`
  names `coordination_node::Messaging`.
- messaging-proto gains a dependency on model, for `Counters`. It still reaches the
  vocabulary through messaging-wire's re-exports.
- The text of `RequestError::TooManyChannels` no longer names 4 096. No test read it;
  `MessageError::TooManyChannels` of messaging-proto still prints it.
- The wire format, the protocol state machines, the engine, both simulators and every
  link crate are unchanged. No test changed what it asserts: the `Running` helpers of
  messaging-runtime's and messaging-node's tests hold `Box<dyn Messaging>`, and
  coordination-node's `tests/out_of_range.rs` builds one.
- drone-mesh was not looked at. ADR 0011 says it keeps its data types in a crate named
  mesh-model; that crate is unrelated to this one.

## Enforced by

- R-017 (`xtask arch-check`): the layer directories are `model`, `messaging` and
  `coordination`, and the contract crates are messaging-node, messaging-sim and, as a
  dev dependency only, messaging-link-memory. The xtask unit tests
  `every_layer_may_depend_on_a_model_crate` and
  `model_crate_depending_on_a_messaging_or_coordination_crate_is_rejected` are new; the
  other R-017 tests run on the three layers.
- R-010 (harness/arch.toml, `[crate.model]`): model keeps the constraints of
  messaging-types, no workspace dependency and none of tokio, mio, socket2, quinn,
  getrandom, messaging-link and messaging-wire.
- R-016 and R-020: the ast-grep file globs of R-016 cover the crate model, and those
  of R-020 the directory `model/`.
- The compiler: `start_on`, `Started.node` and `StartedWith.node` take and hold
  `Box<dyn Messaging>`; `LinkRuntime`, outside model, builds `Status` and
  `RuntimeError`, and a field added to `Status` fails to compile until every
  implementation fills it.
- Tests: messaging-runtime `tests/memory.rs`, messaging-node `tests/embed.rs` and
  `tests/custom_link.rs`, and coordination-node `tests/three_nodes.rs`,
  `tests/typed_tasks.rs` and `tests/out_of_range.rs`, unchanged in what they assert.
- That an implementation of `Messaging` other than `LinkRuntime` keeps the rows of
  ADR 0019 is prose. Accepted while there is none.
