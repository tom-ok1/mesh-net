# 0024: Each node traces itself, and ids join the traces

Status: proposed, implemented. Amends ADR 0019 (N5: whatever a node
drops, it counts, and now also says which message and why) and ADR 0021 (the
outputs of the protocol and of the engine gain one variant). The wire format does
not change. "Built" says what exists and what building it changed.

## Context

The owner wants three things from this repository:

1. When something goes wrong, to follow it: which message, on which node, why.
2. To see how long things took.
3. A log that says, in order, what a node was doing.

Today the product crates emit nothing. No crate names `tracing` or `log`, and none
prints. What a node tells about itself is pulled:

- `Status` and `Counters` of model, and `Counters` of coordination-proto, through
  `status()`, `messaging_status()` and `counters()`. Every count is a total of the
  node since it started.
- `Notice` of messaging-runtime, "for logging" (ADR 0007), with one variant,
  `LinkRefused`.

Three kinds of fact are lost before anyone can read them:

- **Which message a count was for.** messaging-proto grows a counter in 13 places and
  coordination-proto in 18, and that is all they do there. `statuses_dropped` alone
  stands for five reasons in four places.
- **Why a link ended or a dial failed.** `Input::Down` and `Input::DialFailed` of
  messaging-runtime carry no reason; the `LinkError` stays in the task that saw it.
  The accept loop and the beacon loop drop every error but `Closed`, and
  messaging-link-quinn's beacon does the same when it cannot join the multicast group.
- **How long anything took.** Nothing records when a link, a request or a task began
  and ended.

An application cannot make up for this from outside. coordination-node owns the
messaging node (ADR 0017), so links, retries and drops happen where the application
does not see them. The instrumentation has to be here; where its output goes is the
application's choice.

Other distributed systems follow a message across nodes in one of three ways:

- **A. Context on the wire.** Every message carries a trace id and a parent span id
  (Dapper, W3C Trace Context, gRPC). About 26 bytes a message, and one tree per
  trace.
- **B. Local records, joined by ids.** Each node records what it did, and the records
  are joined afterwards by the ids the protocol already carries (qlog for QUIC, the
  tracer of libp2p's gossipsub, routing protocols).
- **C. Reports on request.** A message asks the nodes it meets to report back (the
  status reports of the Bundle Protocol).

The owner chose B on 2026-11-29.

The ids B needs are on the wire already:

| What | Id | Who can read it |
|---|---|---|
| A request and its response | `src` and `RequestId`, in the `Class` of the Data frame | origin, every relay, destination |
| A channel message | `ChannelId`, with the sender's run and number | origin, every relay, destination |
| A task | `TaskId`, which is its channel's id (`TaskId::channel`) | author and owner; a relay sees it as the channel |
| A publish | `origin` and `seq` | every node on the tree |
| An LSA | `origin`, `seq` and `run` | every node |
| An entity | its id, which is its topic, and its version | publisher and subscribers |

## Decision

### Who emits what

    pure crates            say what happened as values, in their outputs
    runtime and node       turn those values, and what they do themselves, into
                           spans and events of `tracing`
    application            installs a subscriber: lines on a terminal, or an exporter

- **The pure crates name no tracing crate**: model, messaging-wire,
  messaging-identity, messaging-proto, messaging-sim, coordination-proto and
  coordination-sim (R-016). `tracing` writes to a dispatcher that is global to the
  process; in these crates everything that leaves is an output
  (docs/architecture.md, Sans-IO). The link contract, messaging-link, names none
  either: it returns its errors to whoever drives it.
- **messaging-runtime, messaging-link-quinn and coordination-node depend on
  `tracing`** and emit through it. quinn already does, so the crate is in the tree
  of messaging-link-quinn and of every composition today, and the application sees
  QUIC's events through the same subscriber.
- **No product crate installs a subscriber or an exporter.** Without one, a span or
  an event costs one check of whether anyone listens.
- **No crate reads a clock for this** (R-001). The subscriber stamps events and
  times spans.

### Diagnostics: a count names its message

messaging-proto and coordination-proto each gain a type `Diagnostic` and a variant
`Output::Diagnostic(Diagnostic)`. The counters of a node sit in a private type with
one writer, which takes a diagnostic, grows the counter its variant names and pushes
the output. The node and the engine cannot reach the counters, so a count without a
diagnostic cannot be written.

messaging-proto:

| Counter | Diagnostic | It names |
|---|---|---|
| `frames_malformed` | `Malformed` | the link |
| `frames_unroutable` | `Unroutable` | `src`, `dst`, the class, the channel if the frame is stamped, and the reason: no route, or no ttl left |
| none | `Relayed` | `src`, `dst`, the class, the channel if the frame is stamped, the link it left on |
| `messages_untrusted` | `Untrusted` | the claimed `src`, `dst`, the class |
| `responses_unmatched` | `Unmatched` | `src`, `dst`, the request id |
| `responses_stale` | `StaleResponse` | `src`, `dst`, the request id, the channel, the number |
| `notifications_stale` | `StaleNotification` | `src`, `dst`, the channel, the number |
| `notifications_unopened` | `Unopened` | `src`, `dst`, the channel |
| `messages_old_run` | `OldRun` | `src`, `dst`, the class, the channel, the run in the stamp |
| `requests_timed_out`, and `requests_timed_out_early` when it made room | `TimedOut` | the request id, `dst`, and the reason: its deadline, or to make room |
| `request_retransmissions` | `Retransmitted` | the request id, `dst`, the link it went out on |

- The class of a Data frame is a request or a response, each with the id of the
  request, or a notification.
- A diagnostic names a frame as it travelled: on a response, `src` is the
  responder. Whoever emits it swaps the two for a response (Field names).
- `Relayed` is the one diagnostic no counter counts. A relay that sends a Data frame
  on says so, so that a request or a task is followed through the nodes between
  its ends. A publish or an LSA sent on gives none.

coordination-proto:

| Counter | Diagnostic | It names |
|---|---|---|
| `entities_dropped` | `EntityDropped` | the entity, the origin, the version received, the version held, and the reason: its publisher holds a version at least as high, or a node with a lower id holds the record |
| `unsubscribed` | `Unsubscribed` | the entity, the origin |
| `creates_dropped` | `CreateDropped` | the task, the claimed sender, and the reason: not a valid Create for this node, held for another author, or the assignee is not published here |
| `cancels_dropped` | `CancelDropped` | the task, the claimed sender, and the reason: not a valid Cancel, held for another author, or another node owns it |
| `statuses_dropped` | `StatusDropped` | the task, the claimed sender, and the reason: not sent by the owner on the task's channel, unknown task, inconsistent, behind, or after DONE |
| `answers_dropped` | `AnswerDropped` | the task and the purpose of the request it answers, and the reason: the engine no longer waits for it, or it is not an answer |
| `undecodable` | `Undecodable` | how it arrived: a publish, a request or a notification, and from whom |

- A Status that came as the answer to this node's own request has no claimed
  sender: the engine is told the request it answers, not who answered.

A diagnostic holds ids, node ids, numbers and a reason, and never a payload.
`bodies_undecodable` is reported by coordination-node, which emits the event itself.

messaging-sim and coordination-sim keep the diagnostics of every node with the
simulated time, next to its events (`diagnostics(i)`), so a seed that fails can be
read as what each node dropped and when.

### Spans

A span is opened and closed where its lifetime is already known. The runtime holds
open spans in ordered maps beside the state they describe, and removes them at the
same step that removes that state.

| Span | Crate | Opens | Closes | Fields |
|---|---|---|---|---|
| `node` | messaging-runtime | when the runtime is built | when it is dropped | `node`, `run` |
| `dial` | messaging-runtime | before `connect` | when it gives a link or fails | `peer` if known, `source` |
| `link` | messaging-runtime | when a link is admitted | when it is detached | `peer`, `link`, `source`, and `reason` once it ends |
| `request` | messaging-runtime | in `request` | when `next` returns its `Answered` or `TimedOut` | `src`, `request`, `dst`, `channel` |
| `coordination` | coordination-node | when the node's coordination starts | when its runner ends | `node` |
| `task` | coordination-node | at the first event or request of a task this node authored or owns | at its final state, or when it is lost | `task`, `kind`, `author`, `owner`, `assignee` |
| `turn` | both | before one input is handled | after it and the flush it causes | `input`; TRACE only |

- What a node does on its own is inside its `node` span: the future of `next`, every
  task the supervisor spawns, and the calls of the port. Several nodes in one
  process, as in the tests, can be told apart by it.
- A `request` span's parent is the span current when `request` is called, and the
  `node` span when none is. coordination-node sends a task's requests inside its
  `task` span, so a Create, a Cancel and a DONE are children of their task without
  either crate knowing the other's spans. Such a request is then outside the `node`
  span; its `src` names the node.
- `Input::Down` carries the `LinkError` that ended the link. Its kind is the `reason`
  the `link` span closes with, and its text is the `error` of the event.
- A dial that fails is reported where it fails, inside its `dial` span, with its
  `reason`. A static dial retries in its own task and never reached the runtime's
  loop; `Input::DialFailed` stays as it is.
- A link refused at the neighbour limit is never admitted, so it has no `link` span:
  it is one WARN with `peer`, `source` and `reason`.
- What coordination-node does is inside its `coordination` span, which its runner
  runs in. It and messaging-runtime's `node` span are neither parent nor child of
  each other; both carry the same `node`.
- A `task` span is a child of the `coordination` span, never of a `turn`. It opens
  at the first event or request that names the task: the Create on the author, the
  accepted Create on the owner, or a Cancel that arrives before its Create.
- Whether a `task` span ends is decided once the engine's outputs of one step are
  all taken, not at the event that reports the final state. The owner's DONE
  request leaves in the same step as that event and may come after it; it is made
  inside the span either way.
- The owner's `task` span is let go at the final state and stays open in the
  subscriber while its DONE request runs, since a span closes after its children.
  On the owner a task lasts until the author acknowledged its end, or the request
  gave up.
- A lost task is not over: it can be cancelled, and found again when a Status
  arrives. The span closes at the loss, and each later episode, the Cancel made
  while lost or the task found, is a new `task` span with the same `task`. A state
  already reported is not reported again.
- The span of an application is not the parent of a `task` span. A span stays open
  until its children close, so a task would hold the application's span open for
  as long as it runs. The application writes the `TaskId` it got into its own span
  and joins by it.

### Events and levels

| Level | What |
|---|---|
| ERROR | the node cannot go on (`RuntimeError`) |
| WARN | every diagnostic but a retransmission and a relayed frame; a link refused at the neighbour limit; a link ended at a full writer queue; a publish dropped at one; a dial that failed; an error of the accept loop or of the beacon; a task lost; a task's request the port refused; an entity's body that did not decode |
| INFO | a link up or down; a node reachable, unreachable or restarted; a channel's peer restarted; a task offered, its state changed, its cancel requested, a lost task found; a pattern subscribed or unsubscribed |
| DEBUG | one message: a request sent, received, answered, sent again; a notification; a Data frame relayed; a publish sent or handed over; a request made for a task, with its purpose; a task's detail changed; an entity published, applied or expired |
| TRACE | one frame; one turn of a loop |

A retransmission is DEBUG: on these links it is the protocol working, not a fault.
So is a relayed frame.

Each diagnostic is one event, where the thing it names is:

| Diagnostic | Event | Inside |
|---|---|---|
| `Malformed` | WARN "frame dropped" | the `link` span of the link it arrived on |
| `Unroutable`, `Untrusted`, `Unmatched`, `Unopened`, `OldRun`, `StaleResponse`, `StaleNotification` | WARN "message dropped" | the `node` span |
| `Relayed` | DEBUG "message relayed" | the `node` span |
| `Retransmitted` | DEBUG "request sent again" | the `request` span |
| `TimedOut` | none of its own: it is the `reason` of the WARN "request timed out" | the `request` span |
| `EntityDropped`, `Unsubscribed` | WARN "entity dropped" | where the engine was run |
| `CreateDropped`, `CancelDropped`, `StatusDropped`, `AnswerDropped` | WARN "create dropped", "cancel dropped", "status dropped", "answer dropped" | the `task` span if one is open, else where the engine was run |
| `Undecodable` | WARN "message dropped" | where the engine was run |

- A request that times out gives one WARN, the runtime's, when `next` returns its
  end. The diagnostic leaves earlier, in the step that ended the request, and the
  runtime keeps its reason until then.
- A dropped message never opens a `task` span. A Status for a task this node does
  not hold warns outside any.
- Both layers say "message dropped". The span tells which: `node` or `coordination`.

The `reason` of a link, a dial or a drop is one of these words:

| `reason` | When |
|---|---|
| `closed`, `transport`, `untrusted`, `message-too-large` | the kind of the `LinkError` that ended a link, a dial, an accept or a beacon call; `link-error` for a kind added later |
| `dead` | the protocol closed a link it heard nothing on for the dead interval |
| `full-queue` | a frame that may not be dropped met a full writer queue, or a publish was dropped at one |
| `writer-gone` | the link's writer had ended before the runtime learned of it |
| `stopped` | the runtime was dropped with the link up |
| `neighbour-limit` | a link was refused |
| `other-peer`, `no-address` | a discovered dial reached another node, or had no address to try |
| `malformed` | a frame did not decode |
| `no-route`, `no-ttl` | a relay could not send a Data frame on |
| `untrusted` | also: a Data frame for this node claims a sender outside the trust list |
| `unmatched` | a response names no request this node holds toward its sender |
| `unopened` | a notification on a channel this node has not opened toward its sender |
| `old-run` | a response or a notification stamped with another run of its sender than the one kept |
| `stale` | a response or a notification numbered at or below the highest handed over on its channel |
| `deadline`, `make-room` | a request ended unanswered: at its deadline, or before it to make room for a later one |
| `not-newer`, `owned-elsewhere`, `unsubscribed` | an entity dropped: its publisher holds a version at least as high, a node with a lower id holds the record, or no open subscription covers it |
| `undecodable` | a publish, a request or a notification the engine could not decode or that came on the wrong path |
| `invalid`, `other-author`, `not-published` | a Create dropped |
| `invalid`, `other-author`, `other-owner` | a Cancel dropped |
| `not-owner`, `unknown-task`, `inconsistent`, `behind`, `after-done` | a Status dropped |
| `not-waiting`, `not-an-answer` | an answer dropped |

### Field names

The names are the contract that makes the join work. A name means one thing in every
crate, and an id is written in full, never shortened: with its `Display` where it
has one, and as its number where it has none (`RequestId`, `LinkId`, the run).

| Field | Meaning |
|---|---|
| `node`, `run` | the node emitting, and its run |
| `peer`, `link`, `source` | the neighbour of a link, the link's id on this node, and how the link came: accepted, static, discovered |
| `src`, `dst` | the node a request or a notification claims to come from, and the node it is for. On an event about a response both are those of the request it answers, so `src` is not the responder there. On a message coordination drops, `src` is the sender it claims |
| `request` | a `RequestId`, always with `src`, the node that made the request |
| `class` | what a message is: request, response or notification; on a message coordination could not decode, how it arrived: publish, request or notification |
| `channel` | a `ChannelId` |
| `stamp_run`, `number` | the run and the number in the stamp of a channel message, on the drop they explain. `run` alone is always the emitting node's |
| `task`, `kind`, `author`, `owner`, `assignee` | of a task; `task` prints the same bytes as its `channel`, `kind` is its number, `assignee` the entity it is for |
| `state`, `outcome`, `cause` | a task's state: pending, running or done; when done, ok, failed or cancelled; when failed, agent, expired, kind-not-accepted or spec-undecodable |
| `purpose` | why a request was made for a task: create, cancel or done |
| `origin`, `seq`, `topic` | of a publish or an LSA. `origin` is also the node an event of reachability or of a restart is about, since that is learned from its LSA |
| `pattern` | a pattern subscribed or unsubscribed |
| `entity`, `version`, `live` | of an entity; its publisher is `origin` |
| `held_version` | the version of the record an entity lost to |
| `reason` | why something was dropped, refused or ended, from the list above |
| `error` | the text of the error behind a `reason`, where there is one |
| `interface` | the index of the interface a beacon call was for |
| `input` | on a `turn` of messaging-runtime: up, dial-failed, beacon, received, down or timer; of coordination-node: command, dropped, mesh or timer |
| `len` | the length of a payload or of a frame in bytes |

How a message is followed across nodes:

- A request: search `src` and `request`. The origin's `request` span, the drop or
  the relay on each node in between, and the destination's event carry both.
- A task: search `task`, and the same value as `channel` for what the messaging
  layer did on its behalf.
- A publish: search `origin` and `seq`.

Order within one node is the order of its events. Order across nodes is cause and
effect, sent before relayed before received, not the timestamps: no rule compares
the clocks of two nodes (ADR 0019).

### What is never emitted

- A payload, a body, a spec, a detail or a result. Only `len`.
- The text of a decoder's error. It can quote the value it could not decode, so an
  undecodable body is reported by its entity and its publisher alone.
- A seed or a key.

Topics and node ids are emitted. An entity's id is its topic, so the names an
application chose for its entities appear in its logs.

### What stays as it is

- `Status` and both `Counters`: the totals, pulled. This ADR adds no metric.
- `Notice` and `Notices`. `LinkRefused` is also emitted as a WARN event; `Notice`
  gains no variant.
- The frame version and the coordination format, both 3.
- The transcripts and the checkers of ADR 0023, which see what an application sees.

### Order of work

1. `tracing` in the workspace dependencies, the entries of `harness/arch.toml` and
   the rows of docs/rules.md (Enforced by). Needs the owner's review (CODEOWNERS).
2. messaging-runtime: the `node`, `dial`, `link`, `request` and `turn` spans, the
   error on `Input::Down`, and the events of what the runtime already knows: the
   `Event`s it returns, the refusals, the full queues, the errors it drops today.
   messaging-link-quinn: the WARN of a multicast group it cannot join.
   messaging-proto does not change. This step gives the log and the durations of
   the messaging layer.
3. coordination-node: the `task` and `turn` spans and its events, and a test over
   the in-memory link that follows one task through both layers.
4. `Diagnostic` in messaging-proto and messaging-sim, then in coordination-proto and
   coordination-sim. messaging-runtime and coordination-node emit each one.
5. The example node of ADR 0023 installs a subscriber that writes lines to stderr.
   It is the worked example of what an application does.

## Considered and not chosen

- **Context on the wire (A).** One tree per task across nodes, in any tracing
  backend, without a search. It costs about 26 bytes on every message of links
  that are limited, a new frame version, and a rule for a context that arrives from
  a node whose `src` a relay can forge (ADR 0012). It can be added later for the
  requests of a task alone, if joining by `task` proves too slow in use.
- **Reports on request (C).** Reports are traffic, on the links that have the least
  room for it, and they have to find their way back.
- **`tracing` in the pure crates.** One line at each site instead of a type, a
  variant and its handling in two simulators and two drivers. The pure crates would
  write to a global, the simulators would see strings where they now see values,
  and a test could not assert that a drop gives its reason without installing a
  subscriber.
- **Growing `Notice`.** It is a queue that drops when unread, read by whoever built
  the node. Every new kind of fact would be a variant, and the application would
  still write the code that turns each one into a log line and a span.
- **A subscriber or an exporter in this repository.** The repository ships libraries
  (ADR 0018). Which backend, which sampling and which format are the application's.
- **Logging payloads behind a switch.** A payload is opaque to the messaging layer
  and an application's own to coordination. The application knows what it may log
  and logs it where it holds the value.

## Not decided here

- Whether `Notice`, `Notices` and `Status::notices_dropped` go once the events exist.
  That changes the public API of messaging-runtime, messaging-node and
  coordination-node.
- Whether the in-process run of ADR 0023 keeps the events in its transcripts, for
  reading a failure. Its checkers would still not read them.
- Following an entity or an LSA from node to node in spans. Their events carry the
  ids; nothing opens a span for them.
- Distributions as metrics: round-trip times, retries per request. A backend can
  derive them from the spans; `Counters` does not hold them.
- A node's health seen from another node, over the mesh.
- A link, in the sense of tracing, from an application's span to the `task` span it
  caused. It would join the two without holding the application's span open.
- Why a task was lost. `TaskLost` of the engine does not say whether the owner
  restarted, answered unknown, or stayed out of reach.
- A diagnostic for a publish or an LSA a node sends on. A publish is followed by
  the events of the nodes that hand it over, not by the ones that only pass it.
- Whether messaging-sim's `DataClass` gives way to messaging-proto's `MessageClass`,
  which says the same and carries the request id.

## Consequences

- A trace ends at the node. Following a task across three nodes is a search by
  `task` in a place that holds the logs of all three, which the application has to
  provide. Where logs cannot be collected, each node's log is read on its own.
- A request id is unique within one run of its origin. Ids start at the run
  (ADR 0021), so two runs of a node give the same id only if their ranges meet;
  the `node` span's `run` tells them apart on the origin.
- A relay now reads the request id of a frame it drops or forwards, to name it. It
  still decides by `dst` and `ttl` only.
- The field names and the span names are relied on by whatever the application
  builds on them. Renaming one is a breaking change that no compiler reports.
- `Output` of messaging-proto and of coordination-proto each gain a variant. Neither
  is `#[non_exhaustive]`, so every match on them stops compiling until it handles
  the diagnostic: the simulators, messaging-runtime and coordination-node.
- A node that receives many frames it drops makes one output and one event for
  each. With no subscriber the event is one check; the output is always built.
- A relay makes one output for every Data frame it sends on, and a simulator keeps
  each one for as long as it runs. The tests of the six crates, without the
  100-node simulations, took no longer with it (17 to 26 s, as before).
- The simulators check counters against diagnostics after every advance of time,
  so an existing scenario fails if a count and its diagnostic part ways.
  messaging-sim's `Violation` gains a public constructor for coordination-sim's
  check.
- The open spans cost memory in step with what they describe: one per link, per
  pending request and per held task.
- Under tokio's paused clock, as in the in-process run of ADR 0023, a span's
  duration means nothing. The durations that run reports stay those of its
  transcripts.
- quinn's events reach the same subscriber. The application filters them by
  target; the example node keeps them from WARN up. rustls emits nothing in this
  build: its logging is a feature the workspace does not turn on.
- A subscriber that prints lines, as `tracing_subscriber::fmt` does, writes a word
  given as a string in quotes: `reason="dead"`, `state="pending"`. An id or an
  error, given by its `Display`, has none. A search of such lines names the word
  with its quotes.
- A link that ends prints its `reason` twice on the line of "link down": once among
  the fields of the `link` span, which records it at its end, and once on the event.
- An application that installs no subscriber sees no change. drone-mesh was not
  looked at.
- A fault that lasts repeats its WARN: a group the beacon cannot join, every rescan;
  a static dial that fails, every redial; an accept that fails, every time it is
  called again. Nothing limits the rate. The application filters or samples.
- `LinkRuntime` has a `Drop` now, to close the spans of the links that are up with
  `stopped`.
- A request keeps the span it was made in open until it ends. coordination-node
  makes its requests inside `task` spans, which is what is meant. An embedder of
  messaging-node that calls `request` inside a short span of its own sees that span
  last as long as the request.
- coordination-node keeps, for every task that is neither done nor forgotten, what
  it last reported of it, and asks the engine for each task a step touched, which
  copies its view. It does both with no subscriber installed.

## Built

The five steps of the order of work are built.

- **Step 1.** `tracing` 0.1 without its proc macros in the workspace, and
  `tracing-subscriber` for tests. harness/arch.toml gains `[[forbid]]`: a rule with
  its own id over the crates it names, or over every product crate when it names
  none, so R-019 is written once. A name ending in `*` matches by prefix. A rule
  that names a crate the workspace does not have is a violation, so a typo cannot
  switch it off.
- **Step 2.** messaging-runtime emits what Spans, Events and levels and Field names
  say. The supervisor wraps every task it spawns in the `node` span, so a task
  cannot be spawned outside it. messaging-proto, the port and `Notice` are
  unchanged, and the 31 tests of `tests/memory.rs`, which install no subscriber,
  pass as they were.
- **Step 3.** coordination-node emits the `coordination`, `task` and `turn` spans
  and its events. A private module holds the open spans and, for each task, what was
  last reported of it. The engine, the handle and the public API are unchanged, and
  the tests that install no subscriber pass as they were. The capturing subscriber
  of the tests is one module, in messaging-runtime's tests, that coordination-node's
  tests include by path.
- **Step 4.** `Diagnostic` in messaging-proto and in coordination-proto, each in a
  module that also holds the counters, so that only it can grow one. Both
  simulators keep the diagnostics and check them against the counters;
  messaging-runtime and coordination-node emit them. No behaviour of the protocol
  or of the engine changed: the verdicts of `cargo xtask ddil` are the ones
  expected, and the scenarios of both simulators pass as they were, the 100-node
  ones included.
- **Step 5.** The node process of ADR 0023 (`ddil_node`) installs, before its node
  starts, a subscriber that writes one line an event on stderr, which the harness
  already kept as a file per node and run. It is one small module,
  `coordination/coordination-node/examples/ddil_process/trace.rs`, the worked
  example: the events of this repository's crates from a level up, every other
  target from WARN up, no colour codes. `--log LEVEL` of the harness reaches every
  node (default info; trace for the frames and the turns). Each line is stamped
  with the time of the run in milliseconds, the number the records on stdout carry,
  from the node's own clock, which reads none (R-001); `-` until the harness has
  told the node the time. `tracing-subscriber`'s `fmt` is a feature of
  coordination-node's dev dependency only, and brought no new crate. stdout is the
  transcript as before, and the runs over processes on loopback, `nominal` and
  `restart` on the clear profile, gave the verdicts expected. The in-process run
  is unchanged.

What building it changed in this text: the parent of a `request` span, the error on
`Input::Down` instead of a kind on two inputs, no span for a refused link, ids
without a `Display`, what `src` means on a response, `origin` on events of
reachability, the fields `pattern`, `error`, `interface` and `input`, and the list
of reasons; with step 3, the `coordination` span, when a `task` span opens and how
its end is decided, what follows a loss, that an application's span is not its
parent, the fields of a task's state and of a request's purpose, and that a
decoder's error is not emitted; with step 4, one diagnostic for each counter and
one, the relayed frame, without, the class of a message, the reasons of the drops,
the fields `class`, `stamp_run`, `number` and `held_version`, where each diagnostic
is emitted, and that a timed-out request warns once; with step 5, that rustls
emits nothing, and how a line prints a word.

Left untested, accepted:

- The WARN of a task's request the port refuses at once, and the DEBUG of a detail
  that changed.
- The WARNs of a Create, a Cancel and an answer that coordination-node drops. Their
  diagnostics are tested as values in coordination-proto, and the event of a dropped
  Status, which takes the same path, is tested.
- The reason `no-route` as an event. The relay of the runtime's test drops for
  `no-ttl`; `no-route` is tested as a value in messaging-proto.

Not reported:

- A PENDING task handed back to `agent()` when its server is dropped is not
  reported: it does not pass through the engine.

## Enforced by

- R-018 (`xtask arch-check`, `[[forbid]]` in harness/arch.toml): the pure crates of
  R-016 and messaging-link have no crate whose name starts with `tracing`, and no
  `log`, in their shipped tree. xtask unit tests
  `pure_crate_reaching_tracing_or_log_is_rejected_under_r018` and
  `repository_config_keeps_tracing_and_log_out_of_the_pure_crates_and_the_link_contract`.
- R-019 (`xtask arch-check`, `[[forbid]]`): no product crate has
  `tracing-subscriber`, `tracing-opentelemetry` or a crate whose name starts with
  `opentelemetry` in its shipped tree. Dev dependencies are exempt, so tests and
  examples may install one. xtask unit tests
  `product_crate_shipping_a_subscriber_or_an_exporter_is_rejected_under_r019`,
  `subscriber_as_a_dev_dependency_passes` and
  `repository_config_keeps_subscribers_and_exporters_out_of_every_product_crate`.
- The compiler: `Output::Diagnostic` must be handled wherever `Output` is matched.
- By construction, and a check in both simulators: for each node, the diagnostics
  of each kind since it started are as many as the counter of that kind. Each
  simulator pairs diagnostic and counter in its own function, apart from the proto
  crate's, so that the two can disagree. The check runs whenever messaging-sim has
  advanced time, at the end of coordination-sim's `run_for`, and on a node before a
  restart replaces it; every scenario that runs passes through it. messaging-sim
  `every_node_names_as_many_messages_of_each_kind_as_it_counts_under_random_flaps`
  (20 seeds, with crashes) and coordination-sim
  `every_engine_names_as_many_messages_of_each_kind_as_it_counts` make the counts
  non-zero.
- What each diagnostic names, as values: messaging-proto `tests/request.rs` and
  `tests/channel.rs`, one test for each variant, and coordination-proto
  `tests/engine.rs`, one for each variant and every reason.
- Tests that capture events with a subscriber:
  - messaging-runtime `tests/trace.rs`, written with step 2: a request is a span
    from the call until `next` returns its end, and a timeout is a WARN inside it;
    its parent is the caller's span or else the `node` span; a link that is cut, one
    ended at a full writer queue and one refused each carry their reason; a dial
    that fails warns inside its `dial` span; with two nodes in one process every
    span and event is inside the `node` span of its node; and a payload of marked
    bytes, sent every way the port takes one, reaches no field and no message.
  - The same file, with step 4: a request is followed through its relays by `src`
    and `request`, and the relay that drops it says why; a response relayed or
    dropped names the `src` of its request, not the responder; a copy sent again is
    a DEBUG inside the `request` span; a request that times out, at its deadline or
    to make room, warns once and with that reason; a frame that does not decode
    warns inside the span of its link.
  - coordination-node `tests/trace.rs`, written with step 3: a task through a relay
    is one `task` span on its author and one on its owner, its requests are their
    children, and every event of the messaging layer about it on those two nodes
    carries a `channel` equal to its `task`; the author's span closes at the final
    state and the owner's once its DONE has ended; a Cancel is requested inside the
    span of its task; a lost task warns inside its span, which closes; with three
    nodes in one process every span and event of coordination is inside the
    `coordination` span of its node; and marked bytes as a spec, a detail, a result
    and a body reach no field and no message.
  - The same file, with step 4: on the relay every Data frame of the task is a
    "message relayed" whose `channel` is the task; and a Status that is not the
    owner's warns with its reason inside the open span of its task, one for a task
    not held here warns outside any and opens none, and an undecodable notification
    and an entity that loses each warn with theirs.
- The example node, example `ddil_netns` of coordination-node, test
  `a_node_process_logs_its_traces_on_stderr_and_only_records_on_stdout`: two node
  processes on loopback at `--log trace`; stdout holds nothing but `ready` and
  records; the log of one holds a line inside its `node` span, one inside a `task`
  span and one inside a `turn`; no line below WARN is from another crate; and the
  stamp of "task offered" is the time of its record, within a second. It plays 8 s
  of real time and creates its task at 6 s, late enough for a first dial that is
  made again; at 3 s the gate failed it once. It runs the
  `ddil_node` built beside it, which a test of the package or of the workspace
  builds and `cargo test --example ddil_netns` alone does not.
- That every field keeps the meaning of the table above is checked only where a
  test reads it. The rest is prose, accepted while the table is this short.
- The one WARN of messaging-link-quinn has no test: it needs an interface that
  refuses the multicast group. Accepted.
