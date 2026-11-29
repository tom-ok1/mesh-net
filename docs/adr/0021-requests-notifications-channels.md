# 0021: Requests, notifications and channels, and tasks over them

Status: proposed, implemented. Implements the rows N5, N6, N8 to N18 and T1 to
T10 of ADR 0019 and settles what its "Not decided here" leaves open about the
protocol, the interface and the numbers of a task. Amends ADR 0003 (the Data frame,
what a relay counts, a claimed source outside the trust list), ADR 0006 and ADR 0013
(the LSA carries a run; the frame version), ADR 0011 (the wire format and the engine
of tasks), ADR 0014 (how a cancel travels; cancelling a lost task) and ADR 0017 (what
`next` returns). Amended by ADR 0022 (its vocabulary is in model, `Runtime` and
`MessagingNode` are model's `Messaging`, and coordination-proto names model only).

## Context

ADR 0019 decides what a request, a notification and a channel promise, and that a
task is a channel. It leaves the protocol to this ADR: the wire format, how a
response finds its request, the retries, how one run of a node is told from another,
the limits, how results and notices reach the owner of a node, and the deadlines of
a task's requests.

Two designs were made side by side, one per layer, and reconciled here. Three points
crossed the layers:

- A request is retried with the same bytes, so a lifetime written into its payload
  is stale on every retry. The owner of a task needs the time a Create has left
  (ADR 0011, Lifetime). The messaging layer therefore writes, into each copy it
  sends, the time left to the request's deadline.
- A simulator that drops or delays what the messaging layer hands over would have
  to imitate the channel rule itself. Faults are put on Data frames instead, below
  the node, so the real retries and the real channel rule run.
- A cancel with a fixed deadline can end before the Create it cancels, and the task
  then runs. A cancel waits for as long as its Create can still arrive.

## Decision

### Vocabulary (messaging-types)

    ChannelId([u8; 16])        chosen by the layer above
    RequestId(u64)             chosen by the node that sends the request
    ResponseToken              one arrived copy of a request: claimed sender, request id, channel
    Event                      what `next` returns, `#[non_exhaustive]`:
        Published { origin, topic, payload }
        Request { claimed, channel: Option<ChannelId>, token, remaining: Duration, payload }
        Notification { claimed, channel: Option<ChannelId>, payload }
        Answered { request: RequestId, payload: Option<Vec<u8>> }
        TimedOut { request: RequestId }
        Unreachable(NodeId), Reachable(NodeId)
        Restarted(NodeId)
        ChannelPeerRestarted { peer, channel }

- A sender is `claimed`, never `from`: no hop authenticated it (ADR 0012).
- `Answered` with no payload means the response was older than something already
  handed over on its channel. The request has ended all the same.
- messaging-types stays the only messaging crate coordination-proto names (R-017).

### Wire format

The frame version becomes 3. A version 2 frame is rejected, Hellos and announcements
included, so old and new nodes do not link (as for ADR 0013).

    Data (kind 3) = src:NodeId(32) dst:NodeId(32) ttl:u8
                    class:u8                      0 notification | 1 request | 2 response
                    [request:u64]                 class 1 or 2
                    [remaining_ms:u64]            class 1: time left to the deadline when this copy was sent
                    has_channel:u8                0 | 1
                    [channel:[u8;16] run:u64 number:u64]     if has_channel = 1; number >= 1
                    payload (rest of frame)

- No new frame kind. The header sits after the bytes a relay reads, and a relay
  forwards by `dst` and `ttl` as today and holds nothing.
- The longest header is 117 bytes, below the 172 of a Publish, so `MAX_PAYLOAD_LEN`
  does not change. A compile-time assertion says so.
- A response carries the `request` id of the copy it answers. The requester matches
  it only to a pending request with that id whose `dst` is the response's `src`.
- Request ids are a counter that starts at the node's run, so a response to a
  request of an earlier run matches nothing.
- Decoding rejects a class above 2, a channel flag above 1 and a number of 0, each
  with its own `DecodeErrorKind`.
- At a full writer queue only a Publish is dropped, as today. A request, a
  notification or a response ends the link (ADR 0019, L6).
- The LSA body gains `run:u64` after `seq`, and its signing tag becomes
  `mesh-lsa-v3`, so the run is signed.

### Runs

A run is a random `u64` the composition draws once per process start
(`random_run()` in messaging-runtime's `sys.rs`, beside `wall_clock_ms`) and passes
to `Node::new`. messaging-proto reads no randomness. messaging-sim draws runs from
its seeded generator, a new one at every restart.

Each node keeps, per trusted node, one run: the run of the LSA of that node it
stored last. Only an LSA teaches a run. It is signed, and its seq orders it; a run
is a random number and orders nothing, so a run met in the stamp of a message
cannot be told to be newer or older than the one known.

- The first LSA stored of a node: its run is kept and nothing is emitted.
- An LSA stored with another run than the one kept: the node restarted. The run is
  kept and `Restarted` is emitted (N15).
- A stamp teaches nothing. A stamp whose run is not the run kept for its sender, or
  from a sender no LSA was ever stored of, is old (M12).

This fits ADR 0006: a restarted node's LSA starts at seq 1 and is rejected, the node
learns its old seq from a neighbour, jumps above it and originates again, and that
LSA carries the new run. The run kept outlives the expiry of the LSA.

### The node (messaging-proto)

    request(now, dst, channel, payload, deadline_ms) -> Result<RequestId, MessageError>
    notify(dst, channel, payload)                    -> Result<(), MessageError>
    respond(token, payload)                          -> Result<(), MessageError>
    open_channel(peer, channel)                      -> Result<(), MessageError>
    close_channel(peer, &channel)
    MessageError: NotFound(NodeId) | NoRoute(NodeId) | ChannelNotOpen { peer, channel } | TooManyChannels

`Output::Deliver` becomes `Output::Event(Event)`. `send` stays, as a notification
that names no channel, until coordination has moved off it.

| Constant | Value |
|----------|-------|
| `RETRY_FIRST_MS`, `RETRY_MAX_MS` | 1 000, 30 000 |
| `RETRY_BURST`, `RETRY_PACE_MS` | 64 copies per input; the rest 100 ms later |
| `MAX_PENDING_REQUESTS`, `MAX_PENDING_BYTES` | 1 024; 4 MiB of payloads held |
| `MAX_OPEN_CHANNELS` | 4 096 |

At the call:

- M1. A call toward a node outside the trust list fails with `NotFound` and changes
  nothing (N8). A call toward this node is always allowed.
- M2. `notify` and `respond` toward a node with no route fail with `NoRoute`.
  `request` never fails for lack of a route (N9).
- M3. `request` or `notify` on a channel fails with `ChannelNotOpen` unless this
  node has opened it toward `dst`. Otherwise the message is stamped with the
  channel, this node's run and its next number. Numbers come from one counter per
  node and run, shared by all channels and starting at 1, so the numbers of a
  channel still rise after it is closed and opened again. A request keeps its stamp
  on every retry.
- M4. `request` stores the request with its deadline and returns its id. With a
  route it is sent now and again after `RETRY_FIRST_MS`; without one it waits.
- M5. When storing a request would pass `MAX_PENDING_REQUESTS` or
  `MAX_PENDING_BYTES`, the pending request with the earliest deadline, the new one
  included, is timed out, until it fits (N6, N10).
- M6. A request to this node is handed over once and never retried; `respond` to
  its token gives `Answered`.
- M7. `respond` sends a response to the token's claimed sender, once. It carries a
  stamp only if this node has the token's channel open.
- M8. Opening an open channel changes nothing. Opening one more than
  `MAX_OPEN_CHANNELS` fails with `TooManyChannels`.
- M9. Closing a channel forgets what was handed over on it. Requests sent on it
  keep running.

On a Data frame addressed to this node:

- M10. A claimed sender outside the trust list is dropped and counted.
- M11. A stamp teaches nothing about its sender's run. Only an LSA does (Runs).
- M12. With a stamp, whether the channel is open or not: a run that is not the run
  kept for the sender is old. A notification is dropped and counted, a response
  ends its request with no payload, a request is handed over. With the run kept
  for the sender, on an open channel: if the channel followed another run,
  `ChannelPeerRestarted` is emitted, and the channel follows this run and forgets
  what it handed over (N18); if it followed none it follows this one. `Restarted`
  came with the LSA, so it comes first.
- M13. A notification or a response whose number is at or below the highest handed
  over on the channel is dropped and counted; the response still ends its request,
  with no payload (N16). A request is always handed over, and its number counts as
  handed over: what was sent before a request does not arrive after it.
- M14. On a channel this node has not opened: a notification is dropped and counted
  (N17), a request is handed over, a response ends its request with its payload.
- M15. A response that matches no pending request is dropped and counted.
- M16. Every copy of a request becomes one `Request` event. Nothing is deduplicated
  and no response is kept (N12). Its `remaining` is the frame's `remaining_ms`.
- M17. A relay counts a frame it drops for lack of a route or of ttl, and a frame
  that does not decode (N5). ADR 0003 dropped them without a count.

Timers and routes:

- M18. At its deadline a request is removed and `TimedOut` is emitted; the deadline
  is checked before any retry, and no copy is sent at or after it. A retry doubles
  the interval up to `RETRY_MAX_MS`.
- M19. After every input the node compares the trusted nodes it has a route to with
  the set it last reported, and emits `Unreachable` for each that left and
  `Reachable` for each that joined, the first time included (N14). A request to a
  node that joined, or whose last copy left on a link that no longer exists, is sent
  now and its interval starts again (N9, N11).
- M20. At most `RETRY_BURST` copies leave per input when a timer fires or a route
  appears (M18, M19); the rest are paced. A burst would fill a writer queue and end
  the link it needs (L6). A request that has a route at its call is sent at the
  call and is not held back (M4).
- M21. `poll_timeout` covers the next retry and the next deadline.

`Status` gains the counts of M10, M12, M13, M14, M15 and M17, the requests timed
out, timed out early (M5) and sent again, the pending requests, the open channels
and the links ended at a full queue.

### The runtime and the node (messaging-runtime, messaging-node)

- `Runtime` and `MessagingNode` gain `request`, `notify`, `respond`, `open_channel`
  and `close_channel`, with a `Duration` for the deadline. `RequestError` gains
  `NotFound`, `ChannelNotOpen` and `TooManyChannels`.
- `next` returns `Event`. `Delivery` goes.
- One input can now hand over several events, so "One input to the protocol
  delivers at most once" (ADR 0017) no longer holds. `next` checks a `Published`
  event against the held patterns when it returns it, which keeps the rule of
  ADR 0013 that a publish is not delivered after the unsubscribe of the only
  pattern it matched.
- Results and notices reach the owner through `next`, not through `Notices`, which
  drops when unread.

### messaging-sim

- `Arrival` becomes `{ node, event }`, and `next_delivery` returns every event.
- `request`, `notify`, `respond`, `open_channel`, `close_channel`, `counters`,
  `run`, `events(i)`, and `restart_with_run`, `revive_with_run` for a chosen run.
- `set_data_fault(hook)`: for each Data frame that reaches its destination, before
  the node reads it, the hook answers deliver, drop, duplicate after a time, or
  delay by a time. It is given the destination, the claimed sender, the class and
  the channel, in the vocabulary of messaging-types.

### The coordination wire format, version 3

| Kind | Code | Fields | Travels as |
|------|------|--------|------------|
| Entity | 1 | unchanged | a publish |
| Create | 2 | task, author, owner, id, kind, spec | a request, author to owner |
| Status | 4 | task, author, owner, id, kind, state, detail | a notification; the response to a Create or a Cancel; a request when DONE |
| Cancel | 5 | task, author, owner, id, kind, remaining_ms, flags | a request, author to owner |
| Unknown | 6 | task | a response |
| Receipt | 7 | task | the response to a DONE the author holds |

- Code 3, the Query, is retired and decodes as an unknown kind. Versions 1 and 2
  are rejected.
- A Create loses its remaining lifetime and its flags: the owner takes the lifetime
  from the `remaining` of the copy.
- A Status loses the byte that said whether the task was held: "unknown" is a kind.
- A Cancel carries the task's envelope, so that one that arrives before its Create
  can store the task (ADR 0014, Cancel, first row of the table). Flag bit 0, "before
  a Status", is set when the author had applied no Status when it asked. Any other
  bit is rejected.

### The engine (coordination-proto)

    create_task(now, new)   -> Result<TaskView, CreateError>
    handle_published(now, origin, &topic, payload)
    handle_request(now, claimed, channel, remaining, payload) -> Vec<u8>     the response
    handle_notification(now, claimed, channel, payload)
    handle_answered(now, tag, Option<payload>)        handle_timed_out(now, tag)
    handle_reachable / handle_unreachable / handle_restarted(now, node)
    handle_peer_restarted(now, peer, channel)
    RequestTag { task: TaskId, purpose: Create | Cancel | Done }
    Output: Subscribe | Unsubscribe | Publish | Event
          | OpenChannel { peer, channel } | CloseChannel { peer, channel }
          | Request { dst, channel, payload, deadline, tag } | Notify { dst, channel, payload }

- `handle_request` returns the response, so every copy is answered once and no
  token enters the engine. The driver keeps the token and calls `respond`, after it
  has flushed the outputs, so that a channel the engine opened is open when the
  response is stamped.
- A tag is the engine's name for a request: a task has at most one request of each
  purpose in one run. The driver maps it to the `RequestId`.
- `PendingCreate`, `commit`, `Creation`, `Output::Send`, `receive`,
  `TASK_RESEND_INTERVAL_MS` and `Counters::queries_dropped` go. `Source` no longer
  enters the engine: who is claimed and who is verified is in the signatures.
- A timer sends one thing only: the DONE of a PENDING task the engine failed at its
  deadline (O7). `handle_timeout` emits no `Notify` and no other `Request`, so
  nothing is sent on an interval (T10).

| Constant | Value |
|----------|-------|
| `TASK_RETENTION_MS` | 60 000, as before |
| `TASK_LOST_GRACE_MS` | 60 000 |
| `TASK_DONE_DEADLINE_MS` | 60 000 |
| `TASK_CANCEL_DEADLINE_MS` | 60 000, a floor: see A4 |

The owner. "Unknown" is the response `Unknown { task }`.

- O1. A Create is answered unknown and counted unless its claimed sender is its
  author and not this node, its owner is this node, and its channel is its task.
  For a task not held, also unless this node holds a record of the assignee that it
  published.
- O2. A Create for a task held is answered with the current Status and changes
  nothing, however many copies arrive and in whatever order (T2).
- O3. A Create for a task not held is stored with the deadline `now + remaining`:
  DONE, failed, kind not accepted; else DONE, failed, expired, if `remaining` is
  zero; else PENDING. The channel is opened first. It is answered with the Status.
- O4. A Cancel is answered unknown and counted unless its claimed sender is its
  author and not this node, its owner is this node, and its channel is its task.
  It does not need a record of the assignee: an owner that restarted, or whose
  record expired, still has to stop the task (T3).
- O5. A Cancel for a task held follows the table of ADR 0014 and is answered with
  the Status: PENDING ends DONE, cancelled; RUNNING is marked once and its agent
  told once; DONE is unchanged.
- O6. A Cancel for a task not held: with bit 0 set, the task is stored DONE,
  cancelled, never handed over, kept for `remaining_ms`, and a later Create finds it
  held (T3), whether or not this node holds a record of the assignee. With bit 0
  clear it is answered unknown: the owner forgot the task.
- O7. A change while RUNNING sends one notification; an update that changes nothing
  sends nothing. A move to DONE, the engine's own included, sends one request with
  the deadline `TASK_DONE_DEADLINE_MS`.
- O8. The owner forgets a task when 60 s have passed since DONE, its own deadline
  has passed and its DONE request has ended. It then closes the channel.
- O9. What messaging reports about an author changes nothing at the owner.

The author:

- A1. A creation opens the channel and sends one Create request whose deadline is
  the lifetime. It fails only with `UnknownAssignee`, `KindNotAccepted` or
  `TooLarge` (T4).
- A2. A Status is applied by the rule of ADR 0011, whichever way it came: not for a
  task not held or DONE, not from a node that is not the owner, not on another
  channel, not in an earlier state. One in the same state replaces the detail;
  M13 has kept an older one away (T1). Applying one to a lost task reports the task
  again.
- A3. A DONE request for a task held is applied and answered with a Receipt, also
  when the task was DONE already. For a task not held it is answered unknown.
- A4. A cancel is one Cancel request; asking again sends nothing. Its deadline is
  the longer of `TASK_CANCEL_DEADLINE_MS` and the time the Create still has while
  the Create has not ended. Cancelling a task that is DONE fails with `Ended`.
  Cancelling one that is lost is allowed.
- A5. An answer of unknown makes the task lost. An answer with no payload changes
  nothing: something newer arrived.
- A6. A Create that times out before any Status was applied makes the task lost. A
  Cancel that times out changes nothing.
- A7. A task whose owner stays unreachable for `TASK_LOST_GRACE_MS` is lost. The
  time starts at the creation if the owner is unreachable then. An owner that is
  reachable and silent never makes a task lost (T9).
- A8. `Restarted` of the owner, or `ChannelPeerRestarted` of the task's channel,
  makes the task lost.
- A9. Lost is reported once per time the task becomes lost and never written into
  its state. Requests that still run are kept: the Create may yet arrive (T6).
- A10. The author forgets a task 60 s after DONE or lost, once its requests have
  ended, and then closes the channel.

A task whose author is its owner opens no channel and sends nothing, as today.

### coordination-sim and coordination-node

- coordination-sim drives one engine per node over messaging-sim's requests,
  notifications, channels and notices. Its fault hook stays for publishes;
  `set_data_fault` of messaging-sim is passed through for a task's messages.
  `Sent` logs requests, notifications and responses; `results(i)` logs how each
  request ended. `TaskError::NoRoute` goes.
- coordination-node's driver maps every `Event` to its input, answers a request
  after flushing, and gives the engine the reachable nodes of `status()` at start.
  A call on the node that fails at once is given to the engine as a timeout.
  `Error::NoRoute` goes.

### Sentences this ADR replaces or limits

- ADR 0014, Cancel: "Cancelling a task this node did not author, one that is DONE,
  or one reported lost, fails at the caller." Limited: a lost task can be cancelled.
  Since ADR 0019 a lost task is often one whose Create still waits for its owner,
  and it would otherwise run with no way to stop it.
- ADR 0011, What the author sends: "A Create sent after the lifetime ran out carries
  a remaining lifetime of zero." Replaced: no copy is sent at or after the deadline.
  A task that did not reach its owner within its lifetime is lost at the author,
  not DONE, failed, expired.
- ADR 0017, A node is a value its user owns: "One input to the protocol delivers at
  most once, so no publish waits inside the node across a request." Replaced: see
  The runtime and the node.
- ADR 0003, Forwarding: "No route or ttl reaching 0 drops it." It is now counted.
- ADR 0019, "Each message a node sends on a channel carries that node's next number
  for the channel". Settled: one counter per node and run (M3).

### Considered and not chosen

- **Keeping responses to answer a repeated request without the application.** The
  messaging layer would keep an answer for as long as a request can be retried, and
  the answer would be of the time of the first copy. The application answers each
  copy with what is true now (ADR 0019, N12).
- **Learning a run from a stamp.** The first version did, and kept the last four
  runs of a node to tell an old one. A message delayed past a restart of the
  receiver, or past four restarts of the sender, then made the sender's live run
  the old one until it restarted again, and reported a restart that had not
  happened. Nothing orders two runs but the seq of the LSAs that carry them.
- **One counter per channel.** A channel closed and opened again would start at 1
  and its peer would drop everything as older.
- **New frame kinds for a request and a response.** A relay would have to know
  them. A header inside Data leaves relays as they are.
- **Relays that hold a request and pass on custody.** It is the larger protocol,
  and the origin has to retry in any case when a relay restarts.
- **A fixed deadline for a cancel.** See Context.
- **A token in the engine.** The engine could forget to answer, or answer twice.
- **Faults in coordination-sim on what messaging hands over.** See Context.

### Not decided here

- The limits of time of ADR 0019 (L2, L7, L8, N2, E5, V1) and its two runs.
- Whether the first interval of a retry should grow with the size of the payload.
  On a link of 9.6 kbit/s a payload of 64 KiB takes about 55 s, and retries at 1, 2,
  4 and 8 s queue copies behind the first. To be measured in the in-process run.
- Giving up a request before its deadline.
- Whether the move to RUNNING should be a request. A Status lost while RUNNING is
  made up only by the next change, so an author can show PENDING for a task that
  runs and never changes its detail.

### Order of work

1. messaging-types: the vocabulary.
2. Wire version 3, the run, and `next` returning `Event`. Coordination follows by
   reading the events it knows; nothing else changes above.
3. Side by side, on separate branches:
   - messaging: reachability and restarts, channels and notifications, requests,
     the simulator, the runtime and the node;
   - coordination-proto: the wire format and the engine, with its own tests. It
     breaks coordination-sim and coordination-node until step 4.
4. coordination-sim and coordination-node on the new engine and the new node.
   `send`, `SendError` and `Source::Sent` go.
5. Each row of ADR 0019 that this ADR implements is matched to a test.

Steps 1, 2, 3 (messaging) and 4 each leave `cargo xtask check` passing.

### Done when

- messaging-wire: golden vectors of a notification, a request on a channel and a
  response without one, of the LSA and its signing bytes; a class of 3, a channel
  flag of 2, a number of 0 and a version 2 frame are rejected; the largest payload
  fits the longest header.
- messaging-proto, by hand-fed frames: N8 (a call toward an untrusted node), N9 (a
  request waits for a route), N10 (one result, at the deadline, never after an
  answer), N11 (retries double, start again with a route, follow a dead link, stop
  at the deadline, are paced), N12 (every copy is handed over), N6 (the 1025th
  request, the byte limit, the 4097th channel), N16 (older notification dropped, an
  older response ends its request, a request raises the mark), N17, N18 (a new run
  resets the channel and is reported first; a stamp of any other run than the LSA's
  is old; a message delayed past a restart of either end does not make the live
  run old), N15 (an LSA with a new run reports once; the first reports nothing; a
  restart after the LSA expired is reported), N14, N5.
- messaging-sim: a request across a partition is answered after it heals; one lost
  on a dying link is answered over another route; a lost response is made up by a
  retry; under random flaps and crashes over 100 seeds every request gets exactly
  one result; a restart reaches every node without a message, with the clock set
  back too; notifications on a channel never go back across a route change; the
  same seed gives the same events.
- messaging-runtime and messaging-node, over the in-memory link: a full writer
  queue ends the link for a notification and it is made again; a request is
  answered across three nodes and survives a cut link; `next` returns the notices;
  a publish queued behind an event is not returned after its unsubscribe; each
  start takes a new run.
- coordination-proto: golden vectors of version 3; every rule O1 to O9 and A1 to
  A10 by name; a timer sends no notification and no request but the DONE of a task
  it failed; and a property test over generated schedules of the contract (copies
  of a request in any order, timeouts, notifications lost, notices) in which a
  task never goes back, is never handed over twice while held, and never runs
  after its cancel.
- coordination-sim, on line, ring and 100 nodes: a task costs one Create, at most
  one Cancel, one DONE and one notification per change; a task created during a
  partition is PENDING and runs after it heals; a task that ends during a partition
  shorter than the DONE deadline reaches its author DONE, and a longer one stays
  lost; an owner that restarts makes the task lost, and it is not run again once
  its Create request has ended (while the Create still runs it is: ADR 0019, T8);
  Statuses delayed, lost or repeated never move a task or its detail back.
- coordination-node, over the in-memory link: a task created while its owner is
  out of range runs once it is in range; a task whose owner restarts is reported
  lost; a typed task steps to lost and on to done.

## Consequences

- All nodes of a mesh change together: the frame version and the coordination
  format both move to 3.
- messaging-node's and coordination-node's interfaces change for drone-mesh: `next`
  returns events, `Error::NoRoute`, `Creation` and `commit` are gone.
- A restarted node is heard on its channels only once its new LSA has arrived:
  until then its stamps are old. If the flood of that LSA is lost, that is until
  the next refresh, up to `lsa_refresh_ms` (30 s). Its requests are handed over all the same, and a
  response of its ends the request with no payload, so the author of a task can
  see its Create answered with nothing and the restart reported right after.
- When a partition merges, a copy of a node's LSA of an earlier run can carry a
  higher seq than the one a node holds (ADR 0006). That node reports `Restarted`,
  drops the live run's stamps as old, and reports `Restarted` again when the
  origin has jumped above the copy and its LSA arrives. A task of that owner is
  reported lost and then again by its next Status.
- A run is learned from a signed LSA only, so a forged sender cannot report a
  restart. A stamp is not signed: a trusted relay that forges one with the run
  kept and a high number has later notifications of that channel dropped as older.
  Forging by a trusted node is outside the fault model (ADR 0019).
- `Reachable` usually comes before `Restarted` for a node that came back: its route
  exists through its old LSA before the new one arrives. A task can therefore be
  reported lost after a Status of the new run and is then reported again by the
  next Status.
- While a partition heals, a node on the other side can be reported unreachable
  and reachable again once more: its LSA of the time of the partition arrives
  after the first routes. The grace period of a task covers it.
- When a node becomes reachable, the requests that waited for it leave in the order
  they were made. A task created and cancelled while its owner was out of reach is
  therefore offered to the owner's agent and cancelled in the same instant: the
  Create arrives before the Cancel. T3 (ADR 0019) is kept, since the cancel did not
  arrive first, but an agent can start a task its author already cancelled. Giving
  up a request before its deadline (Not decided here) would let the author send
  the Cancel alone.
- A writer queue configured smaller than `RETRY_BURST` is filled by the copies that
  leave when a route appears, the link ends, and the same happens when it is made
  again. The default queue (1 024) is far above the burst (64); nothing checks a
  configured one.
- The order of flushing and responding (The engine) is checked in coordination-sim
  only. coordination-node cannot see whether a response carried a stamp.
- A restart of the owner makes a task lost even while its Create has not been
  answered. The Create reaches the new run, and the task is reported again.
- A task that never reached its owner within its lifetime ends lost, not expired.
- A copy of a Create that waits in a queue on the way for longer than the owner
  holds the task, the later of its deadline and 60 s after DONE, still carries
  time left and is run again. T2 holds only while the owner holds the task
  (ADR 0019); a slow link makes such a wait possible.
- An owner that restarted and receives a Cancel with bit 0 set stores the task
  cancelled, so a late Create does not run it. The author then sees cancelled after
  lost.
- More than 4 096 tasks open at one node cannot all have a channel. The request of
  the next one fails at once and its task is lost.
- The events a node holds for its owner are bounded per input, by the trusted nodes
  and a constant, not in total. An owner that does not call `next` slows the node
  down, as ADR 0017 says.
- Whatever answers a request sees every copy. Nothing checks that an embedder of
  messaging-node is idempotent.

## Enforced by

- The tests of Done when, once written. Until then this ADR is prose.
- The compile-time assertion on the longest Data header.
- R-017 (`xtask arch-check`): coordination-proto names messaging-types only.
- That `handle_request` returns the response is the type's: an engine cannot leave
  a copy unanswered.
- The counts of N5 are asserted by the tests that cause each drop. Nothing checks
  that a drop added later is counted.
