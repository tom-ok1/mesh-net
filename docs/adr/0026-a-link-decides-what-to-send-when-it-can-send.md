# 0026: A link decides what to send when it can send, and time left is counted on the way

Status: proposed, implemented but for the lanes of "Left for later" and the netns
run on `limited-9k6`. The owner decided on 2026-11-29 that the schedule lives in messaging-proto,
that what is unsent when a link ends is counted, that the lanes wait, and that the
rest is built. Amends ADR 0002 (the writer queue, and what a link may hold),
ADR 0005 (droppable frames, and "queues stay first in, first out"), ADR 0019 (L4,
L6, N5 and N10 reworded, six new rows), ADR 0021 (`remaining_ms`, giving up a
request, the author's rules) and ADR 0024 (the diagnostics of the schedule, the end
of a `request` span, and what `full-queue` means). The wire format does not change. "Built" says what
exists, what building it changed and what the runs gave.

## Context

The first table of ADR 0023 has three unmet rows, all on `limited-9k6` and all under
the nominal load, which is above what a link of 9 600 bit/s carries:

| Row | Runs | What was seen |
|-----|------|---------------|
| L4 | 15 of 15 | no publish was ever dropped; the delay of an entity grew to 27 s |
| T6 | 11 of 18 | the DONE of a task did not reach its author; RUNNING arrived 41 s late |
| T2 | 1 of 18 | a Create that waited past its lifetime of 60 s was handed over again |

On `limited-64k`, and on `limited-9k6` under the light load, every row is met.

Four kinds of statement follow. They are kept apart because they are not equally
sure.

**Measured**, in the investigation of 2026-11-29 in a working copy, and not run again
for this ADR:

- One publish is 379 bytes on the link, and the link carries 1 200 bytes a second.
  The links that carry publishes outward from the middle of the line are at 115 to
  145% of that; requests and notifications are under 5% of the bytes.
- The writer queue grew by about 1.2 frames a second and never reached its limit of
  1 024 frames, which at this rate is about five minutes of sending.
- In the play of T2 the owner's deadline was 12.7 s later than the author's. In a
  run of 300 s an owner ran a task after its author had reported it lost.
- A patch that drops a publish which waited more than 2 s in the writer queue makes
  all three rows met and changes no verdict of another profile.

**Read from the code:**

- A link has one queue, first in, first out, bounded in frames
  (`mpsc::channel(writer_queue)` in messaging-runtime). Publishes, requests,
  responses, notifications, Hellos and LSAs share it.
- Four things are fixed when a frame is queued and are not looked at again when it
  leaves: which publish of a topic is sent, what a Hello says it heard
  (`send_hello`), the lifetime of an LSA (`aged`), and the time a request has left
  (`send_copy`).
- A relay forwards a Data frame with `ttl - 1` and everything else as it came
  (`on_data`). The time left is not touched, and the frame is not signed, so a relay
  could rewrite it as it rewrites `ttl`.
- Only a Hello counts as hearing a peer (`on_hello` sets `last_heard`).
- messaging-link-quinn uses quinn's defaults. quinn takes a write while the stream
  has flow-control credit and its `send_window` is not used up: 1.25 MB and 10 MB
  (quinn-proto 0.11.19). The in-memory radio of the profile holds 1 200 bytes, one
  second of sending.
- A frame is at most 65 535 bytes, which is 55 s at 9 600 bit/s. The dead interval
  is 4 s.

**Shown for this ADR** on 2026-11-29, on commit 227d626, before anything was built
(step 1 of the order of work), by tests in `messaging-node/tests/slow_link.rs`. Two
of them asserted that the frame arrives and failed; step 6 replaced them:

- Two nodes with the default timing over the radio at 9 600 bit/s. A notification
  of 100 bytes arrives, and the link stays up for the 30 s watched.
- A notification of 60 KiB is sent at 3.3 s. Both nodes lose the adjacency at 7.1 s,
  the link is made again at 55.4 s, and the notification never arrives.
  `links_ended_full_queue` stays 0: nothing counts this as a drop.
- A request of 60 KiB with a deadline of 120 s is never handed over. The link ends
  three times, each time about 4 s after it was made and a copy was sent; ten copies
  leave; the request times out. Each new link gets a new copy, so the retries keep
  the link down.
- The link takes 48 s to come back because the radio still carries the bytes of the
  link that ended. That is the model's; a real radio may stop sending.
- A probe, not kept: messaging-link-quinn on loopback, with a peer that accepts and
  never reads. `send` returned for 1 249 020 bytes and then waited. That is the
  peer's stream window; `send_window` was not what stopped it.

**Inferred, and not yet shown by a run:**

- On QUIC at 9 600 bit/s the backlog would sit inside quinn, below the writer queue,
  for up to about 17 minutes of sending before a write waits. No rule of the writer
  queue reaches it. The probe shows that quinn takes the bytes, not what happens at
  a low rate: the netns run has not played `limited-9k6` (ADR 0019, V2).
- The netns run gives netem a limit in packets, 11 for `limited-64k` and 1 for
  `limited-9k6`. With one packet netem drops what the radio would hold, so that
  profile would not be the same link in the two runs.
- Where the size at which a frame ends the link lies. By the figures it is about
  4 800 bytes; only 100 bytes and 60 KiB were played.
- What a backlog delays is the LSAs and the content of the Hellos behind it, and so
  the routes (N2 was 22 s at worst on `limited-9k6`). It does not delay noticing a
  peer that died: that peer's queue dies with it.

### One cause

The node decides what a link sends when it queues the frame, not when the link can
send it. With a link faster than the load the two moments are the same. With a
slower one they drift apart without limit, and everything decided at the first is
stale at the second:

- The limit is in frames, so "full" means another length of time at every rate. The
  entities live 10 s; the queue holds five minutes.
- What is promised differently waits in one line. A publish is best effort and a
  request is retried until answered, so each retry adds a copy and its answer to the
  backlog that delays it.
- Time stands still in the queue for the fields that carry time.

### What other systems do (informative)

Read on 2026-11-29 from the texts named. The same four rules recur.

| Rule | Where |
|------|-------|
| For state, keep the newest only | CoAP Observe (RFC 7641, 4.5.2): when the state changes while a notification is still being retried, the current state is sent in its place. DDS, HISTORY KEEP_LAST: a writer discards the oldest unsent samples of an instance |
| What is promised differently waits apart, control first | Cassandra 4.0: three connections a peer, urgent, small and large. CockroachDB: system traffic on a connection of its own. Zenoh: a queue for each of seven priorities. Meshtastic: an acknowledgement is highest, so that retries stop, and a position update lowest. RFC 4594: routing protocols in a class of their own |
| Time left shrinks by the time waited, written when the message leaves | MQTT 5 (3.3.2.3.3): a broker forwards the expiry it received less the time the message waited. Bundle Protocol 7 (RFC 9171, 5.4): the age grows by the time at the node, at the last moment before sending. OSPF (RFC 2328, 13.3): the age of an LSA grows at every hop |
| What has expired is not sent, and is counted | PR-SCTP (RFC 3758): the lifetime is checked before every transmission. Cassandra: expired messages are pruned from the queue. Cyphal: every transfer has a deadline to be sent by |

Three cautions from the same reading:

- CoDel drops by the time a packet waited, not by the length of the queue, and its
  RFCs say that the target must be at least the time one packet takes to send
  (RFC 8290, 5.2.2). A frame of this mesh can take 55 s. A fixed wait of 2 s does
  not hold at every rate.
- None of them counts the time inside a link. Bundle Protocol says so. What remains
  uncounted is bounded only by what a link holds.
- RFC 4222 keeps an OSPF adjacency under load in one of two ways: Hellos first, or
  any packet from the neighbour counts as hearing it.

A patent of Anduril (US 10,506,436) puts live data first, sends backfill as a
stream of lower priority, and lets a subscriber ask for the most recent message
only. It does not say what happens to what has expired.

## Decision

Proposed. Five parts; the first is the large one.

### The schedule of a link (messaging-proto)

A node keeps, for each link, what it means to send, by identity and not as bytes, and
makes the bytes when the link can take a frame.

    Node::poll_transmit(now, link) -> Option<Vec<u8>>      the next frame of `link`

`Output::Transmit` and its `droppable` go. The writer task of a link asks for the
next frame when its last `send` has returned. The writer queue of 1 024 frames and
`RuntimeConfig::writer_queue` go.

- S1. A link has three classes, served in this order: control (Hello, LSA), messages
  (Data: request, response, notification), publishes. A class is served only when
  the classes before it are empty.
- S2. A Hello is not held: the link is marked as owing one, and the frame is made
  when it is taken, with what the node has heard by then. It leaves before the
  LSAs.
- S3. An LSA waits in one place per origin. One with a higher seq replaces it. Its
  lifetime is written when it is taken.
- S4. Messages leave in the order they came, with two exceptions. A copy of a
  request replaces a waiting copy of the same request (`src` and request id) and
  keeps its place. A response replaces a waiting response to the same request and
  keeps its place: the newer answer is what is true now (ADR 0021, Considered and
  not chosen). On a channel N16 would drop the older one at its end anyway; off a
  channel the requester takes the first that arrives and counts the rest (M15).
- S5. A request whose time left is zero when it is taken is not sent. It is dropped
  and counted (see Time left). When a request of this node ends, answered, timed
  out or given up, its copies that still wait at this node leave and are counted.
- S6. A publish waits in one place per origin and topic. One with a higher seq
  replaces it and keeps its place; one with a lower seq is dropped. The places are
  served in turn, in the order they were first filled.
- S7. The messages of a link are limited in bytes (`LINK_MESSAGE_BYTES`). Passing
  the limit, after S5 has been applied to what waits, ends the link, as a full queue
  does today (L6).
- S8. The publishes of a link are limited in bytes (`LINK_PUBLISH_BYTES`). To hold
  one more, the publish that has waited longest is dropped, by when its content
  came, not by when its place was first filled: the newest is worth the most, and
  before this ADR the newest was the one dropped.
- S9. Whatever S3 to S8 replace or drop is counted (N5). A replaced or dropped
  publish counts in `publishes_dropped`. If ADR 0024 lands, each is a diagnostic
  that names the publish (`origin`, `seq`) or the request (`src`, request id) and
  says which rule.
- S14. What a node took for a link and had not handed to it when the link ended is
  counted, in `frames_unsent_at_link_end`: what the schedule held for the link and
  the frame being handed over. A frame the link had taken is not counted, whether
  or not it arrived. This count is built ahead of the schedule, on the writer queue
  of today: in the play of `slow_link.rs` it reads 4 where every count read 0.

The limits start at 4 MiB for messages, the figure of `MAX_PENDING_BYTES`, and 1 MiB
for publishes, and are measured in the in-process run before they are fixed.

What S6 gives, by this ADR's arithmetic on the measured frame: a link that carries
the entities of four nodes is offered 4 x 379 = 1 516 bytes a second and sends
1 200. With one place per entity it sends each entity about every 1.3 s in place of
every 1 s, and no entity waits longer than one turn. There is no time to configure,
and the bound follows the rate of the link without the node knowing it. Each relay
does the same, so the publishes are thinned where the path is narrow and nothing is
reported back to their origin.

The schedule is in messaging-proto, not in messaging-runtime, for two reasons.
messaging-sim and coordination-sim then have it, and can show a low rate with a
seed, which ADR 0019 says they cannot. And the frame is encoded at the moment it
leaves, which is what S2, S3 and S5 need.

messaging-sim takes every frame of every link at each step unless a link is given a
rate, so nothing waits and no test of today changes its result.

### Time left (amends ADR 0021)

`remaining_ms` keeps its place in the frame. Its meaning becomes: the time left to
the deadline when this copy left the node that sent it last.

- S10. At the origin it is written when the copy is taken, not when it is queued.
- S11. A relay notes when a request arrived and writes, when it is taken, what the
  frame carried less the time between the two, by its own clock. No rule compares
  the clocks of two nodes (as ADR 0019, E3).
- S12. A relay that does not rewrite the field is still correct to its peers: an old
  relay and a new one can share a mesh, and the time is only less exact.

The time a frame spends inside a link is not counted. It is bounded by what the link
holds, the next part.

### What a link may hold (amends ADR 0002)

The contract of messaging-link gains a sentence: `send` returns when the link has
taken the message, and a link holds no more unsent than a stated number of bytes,
which is part of its configuration.

- messaging-link-memory has it: `Shape::waiting_bytes`.
- messaging-link-quinn sets quinn's `send_window` from its configuration
  (`QuinnConfig::send_window`, and `NodeConfig::link_send_window` of messaging-node)
  in place of the default of 10 MB. It starts at 16 KiB: 14 s of sending at
  9 600 bit/s, 2 s at 64 000. A smaller figure keeps a frame fresher inside the
  link and lets a fast path with a long delay carry less, no more than the figure
  per round trip. The netns run on `limited-9k6` is where it would be chosen, and
  that run has not been played.

Without this the schedule decides nothing on QUIC: whatever it hands over waits
below it.

### Giving up a request (amends ADR 0021)

    abandon(request)

The request is removed and gives no result. A response that arrives later matches
nothing and is counted (M15). N10 is limited to a request its caller did not give
up.

- A11. The author abandons the Create of a task when it applies the first Status of
  that task (A2), whichever way the Status came: the owner holds the task. That
  includes the answer to a Cancel that reached the owner before the Create (O6).
  A6 is unchanged, since it speaks of a Create with no Status applied.

### Rows of ADR 0019

| ID | Promise | Kind | |
|----|---------|------|-|
| L4 | A publish that waits at a link is replaced by a newer one of its origin and topic. When the publishes of a link pass their limit, the one that waited longest is dropped. Both are counted, and the link stays | always | reworded |
| L6 | A link whose waiting requests, responses and notifications pass their limit in bytes is ended, and made again under L3 | always | reworded |
| L15 | A publish waits at a link no longer than the link takes to send one publish of each origin and topic that crosses it, and the control frames and messages that came meanwhile | bound | new |
| L16 | A Hello, an LSA, a request, a response or a notification waits behind no publish but the one being sent | always | new |
| L17 | A link holds no more unsent than its configuration states | bound | new |
| N19 | A request is handed over with no more time left than its deadline leaves, less the time it waited at the nodes on its way. Time inside a link is not subtracted, and L17 bounds it | always | new |
| D7 | Which topics arrive in time when a link cannot send one publish of each within the time their subscribers keep them | not promised | new |
| L19 | That a frame which takes longer to send than the dead interval arrives. The peer ends the link; the frame and what waited behind it are counted (S14), and a request of that size times out | not promised | new |

D7 is where every rule ends. With frames of 379 bytes at 9 600 bit/s and a lifetime
of 10 s it begins at about 32 entities on one link. Which of them matter is the
application's to say, and nothing here lets it.

L19 is what step 1 showed and what the lanes of "Left for later" would remove. At
9 600 bit/s it begins at a frame of about 4 800 bytes.

### Sentences this ADR replaces or limits

- ADR 0005, Droppable frames: "This is not a priority scheme: queues stay first in,
  first out." Replaced by S1.
- ADR 0005, Droppable frames: "`Output::Transmit` says whether a frame may be
  dropped." Replaced: the class of a frame says what happens to it (S3 to S8).
- ADR 0002, Consequences: "The queue is bounded and a full queue ends the link".
  Limited to messages (S7).
- ADR 0021, Wire format, of `remaining_ms`: "time left to the deadline when this
  copy was sent". Replaced by Time left.
- ADR 0021, Wire format: "a relay forwards by `dst` and `ttl` as today and holds
  nothing." Limited: it also holds when a request arrived, until it has sent it.
- ADR 0021, Not decided here: "Giving up a request before its deadline." Decided.
- ADR 0021, Consequences: "A copy of a Create that waits in a queue on the way for
  longer than the owner holds the task [...] still carries time left and is run
  again." Replaced: such a copy has no time left when it is taken and is not sent
  (S5). What remains is a copy that spent that long inside links (L17).

### Considered and not chosen

- **Dropping a publish that waited longer than a fixed time** (the patch tried). It
  meets the three rows. The time has no source: the lifetime of an entity is
  coordination's, and messaging does not read payloads. And one frame can take
  longer than any time that suits small ones. S6 needs no time.
- **Only a limit in bytes.** It bounds memory, which S7 and S8 keep. "Full" would
  still be another length of time at every rate.
- **Only two queues, messages before publishes.** It meets T6. The publishes still
  arrive in the order they were made, the oldest first, and L4 stays unmet.
- **A lifetime on a publish, written by its origin and aged at every hop** (MQTT 5,
  DDS LIFESPAN). It changes the frame, its signature and `publish`. It is what D7
  would need, and can follow.
- **Publishes as QUIC datagrams** (RFC 9221), which are never sent again. A link
  would stop being one reliable, ordered channel (ADR 0002, L11), for every
  implementation of it.
- **Stating that a load above a link's rate is outside every promise.** On the links
  this mesh is for, such a load is an ordinary state, not a fault.
- **Any frame from a peer counts as hearing it** (RFC 4222, the second way). With
  S1 a Hello waits behind the one frame being sent and nothing else, and while that
  frame is being sent no other frame arrives either. It would add something only
  where a link holds several frames below the node, which L17 bounds.
- **The schedule in messaging-runtime.** A smaller change. The simulators would
  still have no queue, and the runtime would have to decode frames to know their
  class and identity.

### Decided by the owner, and assumed

Decided on 2026-11-29:

- The schedule lives in messaging-proto, although the change is the larger one.
- What a node had taken for a link and not handed to it when the link ended is
  counted, ahead of the schedule (S14).
- The lanes wait (Left for later). Everything else of this ADR is built.

Built as this draft assumed, and not confirmed by the owner point by point:

1. What is promised above a link's rate: a task's messages arrive (L16), a publish
   is fresh and not complete (L4, L15), and beyond that D7.
2. T2: neither the wording of the row nor the checker changes. With S5 and S11 a
   late copy is no longer sent. What remains is time inside links, which is L17's.
3. A Create that is retried after its task ended: A11.
4. M19, the requests that are all sent again when a partition heals: unchanged.
   With S4 each of them waits at most once on a link.

### Not decided here

- Refusing at the call a payload that a path cannot carry before its deadline. A
  request of 60 KiB with 30 s to live cannot cross a link of 9 600 bit/s, and the
  origin does not know the rates of the path.
- The interval of a retry from the time answers take, in place of a first interval
  of 1 s (ADR 0021, Not decided here, asks it of large payloads). S4 makes an early
  retry cost one place, not one more copy.
- Whether a notification replaces a waiting one of its channel. For a task it could:
  every Status carries the whole state. Messaging does not know that of its other
  users.
- Whether passing the limit of messages should end the link (S7, L6) on a link that
  is slow and not broken.
- Abandoning the Create when the author cancels a task no Status has arrived for,
  so that the Cancel travels alone (ADR 0021, Consequences; ADR 0023, What the runs
  found beyond the rows). `abandon` makes it possible.
- Which topics go first when D7 applies.

### Left for later: lanes of a link

Not built. The owner set it aside on 2026-11-29, to be taken up if L19 turns out to
matter. It would amend ADR 0002 and ADR 0009, and it is written down so that it need
not be worked out again.

The schedule orders what waits. It cannot interrupt what is being sent, and step 1
showed that one frame can be sent for longer than the dead interval. Putting the
control frames in a queue of their own in the node changes nothing there: they have
to be apart where the bytes are put in order, which is in the link.

A link would become three lanes, one per class of S1. Each lane is reliable and ordered
as a link is today. A message of one lane waits behind no more than one piece of a
message of another, and the control lane goes first, then messages, then publishes.

    LinkSender::send(lane, message)        returns when the lane has taken it
    Node::poll_transmit(now, link, lane)   the next frame of that lane

- messaging-link-quinn: one QUIC stream per lane, with quinn's stream priority.
  QUIC already cuts streams into packets and mixes them.
- A raw link (ADR 0009) stays one channel of messages in order. `Secured`, in
  messaging-link-tls, cuts every frame into pieces of at most `LANE_PIECE_BYTES`,
  marks each with its lane, and sends the pieces of the lanes in the order above.
  That is one implementation for the in-memory radio and for every embedder's link.
- A piece is 1 KiB to start with: under a second at 9 600 bit/s. A Hello then
  arrives at most one piece late, and by that arithmetic the dead interval holds on
  a link of about 4 800 bit/s or more.
- The ALPN changes, so that a node with lanes and one without do not link. The
  frames stay as they are.
- Nothing orders two lanes against each other. A Hello, an LSA and a Data frame do
  not depend on the order between them today.

A second connection per peer, as Cassandra and CockroachDB have, is not what is
proposed. CockroachDB does it because its transport has no priorities; two
connections on one radio share its rate and nothing puts one before the other.
A second radio or frequency for control is another matter and needs link costs
(ADR 0013, Not decided here).

With lanes a frame of 60 KiB still takes 55 s at 9 600 bit/s, but the link stays up
and every other class goes past it. One rule would be added so that its retries do
not line up behind it:

- S13. A copy of a request is not held for a link that is still sending an earlier
  copy of it.

It leaves a link slower than about 4 800 bit/s, where a Hello behind one piece can
still be later than the dead interval; a dead interval that follows the rate of a
link, or a smaller piece, would cover it.

To see L19 again: `messaging-node/tests/slow_link.rs` has the two nodes on the radio
at 9 600 bit/s. A notification of 60 KiB sent there ends the link at 7.1 s and never
arrives, and with lanes it has to arrive with the link up.

### Order of work

A failing test comes before each change (AGENTS.md).

1. Show what is inferred. Done: the tests of `slow_link.rs` and the probe of quinn
   (Context).
2. The schedule: S1 to S9 and S14, `poll_transmit`, the runtime's writer, the
   simulators. No frame changes. S14 is built first, on the writer queue of today.
3. Time left: S10 to S12.
4. What a link holds: the contract and quinn's `send_window`.
5. `abandon`, and A11.
6. The tests of `slow_link.rs` that asserted what L19 does not promise are rewritten
   to what is promised there: the losses are counted and the request has exactly
   one result (N5, N10).
7. ADR 0019 gains the rows; `harness/ddil-expectations.txt` is edited to what the
   runs give; the bounds of N2, E5 and V1 on `limited-9k6` are proposed.

Steps 2 to 6 each leave `cargo xtask check` passing. Steps 2 and 4 change what a
mesh does at size, so they also need `cargo xtask ci` (ADR 0025).

Not in this order, and waiting: the netns run on `limited-9k6`. It means adding the
profile to `PROFILES` in `examples/ddil_process/plan.rs` and deciding its netem
limit, and it needs a privileged Linux container to play.

### Done when

- messaging-proto, by hand-fed frames: a Hello taken after an LSA and a publish
  were queued leaves first; a Hello says what was heard when it was taken; a second
  publish of an origin and topic replaces the first and keeps its place, and a
  lower seq is dropped; three topics are served in turn; the publish that waited
  longest is dropped at the limit; a retry replaces the waiting copy; a response
  replaces the waiting response; a request with no time left is not sent; a relay
  subtracts the time a request waited; passing the limit of messages ends the link;
  every one of these is counted.
- messaging-sim, with a rate on a link: under a load above the rate the delay of a
  publish stays under one turn for 100 seeds; every request still gets exactly one
  result; the same seed gives the same events.
- messaging-runtime, over the in-memory link: the test
  `full_writer_queue_drops_publishes_and_keeps_the_link` is rewritten against S6 and
  S8, and the one of a notification at a full queue against S7.
- messaging-link-quinn: a write waits once the configured bytes are unsent.
- coordination-proto: A11 by name; the property test of ADR 0021 with `abandon`.
- `cargo xtask ddil`: T2, T6 and L4 are met on `limited-9k6`, on three seeds and six
  scenarios, and no verdict of another profile changes.

## Built

Steps 1 to 6 of the order of work are built, on 2026-11-29. Step 7 is done:
ADR 0019 has the rows, and the lines of T2, T6 and L4 for `limited-9k6` in
`harness/ddil-expectations.txt` say met, changed on the owner's word.

### What building it changed

- **A link's writer holds one frame.** It tells the task that owns the node when
  its `send` returned (`Input::Sent`), and that task then asks `poll_transmit`.
- **`Output::Close` also means S7.** The node ends a link whose messages passed
  their limit at the end of the input that passed it, and counts it itself:
  `links_ended_full_queue` and `publishes_dropped` moved from the runtime into
  `Counters`. `Status` shows them as before.
- **The counts of S9:** `lsas_replaced`, `lsas_expired_unsent`,
  `request_copies_replaced`, `responses_replaced`, `request_copies_expired` (no
  time left, at an origin or a relay), `request_copies_ended` (their request
  ended), and `frames_unsent_at_link_end` (S14).
- **A relay uses the origin's mechanism.** It gives a forwarded copy a deadline of
  its own, the time it arrived and what the frame carried, and S5 then applies to
  it. A copy that arrives at a relay with nothing left is no longer forwarded.
- **`abandon` returns nothing** and takes no time; an unknown or ended request is
  left alone. The engine says `Output::Abandon { tag }`, and the drivers map the tag
  as they map a request.
- **A11 took a scenario from two tests** of coordination-sim, the ones of a Cancel
  that reaches an owner with no record of the assignee first. They let a retry of
  the Create arrive after the Cancel; after A11 no retry is sent. They now delay
  one copy of the Create on its way for 6 s. Every assertion stayed, and making an
  owner run a Create for a task it holds cancelled turns both red.
- **messaging-sim has a rate per link** (`Sim::set_link_rate`): a frame holds the
  link for its length over the rate. Without one a link takes every frame at once,
  and no test that existed changed its result.
- **What a peer that does not read shows.** QUIC acknowledges what arrives whether
  or not the application reads it, so such a peer shows its own stream window, the
  1 249 020 bytes of step 1. The test of L17 stops the peer's endpoint instead: the
  link then took 15 420 bytes at the default, 3 084 at 4 KiB and 64 764 at 64 KiB.
- **The two tests that asserted L19's opposite** are replaced: a request of 60 KiB
  on 9 600 bit/s gets exactly one result by its deadline (N10), and what each ended
  link had not sent is counted (N5). In that play the link ends three times and
  nine frames are counted.

### Written against ADR 0024

ADR 0024 landed first and this ADR was merged onto it. The schedule grows no counter
itself: it records each count through the node's tally, and so names what it counts.
`Diagnostic` gains nine variants. Each is one event of messaging-runtime, in the
span of the link it names, but a copy of a request of this node, which is in the
span of its request while that is open.

| Counter | Diagnostic | It names | Event |
|---|---|---|---|
| `publishes_dropped` | `PublishDropped` | `origin`, `seq` of the one not sent, the link, the reason | DEBUG "publish dropped", `replaced` or `not-newer`; WARN, `full-queue` |
| `lsas_replaced` | `LsaReplaced` | `origin`, `seq` of the one not sent, the link | DEBUG "lsa dropped", `replaced` |
| `lsas_expired_unsent` | `LsaExpired` | `origin`, `seq`, the link | WARN "lsa dropped", `expired` |
| `request_copies_replaced` | `CopyReplaced` | `src`, `dst`, the request id, the link | DEBUG, `replaced` |
| `responses_replaced` | `ResponseReplaced` | the responder, the requester, the request id, the link | DEBUG "message dropped", `replaced` |
| `request_copies_expired` | `CopyExpired` | `src`, `dst`, the request id, the link | DEBUG, `expired` |
| `request_copies_ended` | `CopyEnded` | `src` (this node), `dst`, the request id, the link | DEBUG, `ended` |
| `links_ended_full_queue` | `LinkFull` | the link | none of its own: the link's "link down" is a WARN with `full-queue` |
| `frames_unsent_at_link_end` | `UnsentAtLinkEnd` | the link, the frames, and how many were requests, responses and notifications | WARN "frames unsent at link end" if any was, else DEBUG |

- A copy of a request says "request copy dropped" inside its `request` span when it
  is this node's and the span is open, and "message dropped" in the link's span
  otherwise, with `src`, `dst`, `class` and `request` as ADR 0024 names a response.
  Neither is a WARN: a request of this node that times out still gives one WARN,
  "request timed out".
- `UnsentAtLinkEnd` grows its counter by the frames it names, a Hello owed counting
  as one, and is not recorded when nothing waited. The simulators' check, which
  compares the whole of `Counters`, covers it and the eight others.
- `frames_handed_at_link_end` of messaging-runtime is one WARN, "frames handed to
  the link unsent at link end", with `frames`, in the link's span.
- `Relayed` and `Retransmitted` are recorded when the frame is placed in the
  schedule of the link, where the decision is made, not when it leaves.
- `full-queue` now means that a byte limit of the schedule was passed: the messages
  of a link (S7), which ends it, or its publishes (S8), which drops the one that
  waited longest. The writer queue it named is gone.
- New `reason` words: `replaced`, `expired`, `ended`; `not-newer` now also names a
  publish older than the one waiting. New fields: `frames`, `requests`, `responses`,
  `notifications`, counts on "frames unsent at link end". The `input` of a `turn`
  gains `sent`, the writer of a link telling that its `send` returned.
- A `request` span also closes when the request is abandoned, at the call, with a
  DEBUG "request abandoned" inside it and no "request timed out". coordination-node
  abandons inside its flush, before it decides whether a task's span ends, so an
  abandoned Create no longer holds its task's span open.

### The runs

- Before ADR 0024 was merged: `cargo xtask ci` passed, 684 tests and the 37
  simulations of 100 nodes.
- With ADR 0024 merged: `cargo xtask ci` passed, 745 tests and the simulations of
  100 nodes, and the measures below did not move.
- `cargo xtask ddil`, three seeds and six scenarios, both times: three verdicts
  differ from the expectations as they were, and no other. With the three lines
  changed, no verdict differs.

| Row on `limited-9k6` | Expected | Seen |
|----------------------|----------|------|
| T2 | unmet | met |
| T6 | unmet | met |
| L4 | unmet | met |

The measures on `limited-9k6`, milliseconds, the median and the worst, against the
first table of ADR 0023:

| Measure | Before | After |
|---------|--------|-------|
| N2, the last fault to every node reachable | 3 501 / 22 492 | 3 492 / 3 501 |
| E5, the last fault to every subscriber holding the owner's next version | 11 765 / 26 697 | 4 565 / 11 765 |
| V1, contact to the author's first sight of RUNNING or DONE | 7 379 / 53 387 | 7 184 / 8 124 |

ADR 0023 gave `limited-9k6` no bound "until T6 and L4 are decided". Its bound of N2,
5 s and twenty times the one-way delay, now holds there. For E5 and V1 the figures
are given and no bound is proposed: the table does not say which load gave the worst
E5, and ADR 0023 states V1 for clear links only.

### Not built, and not shown

- The lanes (Left for later), and so L19 stands.
- The netns run on `limited-9k6`. Nothing here was played on QUIC at a low rate:
  that the backlog no longer sits inside quinn follows from L17's test and is not
  seen end to end.
- The limits of S7 and S8 and the 16 KiB of L17 are the figures this ADR started
  with. No run chose them.
- In the test of the simulator's rate every publish that was replaced was replaced
  at its origin. S6 at a relay is shown by hand-fed frames only.

## Consequences

- Under a backlog a topic is one piece of state: of two publishes of an origin on
  one topic that wait at a link, the older is lost. Today the newer is lost, at a
  full queue. An application that publishes separate events on one topic loses the
  older ones at a slow link. Neither was promised (D5).
- A link whose messages alone are above its rate sends no publish at all until they
  are through. S1 is strict. Messages are bounded at their origin (M5) and by S7.
- The memory of a link is its two limits and one LSA per trusted origin, about
  5 MiB. Today it is 1 024 frames of up to 64 KiB.
- `Output::Transmit` goes from the public interface of messaging-proto, and
  `writer_queue` from `RuntimeConfig`. messaging-sim, messaging-runtime and every
  test that reads transmitted frames follow.
- `Messaging` gains `abandon`, for every implementation and every embedder.
- After A11 a task whose owner restarts once its first Status was applied is not
  run again by the new run: no Create is left to reach it. Today it is, while the
  Create still runs. T8 promises neither.
- A relay now reads the class of a Data frame it forwards, to find a request and
  its time left. It read `dst` and `ttl` only. A copy that reaches a relay with no
  time left ends there, counted, where it was forwarded before.
- A Cancel that is answered before the Create also ends the Create (A11). A copy of
  the Create that was already on its way can still arrive; the owner holds the task
  cancelled and does not run it (O6, T3).
- ADR 0024, which is a draft, changes the same outputs and the same file of
  messaging-runtime. Whichever lands second is written against the first.
- A small `send_window` costs throughput on a fast link with a long delay. The
  figure is per configuration for that reason.
- The time a request spends inside links is still not counted. On a link that keeps
  L17 it is small; on one that does not, T2 and T3 can still be broken as today.
- The rows are met by removing the backlog, not by making the load fit. An
  application whose load is far above a link's rate gets D7 and a count.

## Enforced by

- The tests of Done when: `messaging-proto/tests/schedule.rs` (S1 to S12 and S14, by
  hand-fed frames) and `tests/request.rs` (`abandon`), `messaging-sim/tests/rate.rs`,
  `messaging-runtime/tests/memory.rs` and `tests/trace.rs` (the events of the
  schedule), `messaging-link-quinn/tests/send_window.rs`
  (L17), `messaging-node/tests/slow_link.rs`, `coordination-proto/tests/engine.rs`
  (A11) and `tests/contract.rs` (the property test), `coordination-sim/tests/tasks.rs`
  and `tests/cancel.rs`.
- The lines of T2, T6 and L4 for `limited-9k6` in `harness/ddil-expectations.txt`,
  which say met: `cargo xtask ddil` fails when a verdict differs.
- That nothing but the schedule hands frames to a link is the type's:
  `Output::Transmit` is gone, and a frame can only leave through `poll_transmit`.
- That an implementation of messaging-link keeps L17 is checked for the two that
  exist. Nothing checks an embedder's own link (ADR 0008).
- D7 and L19 are `not promised` and are never enforced.
