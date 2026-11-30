# 0019: What each part promises on DDIL links, and where recovery lives

Status: proposed, implemented in part: ADR 0021 implements the rows of requests,
notifications, channels and tasks; the two runs of Verification are not built.
Amends ADR 0005 (the contract of `send`), ADR 0017 (a send with no route), ADR 0011
(what the author sends, the Query, lost, a creation with no route, the order of
Statuses) and ADR 0014 (how a cancel travels, and a request and reply primitive,
which it did not choose). States, without changing them, promises of ADRs 0002,
0003, 0005, 0007, 0011, 0013 and 0014. Amended by ADR 0022 (the rows of a node and
of the delivery of a publish bind every implementation of model's `Messaging`) and
by ADR 0026 (L4, L6, N5 and N10 reworded; L15, L16, L17, L19, N19 and D7 new) and
by ADR 0031 (the limits of L2, L7, L8, N2, N6, E5 and V1, filled in below; V2 a check
that fails) and by ADR 0039 (L17 reworded) and by ADR 0041 (the limit of N2 on a
slow link).

## Context

The mesh is meant for links that are denied, disrupted, intermittent and limited
(DDIL; ADR 0002 names them as the reason links are swappable):

| Condition | What a link does |
|-----------|------------------|
| Denied | No path between two nodes for longer than the lifetimes in use, or a peer that is heard and cannot be linked |
| Disrupted | Delay, delay that varies, and stalls |
| Intermittent | Contact that comes and goes |
| Limited | A low rate |

Nothing says what the mesh promises under them. Three things stand in the way.

- The promises are spread over the Decision, Consequences and Done when of eight
  ADRs, by the order the work was done in, not by which part keeps them.
- The simulators cannot show a low rate. A link is a reliable, ordered channel
  (ADR 0002), so loss below it reaches the protocol as delay, a lower rate or
  silence. What a node then does is in messaging-runtime: a full writer queue drops
  a publish and ends the link for any other frame (ADR 0005). messaging-sim and
  coordination-sim run the sans-IO state machines and have no queue.
- Recovery from loss is split in a way that costs the most where links are worst.
  `send` is reliable "hop by hop only" (ADR 0005), so a frame is lost when a relay
  has no route or a link ends with it queued, and the sender is not told.
  Coordination covers that itself: the author sends a Create or a Query for every
  open task every second and the owner answers each (ADR 0011). On a limited link
  that traffic is the load.
- The same Query hides a second gap. A Status carries no number: "Two Statuses in
  RUNNING are not ordered, and the one that arrives last sets the detail"
  (ADR 0011). A late one puts an older detail back, and only the answer to the
  next Query corrects it.

The human owner reviewed the promises part by part on 2026-11-28 and decided the
points this ADR records. Lattice, which this mesh takes after, was read for how it
delivers a task; what was found is under What Lattice does.

## Decision

### Scope

This ADR states the target. The work it starts is the promises below and the
simulators and tests that check them. Changing messaging-proto, messaging-runtime
and coordination-proto to meet the rows marked new is outside it; the protocol of
requests and channels needs its own ADR. A row the code does not meet is named in
Consequences.

### The parts and their kinds of promise

Promises are listed by the part that keeps them: a link, a node, the delivery of a
publish, an entity, a task. A row has one of four kinds:

- `always`: holds after every event, under the fault model of its layer.
- `recovers`: holds once the condition the row names is met.
- `bound`: a limit on a cost, a count or a time.
- `not promised`: something a run on DDIL links shows and a reader might assume.
  A checker never asserts it, and nobody "fixes" it without a new ADR. A feature
  that simply does not exist (priorities, rate limits) is not a row.

"new" in the Source column means no earlier ADR promises it. A bound whose number is
open is measured in the in-process run first and then proposed as an amendment.
"Checked" names the run of Verification that checks the row. Numbers L10 and T5 were
dropped in review and are not reused.

### Fault model, one per layer

- **Messaging** keeps its promises on links that delay, limit the rate, stall, end
  and come back, in any pattern over time, across partitions, and with nodes that
  restart, their wall clock set back or not. Forged frames from a trusted node and
  one-way links (L9) are outside it.
- **Coordination** keeps its promises under what the messaging contract leaves: a
  request reaches it more than once, late and in any order, or times out; a
  notification is lost or late, but never follows a newer one of its channel; a
  publish is lost or arrives out of order; nodes restart. It no longer assumes that
  a message it must not lose is lost without a word.
- Applications send and publish only through coordination, as ADR 0012 already
  leaves to prose.

### A link

Keeps one authenticated, reliable, ordered channel between two neighbours.

| ID | Promise | Kind | Source | Checked |
|----|---------|------|--------|---------|
| L1 | Two nodes that come back into range link again | recovers | ADR 0007 | both |
| L2 | The time L1 takes has a limit: 5 s and six times the one-way delay of the link | bound | new; announce interval 5 s and backoff up to 30 s are the material; the limit ADR 0031 | both |
| L3 | A link that dies young is re-dialed no faster than the backoff | bound | ADR 0007 | both |
| L4 | A publish that waits at a link is replaced by a newer one of its origin and topic. When the publishes of a link pass their limit, the one that waited longest is dropped. Both are counted, and the link stays | always | ADR 0026; before it ADR 0005, ADR 0013 | both |
| L5 | While the application's load is within what the link carries, the adjacency stays up | always | new | both |
| L6 | A link whose waiting requests, responses and notifications pass their limit in bytes is ended, and made again under L3 | always | ADR 0026; before it ADR 0005 ("ends the link for any other frame") | in-process |
| L7 | On a path with loss and delay, a link is established within a limit: the limit of L2 and four announce intervals (25.6 s on 100 ms of delay and 10% of the packets lost) | bound | new; the limit ADR 0031 | netns |
| L8 | With announcements lost on a real segment, two nodes link within eight announce intervals (40 s, with half the announcements lost) | bound | new; the limit ADR 0031 | netns |
| L9 | A pair that hears each other one way only stays unlinked | not promised | ADR 0007, Consequences | none |
| L11 | While a link is up its frames arrive in the order sent, none missing, none twice. A link that went silent has ended and is never resumed; a new one is made | always | ADR 0002; ADR 0007 ("A link ends only when it fails or its Hellos stop") | both |
| L12 | Any number of links to one peer are one adjacency: nothing is delivered twice because of them | always | ADR 0003, ADR 0005 | in-process |
| L13 | Of the links to one peer, the lowest `LinkId` with an up adjacency carries the traffic. When it ends, the next takes over and no LSA is originated | recovers | ADR 0003 ("a lost parallel link changes the next hop without changing any LSA"), ADR 0005 | in-process |
| L14 | Discovery holds one link per peer, whatever the number of shared interfaces, and never dials a peer that has a static link | always | ADR 0007; messaging-proto `Discovery::link_up` | both |
| L15 | A publish waits at a link no longer than the link takes to send one publish of each origin and topic that crosses it, and the control frames and messages that came meanwhile | bound | ADR 0026 | in-process, through E5 |
| L16 | A Hello, an LSA, a request, a response or a notification waits behind no publish but the one being sent | always | ADR 0026 | in-process, through T6 |
| L17 | A link holds no more unacknowledged than its configuration states, and a QUIC link only what its congestion window, which follows the delay of the path, lets it send at once | bound | ADR 0026, ADR 0039 | none: the tests of the two links |
| L19 | That a frame which takes longer to send than the dead interval arrives. The peer ends the link; the frame and what waited behind it are counted, and a request of that size times out | not promised | ADR 0026 | none |

Links over two bearers at once, chosen by quality, are not part of this decision:
that needs link costs (ADR 0013, Not decided here).

### A node

Knows which nodes it can reach and carries requests and notifications to them.

| ID | Promise | Kind | Source | Checked |
|----|---------|------|--------|---------|
| N1 | Nodes joined by links see each other as reachable and route along a shortest path | recovers | ADR 0003 | both |
| N2 | The time N1 takes after the links settle has a limit: 5 s and twenty times the one-way delay; on a link of 9 600 bit/s or slower 12 s; on a path that loses packets or announcements the limit of L7 or L8 besides | bound | new; the limit ADR 0031, on a slow link ADR 0041 | both |
| N3 | While adjacencies flap, a node originates at most one LSA per hold-down (1 s) | bound | ADR 0007 | both |
| N4 | A node killed and started again rejoins, with its wall clock set back or not | recovers | ADR 0004, ADR 0006 | both |
| N5 | Whatever a node drops, it counts: what the schedule of a link replaces or drops, what it had not handed to a link when the link ended, coordination messages that fail a check | always | ADR 0005, ADR 0011, ADR 0026 | both |
| N6 | The memory a node uses has a limit under every condition: 64 MiB at the peak of the node process of the netns run | bound | new; the limit ADR 0031 | netns |
| N7 | With more nodes in range than `max_neighbors`, the links can leave a node cut off although radio reaches it | not promised | ADR 0007, Consequences | none |
| N8 | A request or a notification to a node outside the trust list fails at once: not found | always | new | both |
| N9 | A request to a trusted node with no route at the time of the call waits for one until its deadline, and is carried if a route appears | recovers | new | both |
| N10 | Every request its caller did not give up gives its caller exactly one result by its deadline: the response, or timed out | bound | new; giving up is ADR 0026 | both |
| N11 | A request whose route changes on the way is answered if another route exists before its deadline. The messaging layer does the retrying | recovers | new | both |
| N12 | That a request reaches the application of its destination once. Every copy that arrives is handed over and answered, in whatever order they arrive; being idempotent is the layer above's | not promised | new; limits ADR 0005 ("Copies per receiving node: at most one") | none |
| N13 | The order of messages that share no channel, and that a notification arrives: it is sent once | not promised | ADR 0005 | none |
| N14 | The layer above is told when a node it could reach is no longer reachable, and when it is again | always | new | both |
| N15 | The layer above is told when a node restarted | always | new | both |
| N16 | On a channel, a notification or a response is never handed to the application after a newer one from the same node. The older one is dropped and counted | always | new | both |
| N17 | A notification on a channel the application has not opened is dropped and counted | always | new | in-process |
| N18 | A message of a new run of a node is never taken for one of an earlier run, and when one arrives the application is told that the peer of its channel restarted | always | new | in-process |
| N19 | A request is handed over with no more time left than its deadline leaves, less the time it waited at the nodes on its way. Time inside a link is not subtracted, and L17 bounds it | always | ADR 0026 | none: the tests of messaging-proto |

Timed out does not mean that the request did not arrive: the response may be what
was lost. A request that cannot be kept until its deadline times out early; it is
never dropped without a result (N5, N10).

### The delivery of a publish

Hands a publish to the nodes that subscribe to its topic, and to no other.

| ID | Promise | Kind | Source | Checked |
|----|---------|------|--------|---------|
| D1 | A publish never reaches the application of a node that does not subscribe to its topic | always | ADR 0013 | both |
| D2 | A node's application gets one publish at most once, and a publish cannot loop | always | ADR 0013 | in-process |
| D3 | One publish costs at most the links of its delivery tree, and nothing when nobody subscribes | bound | ADR 0013 | in-process |
| D4 | A new subscription takes effect up to one hold-down (1 s) after the call plus the time its LSA takes to reach the relays | recovers | ADR 0013, Consequences | in-process |
| D5 | That a publish arrives. A node with no path at publish time never gets it, and one dropped at a full queue is gone for every subscriber behind it | not promised | ADR 0005, ADR 0013 | none |
| D6 | The order in which publishes arrive. When the path changes, an older publish can arrive after a newer one | not promised | ADR 0005 | none |
| D7 | Which topics arrive in time when a link cannot send one publish of each within the time their subscribers keep them | not promised | ADR 0026 | none |

A publish is best effort and stays so. Nothing here changes ADR 0005 or ADR 0013.

### An entity

Shared state that only its owner writes and its subscribers hold alike.

| ID | Promise | Kind | Source | Checked |
|----|---------|------|--------|---------|
| E1 | A record is replaced only by the rule of ADR 0011, so its version from one owner never goes down | always | ADR 0011, Entities | in-process |
| E2 | A node holds the entities it publishes and the ones its open subscriptions cover, and no other | always | ADR 0013, Coordination | both |
| E3 | A record expires its lifetime after it arrived, by the receiving node's clock. No rule compares the clocks of two nodes | always | ADR 0011, Entities and Time | in-process |
| E4 | Entities are eventually consistent: once faults stop, after the owner's next publish every subscriber with a path holds the owner's latest version. Publishes that arrived out of order or not at all change nothing in that result | recovers | ADR 0011, Done when; ADR 0013, Consequences; the wording on order is new | both |
| E5 | The time E4 takes has a limit: one publish interval, 3 s and twenty times the one-way delay; on a link of 9 600 bit/s or slower one publish interval and 10 s; on a path that loses packets or announcements the limit of L7 or L8 besides | bound | new; the limit ADR 0031 | both |
| E6 | When two nodes publish one id, every subscriber settles on the record of the lower `NodeId` | recovers | ADR 0011, Entities | in-process |
| E7 | An owner that restarts with its clock set back is applied again once the old records have expired: one lifetime and the 60 s window | recovers | ADR 0011, Consequences | in-process |
| E9 | That one publish of an entity reaches its subscribers. A subscriber that missed it holds the older record until the next publish, and none once the lifetime ran out. Keeping an entity alive is the application's republish | not promised | ADR 0011 ("Nothing is retransmitted. The application republishes at its own rate"), ADR 0005 | none |

The application keeps republishing, at an interval shorter than the lifetime. The
owner decided against moving the republish into coordination: it is enough that an
application knows a publish is best effort.

### A task

A command that reaches its owner once and whose progress reaches its author.

| ID | Promise | Kind | Source | Checked |
|----|---------|------|--------|---------|
| T1 | At the author a task's state never moves back, its detail is never replaced by an older one, and nothing is applied after DONE | always | ADR 0011, Status; the detail is new (N16) | both |
| T2 | While the owner holds a task it is handed to an agent or handler at most once, however many copies of its Create arrive. The owner tells copies apart by the task's id | always | ADR 0011, Arrival | both |
| T3 | A task whose cancel reached the owner first is never run. A Create that arrives with no lifetime left is stored as DONE, failed, expired, and never handed over | always | ADR 0014, Cancel; ADR 0011, Arrival | in-process |
| T4 | A creation for an assignee the author holds no record of, or of a kind the record does not accept, fails at the caller and stores nothing. A creation whose owner cannot be reached now does not fail: the task is PENDING and its Create waits under N9 | always | ADR 0011, Creation; that it waits is new | both |
| T6 | If author and owner can reach each other again before the deadline of a request, the Create and a cancel reach the owner and the end of the task reaches the author. The messaging layer does the retrying (N9 to N11) | recovers | ADR 0011, Done when; that messaging retries is new | both |
| T7 | The author reports a task lost when the owner stayed unreachable for longer than a grace period (N14), when the owner restarted (N15, N18) or answers that it does not hold the task, or when the Create timed out (N10). Lost is not a state: a Status that arrives later is applied and the task is reported again | bound | ADR 0011, Lost; the causes other than the answer are new | in-process |
| T8 | That a task runs at most once across a restart of its owner. A Create that reaches the new run with lifetime left is run again. Within one run T2 holds | not promised | ADR 0011, Consequences ("at least once, not exactly once") | none |
| T9 | That a RUNNING task ends | not promised | ADR 0011, Lifetime and Consequences | none |
| T10 | For one task the author sends one Create request and at most one cancel request, and the owner one notification per change while RUNNING and one request when the task is DONE. The messaging layer retries the requests; nothing is sent on an interval and there is no Query | bound | new | in-process |

What stays in coordination is what makes a request safe to repeat (N12): the owner
tells copies of a Create apart by the task's id (T2), a state that only moves
forward takes requests in any order (T1), and a cancel that arrives before its
Create still stops the task (T3). The number that orders Statuses is the channel's,
not the task's (N16).

### Across parts

| ID | Promise | Kind | Source | Checked |
|----|---------|------|--------|---------|
| V1 | On an intermittent link, a contact of a stated length is enough to establish the link, converge the routes and carry a task's Create and its first Status: 5 s on clear links. From contact to the author's first sight of the task RUNNING or DONE takes no longer than 5 s and twenty times the one-way delay, 12 s on a link of 9 600 bit/s or slower | bound | new; the limits ADR 0031 | both |
| V2 | The in-process run and the netns run give the same verdict on the same scenario. A difference is an error in the in-process link model | always | new | both: the netns run plays each scenario in process too (ADR 0031) |

### Requests, notifications and channels (amends ADR 0005 and ADR 0017)

`send` becomes two operations: a request, which the application at the other end
answers, and a notification, which nobody answers. Their names are settled with the
implementation.

| | `send` today (ADR 0005, ADR 0017) | A request | A notification |
|---|---|---|---|
| Answered | no | by the application of `dst`, with a payload | no |
| Reliability | hop by hop only | retried by the messaging layer until it is answered or its deadline passes | sent once |
| Result | none once the call has returned | exactly one: the response, or timed out (N10) | none |
| Fails at once when | no route at the time of the call (`RequestError::NoRoute`) | `dst` is outside the trust list (N8) | `dst` is outside the trust list, or no route |
| No route at the time of the call | fails | waits for a route until the deadline (N9) | fails |
| The route changes on the way | the frame is lost | answered if another route exists before the deadline (N11) | the frame is lost |
| Copies per receiving node | at most one | one or more (N12) | at most one |
| Order | not guaranteed | not guaranteed (N12) | on a channel, never after a newer one (N16) |
| Source | not authenticated | unchanged | unchanged |

A channel ties the messages of one exchange together.

- The layer above opens a channel under an id it chooses, at each of the two nodes,
  and closes it when it has no more use for it.
- Each message a node sends on a channel carries that node's next number for the
  channel, and the node's run. The numbers are the messaging layer's: the layer
  above keeps no counter.
- A notification or a response whose number is at or below one already handed over
  is dropped and counted (N16). A response that is dropped still ends its request.
- A request is not held to that rule (N12). A retry has to be answered, or a lost
  response is never made up for, and the answer is a new message with a new number.
- A notification on a channel that is not open is dropped and counted (N17). A
  request on one is handed over, and the application answers it.
- A number from another run than the one the channel knows means that its peer
  restarted (N18).
- A request or a notification may name no channel. Then nothing orders it (N13).

A request or a notification to this node is handled locally, as a `send` is today.
`publish` is unchanged.

The messaging layer also tells the layer above which nodes became unreachable or
reachable again (N14) and which restarted (N15). Today `status()` lists the reachable
nodes when asked, and nothing reports a restart. N18 reports a restart only when a
message of the new run arrives; a peer that restarted and stays silent is N15's.

### A task is a channel (amends ADR 0011 and ADR 0014)

The id of a task is the id of its channel.

| Message | From, to | Sent as |
|---------|----------|---------|
| Create | author to owner | a request whose deadline is the task's remaining lifetime; answered with the Status |
| Cancel | author to owner | a request; answered with the Status |
| Status on the move to RUNNING and on each change of the detail | owner to author | a notification |
| Status when the task is DONE | owner to author | a request; answered with a receipt |

- The author opens the channel when it creates the task, the owner when it stores
  it. Each closes it when it forgets the task (ADR 0011, Retention).
- The interval (`TASK_RESEND_INTERVAL_MS`) and the Query go. A request for a task
  the receiving node does not hold is answered "unknown", as a Query was.
- An owner that restarted is learned from N15 or N18, or from that answer.
- Lost follows T7. It still is not a state of the task.
- `NoRoute` no longer fails a creation (T4). A Create that times out makes the task
  lost.
- A Status lost while RUNNING is not sent again. Every Status carries the whole
  state, so the next one makes up for it.

### What Lattice does (informative)

Read on 2026-11-28 from Anduril's developer reference for tasks and from the patent
"Lattice mesh" (US 10,812,978). The patent need not describe today's product.

- The mesh has publish and subscribe, and RPC. An RPC over several hops is a TLS
  connection whose packets the relays forward. What happens to it when the path
  breaks is not described.
- A task carries a status version, and a status update with a lower version than
  the one known is ignored as stale.
- A task is delivered before a deadline. When an acknowledgement is required, it is
  sent again until the agent reports a status that confirms receipt, and the
  delivery fails once the deadline has passed. The reference says why: a send that
  returned shows only that the task reached a local buffer.

So Lattice has streams in its mesh and still orders and repeats in its task layer:
a task outlives any one connection. This ADR takes the same two rules, a number
that drops what is stale and a retry that only the receiving application ends,
bounded by a deadline, and puts them in the messaging layer, so that the layer
above does not write them again.

### Verification

Two runs check the rows, each for its own reason.

- **The in-process run** shows that the promises hold end to end on DDIL links. It
  runs the real messaging-runtime, link security and coordination-node in one
  process over in-memory links that are shaped per pair and direction (delay, rate,
  stalls, a schedule of contact), on virtual time. It drives `CoordinationHandle`,
  the interface applications program against. An agent runs it as a skill and
  keeps its transcript as evidence.
- **The netns run** shows the same on what production is made of: one process per
  node in Linux network namespaces, real QUIC and multicast, links shaped by the
  kernel. It runs fewer scenarios, in CI on pull requests. ADR 0018 removed the only
  binary, so this run brings a process back.

### Sentences this ADR replaces or limits

- ADR 0005, Application contract, the rows of `send` "Reliability | hop by hop only"
  and "Fails when | no route at the time of the call". Replaced by the table of
  requests and notifications.
- ADR 0005, Application contract, the row of `send` "Copies per receiving node | at
  most one". Limited to a notification: a request arrives one or more times (N12).
- ADR 0005, Application contract, the row of `send` "Order | not guaranteed".
  Limited: on a channel a notification or a response never follows a newer one
  (N16).
- ADR 0005, How a messaging layer uses this: "Its retransmission and anti-entropy
  run on top of these primitives." Replaced for a request: the messaging layer
  retries it. It stays true of a notification and of a publish.
- ADR 0017, A node is a value its user owns: "A send that has no route says so in
  its result, as before." Replaced for a request by N8 and N9: only a `dst` outside
  the trust list fails at once. It stays true of a notification.
- ADR 0003, Forwarding: "No route or ttl reaching 0 drops it." Limited: it is true
  of a frame and no longer of the request the frame carried.
- ADR 0011, Status: "Two Statuses in RUNNING are not ordered, and the one that
  arrives last sets the detail." Replaced by N16 and T1.
- ADR 0011, Consequences: "A task has no version, so a Status in RUNNING that
  arrives late puts an older detail back. The answer to the next Query corrects it,
  within one interval." Replaced: the number of the channel drops it.
- ADR 0014, Considered and not chosen: "A request and reply primitive beside tasks
  (a ROS service). On a lossy path it needs the repeats and the duplicate handling a
  task already has." Limited: beside tasks, in coordination, it stays not chosen.
  The repeats move below tasks, into the messaging layer, and tasks use them.
- ADR 0011, Creation: "`NoRoute` fails the creation and nothing is stored."
  Replaced by T4.
- ADR 0011, What the author sends: "On an interval until the task is DONE: the
  Create again while no Status has arrived, a Query once one has", and "The interval
  is 1 s (`TASK_RESEND_INTERVAL_MS`)." Replaced by T10.
- ADR 0011, Query: "For an id it does not hold it answers "unknown" to the `src`. A
  Query follows a Status, so that means the owner restarted." Replaced: there is no
  Query. A request for a task not held is answered "unknown", and a restart is also
  learned from N15 and N18.
- ADR 0011, Lost: "The author reports a task as lost, and stops, when the owner
  answers "unknown" (it restarted) or a retention period has passed since its last
  Status arrived, or since the creation if none has." Replaced by T7.
- ADR 0011, Consequences: "Each open task costs one Query and one Status per
  interval on the path between author and owner." Replaced: a task costs the
  messages of T10.
- ADR 0011, Consequences: "A task that ends during a longer partition is reported
  lost and its outcome never reaches the author". Limited to a partition that
  outlasts the deadline of the request that carries the DONE.
- ADR 0014, Cancel: "Once the author has asked, every Create and Query for the task
  carries it, and one is sent at once without waiting for the interval." Replaced:
  the cancel is one request.

### Not decided here

- The protocol of requests and channels: the wire format, how a response finds its
  request, the interval between retries and how it grows, what a relay holds, how
  one run of a node is told from another, and the limits on open channels and on
  requests that wait.
- How the result of a request (N10), a request to answer, and the notices of N14,
  N15 and N18 reach the owner of a node, and whether the notice of a restart comes
  before the first delivery of the new run. Since ADR 0017 a call on the node
  returns at once and `next` returns deliveries only; `start_on` takes the
  `MessagingNode` alone, and its `Notices` stay with whoever started it.
- Whether a request or a notification that names no channel stays in the interface.
  Coordination needs none.
- The numbers: the deadlines of a cancel and of the request that carries a DONE;
  the grace period of T7, where 60 s is today's retention period. The limits of L2,
  L7, L8, N2, N6, E5 and V1 are ADR 0031's, filled in above.
- The representative load and the link figures of each condition: the nodes, the
  size, republish interval and lifetime of the entities, the rate of tasks, the
  delay and rate of the links. Without them a limited link shows nothing.
- The design of the two runs: where the shaping of in-memory links lives (ADR 0015
  says messaging-link-memory "is not a simulator: it has no seed and no modelled
  clock"), which process the netns run starts (ADR 0018 names an HTTP interface
  over coordination-node as the process that would serve entities and tasks, with
  its own ADR), and how the gate carries a check the code does not meet yet
  (AGENTS.md: never weaken a check to get green).
- What a subscription stream and a typed task give a reader that falls behind, as
  when a burst arrives after contact returns. A draft on what coordination promises
  under faults, set aside on 2026-11-28 and not merged, decides it.

### Order of work

1. This ADR, agreed row by row.
2. An ADR for the two runs, then the runs, with one checker per row.
3. An ADR for the protocol of requests and channels (ADR 0021), then the code, until
   no row is unmet.

## Consequences

- When this ADR was written the code did not meet N8 to N18 and T10, the detail in
  T1, nor T4, T6 and T7 as worded here. ADR 0021 implements them. L5 is expected to
  fail and is not yet shown to: the writer queue is bounded in messages (1024), not
  in bytes, and Hellos share it, so on a slow link a backlog can hold a Hello back
  for longer than the dead interval (4 s).
- Tests of the resending (a lost first Create, a lost Status) became tests of the
  messaging layer.
- The set-aside draft on what coordination promises under faults states one fault
  model for coordination in which messages are lost. It is rewritten against the
  two fault models of this ADR before it lands, and its generated schedules drop
  notifications and time requests out where they dropped sends.
- Nothing in the repository runs nodes as separate processes since ADR 0018, and
  discovery over real interfaces is tested on macOS only. The netns run is the test
  on Linux that ADR 0018 leaves to "whoever changes the beacon on Linux".
- A task open for an hour costs its Create and its Statuses, not 3600 Queries and
  3600 Statuses. On a limited link that is the difference between carrying the
  application's load and carrying coordination's.
- A detail no longer goes back at the author, and an application no longer carries
  a counter of its own for that, as ADR 0011, Consequences, asked of it. A Status
  lost while RUNNING stays lost until the next change.
- Whatever answers a request must take it more than once and in any order (N12).
  Coordination does. Another user of messaging-node has to, and nothing checks it.
- The author learns that a task is lost from the routing the mesh already pays
  for, not from its own silence. An owner that is reachable and whose agent has
  stopped is not lost: the task stays RUNNING (T9).
- On an intermittent link a creation no longer fails for lack of a route. An
  application that wants to fail fast reads the reachable nodes first.
- The messaging layer holds requests that wait for a route or a response, and two
  numbers and a run for each open channel. That memory is bounded (N6), so a
  request can time out before its deadline when too many wait.
- Entities stay as they are: an application that publishes once and stops loses the
  entity at its subscribers after one lifetime, and on a limited link the republish
  interval is the load.
- `send` becomes two operations for every owner of a `MessagingNode`, drone-mesh
  included.
- Two links to one peer still carry on one, chosen by age, not by quality.

## Enforced by

In part. The two runs do not exist yet, so no row is checked on a shaped link, and
the rows whose bound is open (L2, L5, L7, L8, N2, N6, E5, V1, V2) have no checker.
The ADR that designs the runs names a checker for every row. Since ADR 0031 the
bounds are verdicts of both runs, compared with `harness/ddil-expectations.txt`,
and V2 fails `cargo xtask ddil-netns`.

- The rows ADR 0021 implements are enforced by the tests of its Done when: hand-fed
  frames, the two simulators, and nodes in one process over the in-memory link.
- The rows taken from earlier ADRs keep the enforcers those ADRs name.
- The rows marked `not promised` are never enforced: a checker does not assert
  them, and only review stops a change that promises one without a new ADR.
