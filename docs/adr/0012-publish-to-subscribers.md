# 0012: Publishes go only to subscribers, along a tree computed from the LSDB

Status: proposed. Replaces the forwarding rule, the topic and the Flood frame of
ADR 0005, changes the LSA of ADR 0003, and changes how ADR 0011 publishes and reads
entities.

## Context

ADR 0005 floods every publish to every node. A node that accepts a flood sends it
to every neighbour except the one it came from, so one publish costs
`2 * links - (nodes - 1)` transmissions: 901 on 100 nodes with 10 neighbours each
(ADR 0007), where 99 would reach everyone. Every node receives each publish once
per neighbour and drops all copies but the first. drone-mesh republishes each
entity at 2 Hz, and every node receives and stores every entity whether or not
anything on it reads it.

Every node already holds the whole topology: the LSDB (ADR 0003). A relay can
therefore work out, without any new exchange, on which links a publish from a
given origin is needed.

Decided with the human owner on 2026-11-25:

- Flooding every publish stops.
- An entity goes only to the nodes that subscribe to it.
- A subscription names one entity or a prefix (`drone**`).
- Delivery uses the LSDB, and subscriptions spread the way LSAs do.
- Branches without a subscriber are pruned, and no node or link carries the same
  publish twice.
- Every subscriber is reached over a shortest path; among those, links are shared
  (2026-11-26).

Three things in the code stand in the way:

1. A topic is a `u16` (ADR 0005). A number has no prefix.
2. All entities share topic 1 (ADR 0011), so a relay cannot tell one entity from
   another without reading the payload, which the mesh layer never does
   (ADR 0010, rule 3).
3. A messaging engine reads every delivery and keeps every entity.

## Decision

### Topics and patterns

- A topic is 1 to 64 bytes chosen by the publisher. The mesh compares topics byte
  by byte and gives them no other meaning. `Topic` stops being a `u16`.
- A pattern is `exact(bytes)`, 1 to 64 bytes, which matches the topic equal to it,
  or `prefix(bytes)`, 0 to 64 bytes, which matches every topic that starts with it,
  that topic included. The empty prefix matches every topic.
- There are no separators and no wildcard inside a pattern. In text (the meshd
  console, an HTTP adapter) a pattern that ends in `**` is a prefix and any other is
  exact: `drone**`, `drone-a`. A single `*` is left without meaning.
- A node holds at most 64 patterns (`MAX_SUBSCRIPTIONS`). `subscribe` past that
  fails with `TooManySubscriptions`. The limit counts the patterns held, not the
  ones advertised, so removing a prefix that covered others can never push the
  advertised set over it.
- What a node advertises is its held set with every pattern removed that a held
  prefix covers, in ascending order. `Subscriptions` in mesh-wire can only be built
  in that form, as `NeighborList` can (ADR 0003), so two nodes with the same
  subscriptions sign the same bytes.

### Subscriptions travel in the LSA

A node's LSA lists its subscriptions next to its neighbours. Nothing else carries
them.

- A change of the advertised set is a reason to originate, exactly as a change of
  the neighbour set is, and the hold-down coalesces it the same way (ADR 0003,
  ADR 0004).
- Everything an LSA already has applies unchanged: the signature, the seq, ageing,
  the refresh, sending the whole LSDB when an adjacency comes up, and the jump
  after a restart (same seq with different content).
- A node is known with its neighbours and its subscriptions, or not at all. There
  is no state in which a node's links are known and its subscriptions are not, so
  no rule is needed for it.
- A subscription change that leaves the neighbour list as it was does not change
  routes.

A separate signed record for subscriptions was considered. It would keep LSAs
small and spare the LSDB an update when only subscriptions change, at the price of
a second copy of every LSA rule and of the state above. At 64 patterns and about a
hundred nodes the size does not matter.

### The delivery tree

Every subscriber is reached over a shortest path, and among shortest paths the
ones that share links are preferred. All nodes compute the same tree from the
same LSDB, origin and topic.

- **Graph.** The nodes of the LSDB, with an edge between two nodes whose LSAs list
  each other. This is the graph routing uses. A node's level is its distance in
  hops from the origin.
- **Subscribers of a topic.** The nodes, other than the origin, whose LSA carries a
  pattern that matches the topic.
- **Needed nodes.** At first the subscribers. Levels are handled from the farthest
  to level 1. In each level every needed node gets one parent, and each parent
  chosen becomes a needed node of the level above. A candidate is a neighbour one
  level closer to the origin.
  1. A needed node with a candidate that is itself a subscriber takes the one with
     the lowest `NodeId`. That candidate receives the publish anyway, so the link
     to it is the only cost.
  2. Until every needed node of the level has a parent: the candidate adjacent to
     the most needed nodes still without a parent, the lowest `NodeId` among
     equals, becomes the parent of all of them.
- **Delivery tree** of an origin and a topic: the origin, the needed nodes, and
  the link from each needed node to its parent. At level 1 the parent is the
  origin.

With an origin S, neighbours A and B (A below B), C adjacent to both, D adjacent
to B, and E adjacent to C:

| Subscribers | Delivery tree | Transmissions |
|-------------|---------------|---------------|
| C, D | S→B, B→C, B→D | 3 |
| A, C | S→A, A→C | 2 |
| E | S→A, A→C, C→E | 3 |

A fixed tree per origin, with each parent the lowest `NodeId` and the branches
without a subscriber cut off, was the first draft. It sends the first row over
S→A, A→C, S→B, B→D: four transmissions, with A relaying for nothing.

### Protocol (mesh-proto)

- **Origination.** `publish(topic, payload)` computes the delivery tree from this node
  for the topic. If it is empty, nothing is signed or sent. Otherwise the publish
  takes the next seq, is signed, and is sent to this node's children in that
  tree.
- **Acceptance.** As ADR 0005: the origin is trusted and is not this node, the seq
  is new in the origin's window, the signature verifies; only then is the seq
  marked seen. A publish is accepted from any neighbour, not only from the parent,
  so nodes whose LSDBs differ for a moment still pass it on.
- **Delivery.** An accepted publish is delivered locally if one of this node's held
  patterns matches its topic. A publish is never delivered at its origin.
- **Forwarding.** An accepted publish with ttl above 1 is sent with ttl - 1 to this
  node's children in the delivery tree of its origin and topic, except the neighbour
  it arrived from, on the lowest link to each. A child without an up adjacency is
  skipped.
- Frames stay droppable at a full writer queue, nothing is retained, and the window
  and the origin expiry are unchanged (ADR 0005).

One publish therefore crosses each link of its delivery tree once and no other link,
however many subscribers lie behind it.

### Wire format

    frame        = version:u8 (=2) kind:u8 body
    Lsa          = lifetime_ms:u32 origin:NodeId seq:u64 count:u16 neighbor:NodeId*count
                   subs:u8 pattern*subs signature:[u8;64]
    pattern      = kind:u8 (0 exact | 1 prefix) len:u8 bytes*len
    Publish      = origin:NodeId seq:u64 ttl:u8 topic_len:u8 topic:bytes*topic_len
                   signature:[u8;64] payload:bytes (rest of frame)

- The frame version becomes 2. A version 1 frame is rejected, Hello included, so
  old and new nodes form no adjacency.
- Publish takes kind 5 from Flood, which no longer exists.
- LSA signing bytes: the tag `mesh-lsa-v2`, then origin, seq, count, neighbours,
  subs and patterns as encoded. Publish signing bytes: the tag `mesh-publish-v1`,
  then origin, seq, topic_len, topic and payload. `ttl` and `lifetime_ms` stay
  unsigned.
- Decoding rejects a pattern list that is not strictly ascending by bytes and then
  kind, that holds a pattern covered by a prefix in the list, or that has more than
  64 entries; an exact pattern or a topic of length 0; and any length above 64.
- The largest LSA grows from 32880 to 37105 bytes. The Publish header is at most
  172 bytes, so `MAX_PAYLOAD_LEN` becomes 65363 bytes for `send` and `publish`.
- Golden byte strings in mesh-wire's tests change with this section.

### The mesh contract (mesh-node)

| | `publish(topic, payload)` |
|---|---|
| Reaches | every node that subscribes to the topic, has a path from the origin, and whose subscription the nodes on that path have learned; never the origin |
| Path | the delivery tree of the origin and topic; a shortest path to every subscriber |
| Copies per receiving node | at most one |
| Reliability, order, retention, source | as ADR 0005 |
| Fails when | never; a publish nobody subscribes to is sent to nobody |

- `MeshHandle` gains `subscribe(pattern)` and `unsubscribe(pattern)`. The held set
  is a set: subscribing twice holds one pattern, and whoever shares a handle counts
  its own users.
- `Deliveries` yields a publish only while a held pattern matches its topic.
  `Addressed::Topic` carries the topic bytes.
- `send` is unchanged.
- `Status` gains the number of patterns held and the number of publishes that had
  no subscriber.
- meshd's console gains `subscribe <pattern>` and `unsubscribe <pattern>`.

### Messaging (changes to ADR 0011)

- An entity is published on the topic that is its id. Topic 1 is no longer used.
- The entity envelope loses its id field. A receiver takes the id from the
  delivery's topic, as it takes the owner from the delivery's origin, so no
  envelope can name another id than the one it was routed by. A delivery whose
  topic is not UTF-8 is dropped and counted.
- Reading is subscribing. A watch takes a pattern over entity ids and holds a mesh
  subscription for as long as it is open; the engine counts the watches per
  pattern and tells the mesh when the first opens and the last closes. Reading
  without a watch returns the records this node holds: the ones it publishes and
  the ones its open watches cover.
- When the last watch that covers a record closes, the record is forgotten at
  once, unless this node publishes it.
- Creating a task needs a record of the assignee (ADR 0011), so the author must
  watch the assignee's id; without one the creation fails with `UnknownAssignee`.
  The owner needs no subscription: it holds what it publishes.
- A publisher learns that another node publishes the same id only if it watches
  that id. `OwnedElsewhere` is returned in that case only. Subscribers receive
  both publishes and settle on the lower `NodeId` as before.
- The typed entry reads by kind among the records a pattern covers. A subscription
  by kind does not exist: a kind is in the envelope, which relays do not read.

### Considered and not chosen

- **Publishers advertise topics and subscribers join towards them.** It suits few
  publishers and no shared view of the topology. Here every node publishes its own
  entities, so there is as much to advertise as there is to subscribe to, relays
  would hold state per origin and topic that needs refreshing, and the reverse
  paths break whenever radio links change. The LSDB already tracks those changes.
- **A gossip overlay per topic.** It is built for networks whose members choose
  their peers and know no topology. Links here are physical, at most 10, and known
  to everyone.
- **A Steiner tree**, approximated (Takahashi and Matsuyama; Kou, Markowsky and
  Berman). It minimises the links of the tree and not the distance to a
  subscriber: a node next to the origin may be served over several hops. The tree
  above keeps every shortest distance and gives up the savings that need a
  detour. With up to 10 neighbours per node there are usually several parents at
  the same distance to choose from.
- **The origin lists the destinations in the frame** and each relay splits the
  list by next hop. Relays then compute nothing and only the origin's view
  counts, but each destination costs 32 bytes in every publish: about 3 KiB when
  a hundred nodes subscribe, more than most entities.
- **Keeping flooding and filtering at the receiver.** It saves storage and nothing
  on the air.

### Not decided here

- Recovering a publish lost on the tree, for example by sending digests on links
  outside the tree and pulling what is missing.
- Giving a new subscriber the current value: it learns an entity at the next
  publish (docs/roadmap.md, fetch on subscribe).
- Putting several publishes into one frame; rate limits; priorities.
- Link costs other than hops.
- Who may subscribe to what. Every trusted node may subscribe to everything.

### Order of work

1. mesh-wire: `Topic` as bytes, `Pattern`, `Subscriptions`, the LSA and Publish
   layouts, version 2, the payload limit, golden vectors.
2. mesh-proto: the held set and its origination, the tree, origination and
   forwarding of publishes, with property tests.
3. mesh-sim: publish transmissions counted per publish; the scenarios below.
4. mesh-runtime, mesh-node, meshd: `subscribe`, `unsubscribe`, `Status`, the
   console.
5. messaging-proto, messaging-sim, messaging-node: the topic of an entity, the
   envelope, watches with patterns, forgetting.
6. The status lines of ADR 0003, 0005 and 0011 name this ADR; docs/architecture.md
   and docs/roadmap.md follow; drone-mesh pins the new revision.

### Done when

- mesh-proto, property tests over random connected graphs: for every origin and
  every set of subscribers, every node computes the same delivery tree; it
  contains every subscriber, each at its shortest distance from the origin; every
  leaf is a subscriber; and the nodes that forward and the links they use are
  exactly that tree. The three rows of the table above give 3, 2 and 3
  transmissions.
- mesh-sim, on a line, a ring and a 100-node mesh with at most 10 neighbours, over
  20 seeds, once LSDBs have converged:
  - a publish is delivered exactly once at every subscriber of its topic and at no
    other node, never at the origin;
  - the transmissions of one publish equal the links of its delivery tree: none with
    no subscriber, the hop distance with one, `nodes - 1` when every node
    subscribes;
  - `exact(drone-a)` receives `drone-a` only; `prefix(drone)` receives `drone` and
    `drone-a`, and neither `dron` nor `car-a`; the empty prefix receives all;
  - a node that subscribes receives the publishes made after its LSA has spread,
    and one that unsubscribes stops receiving and its branch stops carrying;
  - a subscriber that restarts receives again after it subscribes again, and the
    copy of its old LSA does not keep its old subscriptions alive;
  - after a partition heals, publishes reach the subscribers on the far side;
  - a publish with a forged signature is neither delivered nor forwarded.
- mesh-wire: golden vectors for the LSA and Publish; decoding rejects each
  malformation listed under Wire format; a version 1 frame is rejected.
- mesh-runtime and mesh-node: over the in-memory transport, a publish reaches a
  subscriber through a relay that does not subscribe, and the relay's application
  sees no delivery.
- messaging-sim, same topologies: a node holds exactly the entities its watches
  cover and the ones it publishes; a task is created for a watched entity and
  fails with `UnknownAssignee` for an unwatched one; the scenarios of ADR 0011 pass
  with every reader watching.
- A command transcript: three meshd in a line; the far node subscribes with
  `drone**`; a publish of `drone-a` is delivered there and not at the middle node,
  and a publish of `car-a` leaves the origin on no link.

## Consequences

- One publish costs the links of its delivery tree instead of
  `2 * links - (nodes - 1)`: at most `nodes - 1`, and nothing when nobody
  subscribes. Only the nodes on the tree verify its signature.
- The redundancy of flooding is gone. A frame dropped at a full writer queue, a
  relay that fails, or a trusted relay that withholds, loses the publish for
  every subscriber behind it; under flooding another path delivered it. The
  application's republish covers a single loss, as before. Recovery on the tree
  needs its own decision.
- While LSDBs differ after a topology or subscription change, nodes compute
  different trees. A publish may then miss a subscriber, or reach a node twice
  and be dropped by the window. It cannot loop, because a node forwards a seq
  once. The interval is bounded by the hold-down plus the time an LSA takes to
  cross the network.
- A new subscription takes effect after its LSA has reached the relays, up to one
  hold-down (1 s) later than the call, and the reader then waits for the next
  publish of each entity.
- Subscribing and unsubscribing each cost one LSA across every link, at most one
  per hold-down per node. Subscriptions are meant to change rarely next to
  publishes.
- Every node learns what every other node subscribes to, and relays see topics,
  which are entity ids, in the clear. Payloads were readable by every trusted
  node already.
- A node that reads many entities one by one runs out of patterns at 64 and has
  to use a prefix. Ids that share readers should share a prefix; choosing ids is
  now part of designing an application.
- A relay matches each publish against the patterns of every node in the LSDB,
  at most 64 each, and the result can be kept per topic until the LSDB changes.
- A node that publishes an id another node also publishes is no longer told
  unless it watches that id.
- An application cannot create a task for an entity it does not watch.
- The tree is not the smallest one. No subscriber is served over a detour, so a
  saving that needs one is not taken, and the choice within a level is greedy: a
  parent that gathers the most nodes of one level can cost a link more in the
  levels above. Against the first draft, on 300,000 random layered graphs of up
  to 21 nodes, it used fewer links on about a quarter, the same on the rest, and
  one link more on one.
- A tree belongs to an origin and a set of subscribers, not to an origin alone.
  A node keeps the trees it computed until the LSDB changes; topics with the same
  subscribers share one.
- The tree counts hops, as routing does, and is bounded by `default_ttl`.
- The wire format changes for the mesh and for messaging. All nodes of a mesh
  change together.
- mesh-node's and messaging-node's APIs change (`Topic`, `subscribe`, watches
  with patterns); drone-mesh changes with them.

## Enforced by

To be written with the implementation.

- Types in mesh-wire: `Topic`, `Pattern` and `Subscriptions` cannot hold a value
  outside their bounds or a set that is not canonical.
- The tests under "Done when": golden vectors, the tree property tests, the
  mesh-sim and messaging-sim scenarios, and the transcript.
- Sans-IO (R-011, R-016) and the layers (R-017) are unchanged. The mesh matches a
  topic, which is a header the publisher fills in, and still reads no payload;
  as in ADR 0010 that part of rule 3 stays with review.
- Nothing enforces that applications choose ids with useful prefixes. Accepted.
