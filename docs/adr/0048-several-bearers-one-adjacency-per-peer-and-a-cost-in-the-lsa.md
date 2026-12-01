# 0048: A node has several bearers, a peer is one adjacency, and an LSA carries a cost

Status: proposed; stages 1, 2 and 3 are built (see Built). Amends ADR 0002 and ADR 0015 (what a node is
composed of), ADR 0003 and ADR 0005 (which of the links to one peer carries the
traffic, what an LSA holds and how a route is chosen), ADR 0007 (one link per peer),
ADR 0013 (what the delivery tree is built by), ADR 0019 (L13 and L14 reworded),
ADR 0026 (where the schedule lives, and which link L6 ends) and ADR 0044 (the frame
version). Three points were the owner's to decide and were written as recommended:
one cost per adjacency, a cost the bearer declares, and the order of the first two
stages. The owner decided the first two as recommended, a cost declared by the bearer
as a coarse step by the order of magnitude of its nominal rate; the stages were built
in the order 1, 2, 3. They are marked "Decided".

## Context

A node is to use more than one means of reaching its peers at once: QUIC over an IP
interface and a slow radio on a serial line, say, with the radio taking over when
the IP path is gone and the mesh preferring the fast path while both are there.

messaging-proto is most of the way there. `Node` works in `LinkId`s, and any number
of links to one peer are already one adjacency (ADR 0019, L12 and L13). Four things
hold a node to one kind of link, or waste the second one:

| Where | Today |
|-------|-------|
| messaging-runtime `LinkRuntime<T: Transport, B>`, messaging-node `compose` | A node is fixed by type to one `Transport` and one `Beacon` |
| messaging-proto `Discovery` (`may_dial`, `link_up`) | One link per peer, whatever the two share (ADR 0007, L14) |
| messaging-proto `Node` | The LSDB is sent and every LSA flooded on each link, so twice to a peer with two links. The link that carries traffic is the lowest `LinkId`, whatever its quality. What waits to be sent waits at a link (ADR 0026) and is dropped when that link ends, although another link to the same peer is up |
| messaging-proto `spf.rs`, messaging-wire `LsaBody` | An LSA lists its neighbours as `NodeId`s and nothing else; a route is a breadth-first search, so the fewest hops |

How five other systems arrange this was read before deciding. The reading was done
through summaries of the primary sources; no quotation was checked word for word.

| | What the upper layer sees | Several links to one peer | What a route is chosen by |
|---|---|---|---|
| Zenoh | One transport per ZenohId, over N links | Yes; a link is picked per message, statically, by priority and reliability | A static weight per neighbour; an edge of the graph is a peer, links are not seen |
| Reticulum | An interface with a bit rate and a mode; a neighbour has no identity | No such notion | One path per destination: the announce that arrived first |
| Babel | A neighbour is (interface, address) | Two neighbours, two candidate routes | The sum of link costs, with hysteresis |
| batman-adv | A routing table per interface | Alternating by default, bonding optional | Throughput |
| iroh | One connection to an EndpointId, over several paths | Yes; one path is active, the others are backups | A tier, then round-trip time |

Zenoh and Reticulum abstract over several means but do not choose routes by them.
The shape to follow is Zenoh's and iroh's (identity above, anonymous links below,
the adjacency lasting until its last link ends); the routing is Babel's (a cost per
means, summed along a path). Reticulum's metadata per interface and its budget for
control traffic are worth having later.

## Decision

Routing stays link-state. Three things change, in three stages that can each be
merged alone.

    Node (NodeId)
     └─ Adjacency   one per peer; what routing sees; cost = the least of its links'
         ├─ Link    QUIC on wlan0      cost 1    active: all traffic
         └─ Link    radio on serial0   cost 64   standby: Hellos only
    Bearer          a means this node has (a transport, a beacon, a profile); any number

### 1. A node holds a set of bearers

- messaging-link gains `Bearer`, a trait that can be a trait object, and
  `LinkProfile`: a cost, a Hello interval and a dead interval.
- `Transport`, `RawTransport` and `Beacon` do not change. An adapter wraps each as a
  `Bearer`; the typed address and the static dial targets stay inside the adapter.
- `LinkRuntime` holds a `BTreeMap<BearerId, Box<dyn Bearer>>` and loses its type
  parameters. It still knows no concrete link; only messaging-node picks one.
- An announced address is already opaque bytes, so the wire does not change.
- `start` and `start_with` stay, as the short form for one bearer. More are added
  through a builder.

Nothing a node does on its links changes in this stage.

### 2. An adjacency is a first-class thing in messaging-proto

- The schedule of ADR 0026 moves from the link to the adjacency.
  `poll_transmit(now, link)` takes from the adjacency's queue only when `link` is
  the active one: "a link decides what to send when it can send" gains "and on
  which link".
- **The active link** is the two-way link with the least (cost, `LinkId`). Every
  other link to that peer is standby and carries Hellos only.
- When the active link ends, the next becomes active and the queue stays. An LSA is
  originated only if the adjacency's cost changed.
- The LSDB is exchanged and an LSA flooded once per adjacency, on the active link.
  A slow standby radio is not sent a second copy of what the fast link carried.
- Hello and dead intervals are per link: `link_up(now, link, peer, profile)`.
- One link at a time carries an adjacency's traffic, but the one that does can
  change while the one before it still carries frames: a cheaper link comes up and
  becomes two-way, or the active one ends with frames in flight that the peer's end of
  it may still read. Order within a link (L11) is then not enough: what one node
  sends to one peer is read by that peer in the order sent, across a change of the
  active link (below, "Order at a switch").
- **L6**: when the requests, responses and notifications waiting for a peer pass
  their limit, every link to the peer ends, each counted as a link ended at its
  limit, and what waited is counted once. Ending only the active link would move the
  same queue, still past its limit, to a link no faster.

#### Order at a switch

Each direction is kept on its own: `LinkId`s are each end's own, each end has its own
profiles, and the two ends need not agree on which link is active.

- A link's Hello carries the sender's number for the link (its raw `LinkId`). Every
  link starts with a Hello, and a link is two-way only after the peer heard one, so a
  receiver knows the sender's number of every link the sender may carry traffic on.
- The sender calls the time a link carries its traffic, from the first frame taken
  from the queue on it until it stops being the active link, a *use* of the link. A
  use ends with a **Handoff** on that link, if it is still up: the last frame of the
  use. The Handoffs on a link are counted from 1.
- The first traffic on the next active link is a **Takeover** naming the use it
  follows: the sender's number of the link of that use and the number of the Handoff
  that ends it. The use to follow is remembered for a peer after its last link ended,
  so a new adjacency to it follows the old one too.
- The receiver holds every frame but a Hello that arrives on a link after a
  Takeover, in the order it arrived, while a link of the same peer, other than this
  one, that the sender numbers as the Takeover names is up and has not been read up
  to that Handoff. When it has, or it has ended, what was held is handled in order;
  a held Handoff or Takeover is handled in its turn, so a chain of switches unwinds in
  the order it was made.
- The hold is bounded twice. In time, by the dead interval of the link waited for:
  a link that no longer carries anything ends. In bytes, by
  `Config::link_message_bytes`: past it, the links waited for are ended and counted
  as `LinkFull`, and what was held is handled. The bytes counted are what the hold
  takes in memory: a frame is held as the bytes it arrived in, decoded when it is
  handled, and is charged its length and the slot that keeps its place, its link and
  the time it arrived, so that a stream of the smallest frames is bounded as a stream
  of the largest is. Nothing held is dropped; frames in flight on a link that ends
  are lost as before (L11).
- A held frame is handled as if it had been handled when it arrived: the time it was
  held is taken from the lifetime it carries, the time left of a request (ADR 0026,
  S11) and the lifetime of an LSA. One whose time ran out while held goes the way of
  one that arrived with none: a copy of a request is dropped when a link would take
  it and counted as `CopyExpired`, an LSA of no lifetime is ignored. The node's clock
  does not go back: the frame is handled at the time of its release, less the time
  held. A Publish, an LSA request and the ttl of a Data frame count hops, not time.
- The work a frame that releases nothing costs does not grow with what is held: the
  frames held are kept in a queue per link, and only the first of each link whose
  wait ended is looked at. Of those, the one that arrived first is handled first.
- The sender never waits: the active link carries traffic at once, so a switch to a
  fast link costs the receiver the delay of the slow one's last frames, not a round
  trip on it. A node that restarted numbers its links anew; the receiver then waits
  for every link of the number named, and order across a restart is not kept.
- The state this takes is, at the sender, the use that carries the traffic and the use
  the next must follow; at the receiver, per link, the Handoffs read and the use its
  frames wait for, and the frames held, each with the time it arrived and its place
  among the frames held of the peer. Which link is active is not stored.

Discovery follows:

- `Discovery` counts links and decides to dial per (peer, segment). A segment is
  (bearer, interface).
- The neighbour limit still counts peers. A peer has at most a set number of links,
  2 by default: the best, and one on another bearer.
- The rule as built: `Discovery` dials a peer once on each bearer it heard the peer
  on, the bearer of the cheapest segment first, up to `max_links_per_peer`; on a
  bearer it dials the cheapest of the peer's segments whose dial is due, and the next
  segment of that bearer once that dial failed. So it never dials two links on one
  segment, nor on one bearer. A peer with a static link, or with a link this node
  accepted, is not dialed: the end that accepts a link knows the bearer it came in on
  but not the interface (see Built), so it cannot say which segment it holds, and only
  counts links per peer up to `max_links_per_peer`.

The wire changes in this stage: frame version 7 (from 6) adds the link number to the
Hello and the frames Handoff and Takeover. Two promises of ADR 0019 are reworded:

- **L13**: of the links to one peer, the two-way one with the least (cost,
  `LinkId`) carries the traffic. When it ends, the next takes over, what waited for
  the peer is still sent, and no LSA is originated unless the adjacency's cost
  changed. (As built, what one node sends to one peer is also read in the order
  sent across the change.)
- **L14**: discovery holds one link per peer and segment, at most the set number
  per peer, and never dials a peer that has a static link.

### 3. An LSA carries a cost

- A neighbour in an LSA is `(NodeId, Cost)`. The frame version goes up from 7, and
  so does the version in the tag an LSA signs.
- An adjacency's cost is the least cost of its links. Of the costs its two ends
  give, the greater is used, so the graph stays undirected.
- Routes are the least-cost paths (Dijkstra), and the delivery tree is built by
  cost. Every node still computes the same tree from the same LSDB, origin and
  topic (ADR 0013); ties are broken by `NodeId` as today.
- **Decided: one cost per adjacency.** Two, one per kind of traffic, would let
  a slow radio carry requests and no publishes, at the price of two route
  computations. The encoding leaves room to add a second.
- **Decided: the bearer declares its cost**, a coarse step by the order of
  magnitude of its nominal rate. A cost then changes only when the links of an
  adjacency change, which the existing hold-down of 1 s (`lsa_holddown_ms`) already
  covers. A measured cost (ETX, round-trip time) needs hysteresis against flapping
  and comes later.

Every node of a mesh takes this stage at once: a frame of another version is not
decoded.

### Order

**Decided: stage 1 first** if QUIC and a radio are to run together soon; stage
2 first if the waste on today's parallel links (the LSDB sent twice, the queue
dropped at a switch) matters more. The two do not depend on each other. Stage 3
needs both to be worth anything and is last.

### Considered and not chosen

- **Sharing load across the links to a peer, or bonding them.** It loses when the
  links are unlike, which is the case this is for, and it brings frames out of
  order.
- **One sequence space over several links**, as Zenoh has. A frame overtaken on
  another link is dropped there; the report is open (eclipse-zenoh/zenoh issue
  2529).
- **For order at a switch, the sender waiting for the peer to acknowledge the
  Handoff** before it uses the new link. It needs no hold at the receiver while the
  old link lives, but every switch then costs a round trip on the slow link, and when
  the old link dies before the answer the receiver still needs a rule against what
  that link delivers late.
- **Numbering the uses of an adjacency** instead of naming the link of the use
  followed. A number that starts again when a node restarts or its adjacency ends
  makes a new adjacency's traffic look older than the last; naming the link and the
  Handoff on it needs no number that outlives a link.
- **One keep-alive for all the links of a peer**, as Zenoh has. A link that died
  would not be noticed while another lives.
- **QUIC multipath in place of the adjacency.** quinn had none when this was
  written, and a bearer that is not IP needs the adjacency anyway.
- **Distance-vector routing, or Reticulum's single path with hops that are not
  authenticated.** The delivery tree needs the LSDB every node shares, and trust
  rests on authenticated links. Reticulum's author lists multipath as future work
  (markqvist/Reticulum discussion 659).

### Not decided here

- Resolved in stage 3: the width of `Cost` on the wire and the scale of its steps.
  Two bytes, never zero; 1 at 10 Gbit/s and four times as much for each decade
  slower (see Built).
- How meshd's configuration file names bearers (ADR 0045). meshd keeps its one
  QUIC bearer, of cost 1.
- A budget for control traffic on a slow bearer (see Consequences).
- A measured cost, with hysteresis, and a second cost per kind of traffic. The
  encoding leaves room for the second (see Built); neither is built.
- Keeping a route within `default_ttl` hops. A route is the path of least cost
  whatever its hops (see Consequences).
- Resolved in stage 2: what the end that accepts a link can know of its segment
  (see Built). It knows the bearer and not the interface, so the limit per (peer,
  segment) is kept by the end that dials, and the accepting end keeps the limit per
  peer.

## Built

Stage 1 is built. What building it decided where this text left it open, or changed:

- **`Bearer`** (messaging-link) is object safe; its futures are
  `BoxFuture<'_, T>`, a pinned box. A link it hands out is a `DynLink`, a `Link` of a
  `DynSender` and a `DynReceiver`, which erase the types of the two halves and are
  themselves a `LinkSender` and a `LinkReceiver`; `Link::erased` makes one. Its
  methods: `profile()`; `accept()`; `static_dials()`, the number of static addresses,
  and `dial_static(index)`; `dial_announced(interface, addr)`, which decodes an
  address a peer announced and dials it, or is `None` if the bearer cannot dial it;
  and the beacon half, `announce(interface, datagram)`, `rescan()` and `listen()`. A
  bearer without a beacon has no interfaces. An interface is a bearer's own.
- **`LinkProfile`** is `{ cost: u32, hello_interval_ms: u64, dead_interval_ms: u64 }`.
  In this stage the runtime reads only `cost`, which the `link` span records with the
  new field `bearer` (ADR 0024 gains two fields, renames none); the two intervals are
  carried and not read, and every link takes its timing from the protocol `Config` as
  before. messaging-node gives each bearer it builds cost 1 and the intervals of the
  node's protocol `Config`, so that passing the profile to `link_up` in stage 2
  changes nothing for a node that sets no other. `u32` is the width in memory, not on
  the wire, which stage 3 decides.
- **`TransportBearer::new(transport, beacon, dial, profile)`** is the one adapter: a
  `Transport` and a `Beacon` of the same address type, `NoBeacon` for none. A
  `RawTransport` becomes a `Transport` through messaging-link-tls's `Secured` first,
  as before, so it needs no adapter of its own; messaging-node composes the two.
- **`LinkRuntime`** has no type parameter. `LinkRuntime::new(node, config)` and
  `LinkRuntime::with_discovery(node, discovery, config)` make a node with no bearer;
  `add_bearer(Box<dyn Bearer>) -> BearerId` adds one, numbered from 0 in the order
  added, and starts it at once if the node runs. It holds them as
  `BTreeMap<BearerId, Arc<dyn Bearer>>`, not `Box`: the tasks that accept, dial and
  listen on a bearer each hold it. `BearerId` is messaging-runtime's. With discovery,
  every bearer's beacon is listened to; one without a beacon never reports anything.
- **A segment** is numbered by the runtime: each (bearer, interface) it first hears
  of takes the next number, from 0, and keeps it for as long as the runtime runs.
  An announcement for a segment goes out on that bearer's interface only, and a dial
  of the addresses a peer announced on segments of two bearers tries each on its own
  bearer. `Discovery` itself is unchanged: one link per peer, whatever the bearers.
- **The builder** is messaging-node's `Builder`:
  `Builder::new(LinkConfig)?.bearer(raw, dial)?.bearer_with_beacon(raw, beacon, dial)?.start()?`,
  which gives a `StartedWith`. Each bearer is raw channels the node secures, as in
  ADR 0009. The node has discovery when any of its bearers has a beacon, and refuses
  to start with no bearer. `start_with(config, raw, beacon)` and
  `start_with_static(config, raw, dial)` are its short forms for one bearer; `start`
  builds one QUIC bearer as before. The builder takes no QUIC bearer yet.
- **`LinkConfig`** loses its type parameter and its `dial`, which went to the bearer,
  and `link_send_window`, which only QUIC read and `start_with` never did.

Stage 2 is built. What building it decided where this text left it open, or changed:

- **The adjacency** is messaging-proto's private `Adjacency`, one per peer in
  `Node`: its links (`BTreeMap<LinkId, Link>`), the `Schedule` of ADR 0026 without
  the Hello, the requests for LSAs it asked for (P2 of ADR 0030 is now per peer), and
  the state of "Order at a switch". A `Link` keeps its `LinkProfile`, whether it heard
  the peer and is two-way, when it last heard and owes its next Hello, the Hello and
  the Handoff it owes, its Handoffs sent and read, and the peer's number for it.
  `Node` keeps an index from `LinkId` to peer. `Adjacency::active` derives the active
  link each time; nothing stores it. A use the sender ends is ended at once, after
  every change of the links, so a use never outlives its link being active. What
  the sender's next use follows is kept per peer after its last link ends.
- **`Node::link_up(now, link, peer, profile)`** takes messaging-proto's own
  `LinkProfile` (`LinkProfile::new(cost, hello_interval_ms, dead_interval_ms)`, which
  refuses a Hello interval of zero or a dead interval not longer than it;
  `Config::link_profile(cost)` gives the configuration's timing). messaging-proto
  cannot name messaging-link's (R-011), so messaging-runtime converts each bearer's
  when it is added: `LinkRuntime::add_bearer` returns `Result<BearerId, ConfigError>`.
  `Config::hello_interval_ms` and `dead_interval_ms` stay, as the timing of
  `Config::link_profile` and the interval of P2.
- **`Node::active_link(peer)`** is new. `next_hop(dst)` gives the active link of
  the first hop; routes are kept by the first hop's `NodeId`, and `spf::first_hops`
  is generic over what names the first hop. An LSA is originated, and routes
  recomputed, only when the set of adjacent peers changes.
- **Diagnostics** that name the link a frame waited for name the active link of the
  peer, else its lowest link; `UnsentAtLinkEnd` names the last link of the peer.
- **M19**: a copy of a request that waits for a peer is sent again at once only if
  the peer has no link left; one that a link took is sent again at once if that link
  ended, as before.
- **The wire**, version 7: `Hello { heard, link }`, a 2-byte `Handoff` (kind 7) and
  `Takeover { link, handoff }` (kind 8, two `u64`s). The announcement shares the
  version.
- **Discovery** (`Discovery`): `segment_up(now, segment, SegmentKind { bearer, cost },
  addrs)`; `LinkKind::Dialed(segment)`; `link_down(now, peer, kind)` and
  `dial_failed(now, peer, segment)` name what ended; `DiscoveryOutput::Dial { peer,
  segment, addrs }` dials one segment; `DiscoveryConfig::max_links_per_peer`, 2 by
  default. A dial that used to carry every segment's addresses at once now tries one
  segment, and the next segment of the same bearer once that failed.
- **What the accepting end can know of a link's segment.** The runtime knows the
  bearer whose `accept` gave the link. It does not know the interface: `Bearer::accept`
  returns a link and its peer only. Of the existing links, messaging-link-memory has
  no interface but its one `RADIO` per bearer, so its bearer is its segment; a QUIC
  connection accepted from a link-local IPv6 address carries the interface as the
  scope id of its remote address, but one accepted on any other address carries
  none, and the bearer API does not pass it. So the accepting end enforces only the
  number of links per peer, and the end that dials keeps one link per bearer; as
  only the lower `NodeId` dials a discovered peer, the two ends do not race.
- **The runtime** passes the bearer's profile with every link to `Node::link_up`,
  the bearer and the cost of each segment to `Discovery`, and remembers how each
  link came up (accepted, static, or dialed on which segment) for
  `Discovery::link_down`.
- **messaging-node's `Builder`** takes a QUIC bearer, `quic(QuicBearer)`, which it
  binds at once; `StartedWith::local_addrs` gives the address each QUIC bearer is
  bound to, in the order added. `start` is a `Builder` with one QUIC bearer.
  `Builder::profile(LinkProfile)` gives the next bearer added its profile; a bearer
  without one costs 1 and has the protocol's timing.

Stage 3 is built. What building it decided where this text left it open, or changed:

- **`Cost`** is model's, so that every layer names it and `Status` carries it; it
  is re-exported by messaging-wire, messaging-node and coordination-node. It wraps a
  `NonZeroU16`: a zero cost cannot be built, decoded or declared, so a path always
  costs more than any of its parts. `Cost::new(u16) -> Option<Cost>`, `Cost::MIN`
  (1), `Cost::MAX` (65535), `get()`, and the `const fn of_rate(bits_per_second)`
  that is the declared scale: 1 at 10 Gbit/s and above, times 4 for each decade
  below, capped at `Cost::MAX` below 1 kbit/s:

  | Nominal rate | Cost |
  |---|---|
  | 10 Gbit/s and above | 1 |
  | 1 Gbit/s | 4 |
  | 100 Mbit/s | 16 |
  | 10 Mbit/s | 64 |
  | 1 Mbit/s | 256 |
  | 100 kbit/s | 1024 |
  | 10 kbit/s | 4096 |
  | 1 kbit/s (9600 bit/s) | 16384 |
  | below 1 kbit/s | 65535 |

  Four per decade, not the ten that transmission time would give, keeps nine
  classes in two bytes; one class slower is still worth four hops of the faster,
  and a 9600 bit/s radio a thousand hops of 100 Mbit/s, more than any path of a
  mesh. A path's cost is a `PathCost`, 64 bits, summed by `PathCost::then`, which
  saturates: no sum of a path a mesh can hold reaches it, so a sum never wraps into
  a cheap path. The tests and the sims use other costs than the steps where a tie
  or a near tie is wanted; any non-zero `u16` is a cost.
- **messaging-link's `LinkProfile::cost`** is a `NonZeroU16`, as messaging-link
  names no workspace crate (harness/arch.toml); it converts to and from `Cost`
  without a check. messaging-proto's `LinkProfile::new`, `Config::link_profile`
  and `SegmentKind::cost` take a `Cost`. messaging-node's `Builder::cost(Cost)`
  gives the next bearer added links of that cost with the protocol's timing, as
  `Builder::profile` gives a whole profile; meshd's one QUIC bearer costs 1.
- **The wire**, frame version 8 (the announcement shares it): an LSA is
  `lifetime_ms:u32 origin:NodeId seq:u64 run:u64 count:u16 costs:u8
  (neighbor:NodeId cost:u16*costs)*count subs:u8 pattern*subs signature:[u8;64]`,
  and the bytes it signs, from `origin` to the patterns, follow the tag
  `mesh-lsa-v5` and the mesh. `costs` is `COSTS_PER_NEIGHBOR`, 1; decoding rejects
  another number (`UnsupportedCostCount`) and a cost of 0 (`ZeroCost`), and still a
  list not strictly ascending by node. The room for a second cost, one per kind of
  traffic, is `costs`: a later version writes 2 and each neighbour's second cost
  after its first, which keeps its place. A neighbour costs 2 bytes more, an LSA 1
  byte more: 21 bytes on an LSA of ten neighbours, and the largest LSA, 1024
  neighbours and 64 patterns of 64 bytes, is 8412 bytes, not 6363.
  `NeighborList` holds `Neighbor { id, cost }`; built from `(NodeId, Cost)` in any
  order, it keeps the least cost of a node listed twice, and gives `ids()`,
  `cost(&id)` and `contains(&id)`.
- **The cost of an adjacency** is that of its active link, which is the two-way
  link of least (cost, `LinkId`), so the least of its two-way links:
  `Node::adjacency_costs()` gives each adjacent peer with it. After every change of
  the links, the node compares these costs with what they were; it originates an
  LSA, within the hold-down as before, when the set of peers or one of their costs
  changed, and sends the LSDB to a peer that joined. So the active link ending
  originates an LSA if the next costs more; a dearer link coming up beside the
  active one, or a link of the same cost taking over, originates none. The LSA lists
  the cost of each adjacency at the time it is originated: changes inside a
  hold-down are coalesced and the LSA at its end lists the last cost.
- **The graph** of routing and of the tree: an edge joins two nodes whose LSAs list
  each other, and weighs the greater of the two costs they give
  (`spf::edges`). A node's own edges come from its own LSA in the LSDB, as before,
  so it weighs them as everyone else does.
- **Routes** (`spf::first_hops`) are Dijkstra's, with the label (path cost, first
  hop's `NodeId`) ordered as a pair: of the paths of least cost to a node, the one
  whose first hop has the lowest `NodeId`, whatever their hops. With every edge of
  one cost this is exactly the breadth-first search it replaces, whose route is the
  first hop of lowest `NodeId` on a shortest path. `Node::route(dst)` gives the
  first hop and the path's cost; `next_hop` is unchanged.
- **The delivery tree** (`DeliveryTree::compute`) is built on the distances of
  Dijkstra from the origin. A candidate parent of a node is a neighbour through
  which a path of least cost reaches it. Tiers are the nodes of one cost from the
  origin, handled from the dearest to the cheapest; a node of a tier that is needed
  (a subscriber, or a parent chosen for a dearer node) and has no parent yet takes,
  first, the candidate of lowest `NodeId` that is needed already; then, until every
  one of the tier has a parent, the candidate of the most needed nodes without a
  parent becomes the parent of all of them, the lowest `NodeId` among equals,
  counting those of the tier and those of cheaper tiers that have no needed
  candidate. The origin is never needed. ADR 0013's preference for shared links is
  therefore kept within a tier and extended across tiers: with costs, tiers are
  mostly of one node, and gathering only within a tier would leave a parent that a
  cheaper subscriber needs unused. With every edge of one cost, the tiers are the
  hop levels, no candidate of a level is one of a nearer level, and the tree is the
  one ADR 0013 builds, link for link.
- **Where an operator looks.** model's `Status` gains `adjacency_costs`, each
  adjacent peer with its cost, and `routes`, a `Route { to, via, cost }` for each
  node routed to; mesh.proto's `NodeStatus` gains `adjacencies` (11) and `routes`
  (12), and `meshd status` ends a node's line with `via V, cost C` and `adjacency
  A`. The `link` span already records the cost of each link (stage 1).
- **messaging-sim** takes a cost at each end of a link, `connect_with_costs`;
  `check_routes` checks that every route is a path of least cost
  (`edge_cost`, `least_costs`), which with every link of one cost is the shortest
  path it checked before, and `lsa_bytes(link)` counts the LSA bytes a link took.
- **Tests whose expectation changed.** Stage 2's
  `when_the_active_link_ends_the_next_sends_what_waited_and_no_lsa_is_originated`
  had its two links at costs 64 and 1; the cheap one ending now changes the
  adjacency's cost and originates an LSA, as the reworded L13 says. It is now
  `..._at_one_cost`, with two links of one cost, and its other half is a test of its
  own. `what_waited_is_counted_once_when_the_last_link_to_the_peer_ends` ended the
  cheap link first, which now queues an LSA for the peer that the end of the last
  link counted as a third unsent frame; its links now cost alike, and it ends the
  active one first. The golden bytes of every frame give version 8, and
  `meshd status` prints the costs. No route or tree of a mesh whose links cost alike
  changed: the 100-node simulations, the tree tests of ADR 0013 and
  `equal_cost_paths_prefer_the_lowest_next_hop_id` pass unchanged.

## Consequences

- A peer reached by two bearers stays a neighbour while either works, and what was
  waiting for it when the better one ends is sent on the other. What ADR 0026
  counts as unsent when a link ends is then counted when the last link of an
  adjacency ends, not at each; a link that ends before it counts only the Hello or
  Handoff it owed. L6 of ADR 0019 ends every link of a peer whose waiting bytes pass
  their limit (stage 2).
- After a switch of the active link, the receiver may hold what arrived on the new
  link for as long as the old one takes to deliver its last frames, at most its dead
  interval. What the frames held take, their bytes and a slot each, counts against
  `link_message_bytes`, and the time a frame is held counts against its lifetime.
- A Hello is 11 bytes, not 3: the link number costs 8 bytes a Hello.
- A node keeps up to twice as many links as neighbours. A standby link costs its
  Hellos.
- `tree.rs` is built by cost (stage 3), and the properties ADR 0013 tests are shown
  again under mixed costs: the same tree at every node, every subscriber with a path
  in it over a path of least cost, every leaf a subscriber; and with one cost, the
  tree of ADR 0013 itself.
- **A route may have more hops than the shortest, and the ttl counts hops.** A Data
  frame, a Publish and an LSA request leave with `default_ttl` (64) and are dropped
  where it runs out, so `default_ttl` must cover the hops of the longest
  least-cost path of the mesh, not its diameter; its documentation says so. Nothing
  else was changed: a least-cost path has at most as many hops as the mesh has
  nodes less one, 64 covers every path of a mesh up to 65 nodes and the meshes of
  the 100-node simulations, and a larger mesh whose cheap paths are long sets a
  larger ttl (up to 255, which the default timing allows). The check that ties `lsa_refresh_ms`, `default_ttl` and
  `hop_decrement_ms` to `lsa_lifetime_ms` is about flooding, which crosses every
  adjacency whatever it costs: the copy of an LSA that arrives first comes the fastest
  way, which is usually the way costs that follow the rate prefer, so the same
  `default_ttl` bounds its hops, and the check stands. A copy that comes over more
  hops than that was possible before costs too, wherever a long fast path beat a
  short slow one. Choosing among least-cost paths those of at
  most `default_ttl` hops was not built: it is not Dijkstra, and the tree would have
  to follow it. No timer of a request or of an LSA depends on hops.
- **Loop freedom.** A publish is forwarded at most once per origin and seq by each
  node (ADR 0005, ADR 0013), so it cannot loop whatever trees the nodes compute
  while their LSDBs differ; that is unchanged. With the same LSDB, Data cannot loop:
  each hop of a route is on a path of least cost and costs at least 1, so the cost
  left to the destination falls strictly at every hop (`check_routes` checks it in
  every simulation). While LSDBs differ, a Data frame can loop as it could by hop
  count, until its ttl runs out; a change of cost is a new cause of such a window,
  as a change of neighbours was, at most one LSA per hold-down per node.
- Changing the active link to one of another cost now costs an LSA flooded through
  the mesh, where stage 2 originated none. A flapping cheap link beside a standby
  one originates at most one LSA per hold-down, as a flapping adjacency did.
- Routes and trees are computed by Dijkstra, with a queue ordered by cost, where a
  breadth-first search was. On the 100-node simulation of ADR 0013
  (`hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_0`, all
  links of one cost) one run took 53 s against 46 s before stage 3, one run each on
  the same host.
- Stage 3 changes behaviour that depends on the size of the mesh, so it needs the
  100-node simulations (`cargo xtask ci`, ADR 0025).
- **A slow bearer that is the only bridge between two parts of a mesh carries
  every LSA.** The estimate this ADR first gave, 12 kbit/s from 440 bytes per LSA,
  predates the 2-byte `NodeId` of ADR 0044. Measured in messaging-sim
  (`hundred_nodes_split_by_a_slow_bridge_send_every_lsa_across_it`): two halves of
  50 nodes, about ten neighbours each, joined by one link of `Cost::of_rate(9_600)`,
  with the default timing; once settled, the bridge carried 132 080 bytes of LSAs in
  300 s, exactly ten refreshes of an LSDB of 13 208 bytes (132 bytes an LSA), so
  each refresh of each node crossed it once: about 3.5 kbit/s, more than a third of
  a 9 600 bit/s link, before any Hello, request or publish. A cost keeps traffic off
  the radio while a better path exists; it does nothing when the radio is the only
  path. That case needs a budget of its own and is not solved here.
- The cost is a declaration. A bearer that declares itself fast and is not is
  believed, until costs are measured.
- An embedder that calls `start`, `start_with` or `start_on` changes nothing. One
  that names `LinkRuntime<T, B>` loses the type parameters, and one that calls
  `start_with_static` passes its static addresses to it rather than in `LinkConfig`.

## Enforced by

Stage 1, by tests:

- messaging-node `tests/bearers.rs`:
  `a_node_with_two_bearers_relays_between_a_peer_on_each` (a node links to one peer
  over each of two bearers by static dials, and notifications and a publish cross
  from one bearer to the other, each delivered once);
  `a_node_finds_neighbours_through_the_beacons_of_two_bearers` (the same by
  discovery, through two beacons that number their one interface alike);
  `two_links_to_one_peer_over_two_bearers_are_one_adjacency_that_delivers_once` (two
  static links to one peer, one on each bearer, are one adjacent peer, deliver a
  publish and a notification once, and the peer stays reachable while either link
  is cut in turn: ADR 0019, L12).
- messaging-runtime `runtime::tests::two_bearers_that_number_an_interface_alike_have_a_segment_each`.

Stage 2, by tests:

- messaging-proto `tests/adjacency.rs`, real nodes over links whose frames the test
  carries by hand, each end numbering a link its own way:
  `the_two_way_link_of_least_cost_carries_the_traffic_and_the_other_only_hellos` and
  `of_two_links_of_one_cost_the_lower_link_id_carries_the_traffic` (L13: the active
  link, at both ends; a standby link carries Hellos only);
  `when_the_active_link_ends_the_next_sends_what_waited_and_no_lsa_is_originated_at_one_cost`
  (L13 reworded; named `..._is_originated` until stage 3, see Built);
  `what_waited_is_counted_once_when_the_last_link_to_the_peer_ends`
  (S14 with the queue at the adjacency);
  `the_lsdb_is_exchanged_and_an_lsa_flooded_once_per_adjacency_of_two_links`;
  `hello_and_dead_intervals_are_each_links_own`;
  `a_slow_link_with_frames_in_flight_is_not_overtaken_by_a_fast_link_that_came_up`,
  `order_across_a_switch_holds_in_both_directions`,
  `the_old_link_dying_mid_handover_lets_go_of_what_waited_behind_it`,
  `a_switch_to_the_next_link_after_the_active_one_died_keeps_order` and
  `frames_held_past_their_limit_end_the_link_they_wait_for` (order at a switch, and
  the bounds of the hold);
  `a_hold_of_tiny_frames_is_bounded_by_what_they_take_not_by_their_wire_bytes`
  (a peer that names a use it never ends and sends 2-byte Handoffs ends the link
  waited for before it is held more frames than the bound covers at 16 bytes beside
  each; what was held is handled and the link carries traffic again);
  `time_spent_held_counts_against_the_lifetime_a_frame_carries` and
  `a_request_whose_time_ran_out_while_held_is_not_relayed` (ADR 0026, S11 across a
  hold, for a request and an LSA); `messages_past_their_limit_end_every_link_to_the_peer`
  (L6); `a_copy_waiting_for_a_peer_is_not_sent_again_when_its_active_link_ends`
  (M19); `a_hello_gives_the_senders_number_for_its_link`.
- messaging-proto `node::adjacency::tests`, on the adjacency alone:
  `a_frame_that_releases_nothing_examines_no_held_frame_of_a_link_still_waiting`
  (100 frames that release nothing with 10 000 held look at no more than one frame
  per link each, by a count of the frames looked at that only tests build),
  `frames_held_on_interleaved_links_are_released_in_the_order_they_arrived`,
  `a_chain_of_switches_unwinds_in_the_order_it_was_made` and
  `a_link_whose_wait_ended_is_not_held_up_by_one_still_waiting`.
- messaging-proto `tests/discovery.rs` (L14 reworded):
  `a_peer_heard_on_two_bearers_is_dialed_once_on_each_and_never_twice_on_one_segment`,
  `the_links_to_a_peer_are_at_most_the_set_number_the_cheapest_first`,
  `an_accepting_end_counts_the_links_of_a_peer_and_dials_none_beside_them`, and
  `honest_announcements_on_two_segments_are_both_accepted_even_when_sent_together`,
  which now shows one dial at a time on the segments of one bearer.
- messaging-sim `tests/scenarios.rs`:
  `losing_the_parallel_link_that_carries_traffic_sends_what_waited_and_originates_no_lsa`,
  the in-process row of L13 (ADR 0019), with the queue of a slow link outliving it.
- messaging-node `tests/bearers.rs`:
  `what_waits_for_a_peer_outlives_the_end_of_its_active_bearer` and
  `a_cheaper_bearer_that_comes_up_does_not_overtake_the_slow_one` (end to end, over
  two bearers of the memory link, with the runtime);
  `a_builder_takes_a_quic_bearer_beside_another_and_gives_its_address`.
- messaging-wire `tests/codec.rs`: `hello_matches_the_adr_layout`,
  `a_hello_is_eleven_bytes_and_names_no_node`,
  `handoff_and_takeover_match_the_adr_layout`,
  `a_version_6_frame_is_rejected_the_hello_that_gave_no_link_number_included`.

Stage 3, by tests:

- messaging-wire `tests/codec.rs`: `lsa_matches_the_adr_layout` and
  `lsa_signing_bytes_match_the_adr` (the layout above, a neighbour of cost 1 and one
  of 0x4000), `a_neighbour_of_cost_zero_is_rejected`,
  `an_lsa_giving_each_neighbour_another_number_of_costs_is_rejected`,
  `neighbor_list_is_sorted_and_deduplicated_keeping_the_least_cost`,
  `largest_lsa_fits_in_a_frame_and_round_trips` (8412 bytes), and
  `a_version_7_frame_is_rejected_the_lsa_whose_neighbours_had_no_cost_included`.
  messaging-identity `tests/identity.rs`:
  `a_changed_cost_of_a_neighbour_is_rejected` (the signature covers costs).
- model: the examples of `Cost` and `PathCost` (the scale, no zero cost);
  messaging-proto `tests/routes.rs`: `a_path_cost_sums_without_overflow`.
- Routes, messaging-proto `tests/routes.rs`:
  `the_cheaper_longer_path_is_taken_over_the_dearer_shorter_one_and_left_when_it_breaks`,
  `of_the_two_costs_the_ends_of_an_edge_give_the_greater_is_weighed`,
  `of_paths_of_equal_cost_the_one_whose_first_hop_has_the_lowest_id_is_taken`
  (whatever the hops and the order the LSAs came in), and over random graphs
  `routes_are_paths_of_least_cost_and_ties_go_to_the_lowest_first_hop` (against a
  search of the test's own) and
  `with_every_edge_of_one_cost_routes_are_the_breadth_first_ones`.
- The tree, messaging-proto `tests/tree.rs`:
  `a_subscriber_behind_a_dear_link_is_reached_over_the_cheaper_longer_path`,
  `the_tree_weighs_an_edge_by_the_greater_of_its_two_costs`,
  `a_parent_is_shared_with_a_cheaper_tier_that_needs_it`; over random graphs of
  mixed costs
  `the_tree_reaches_every_subscriber_over_a_path_of_least_cost_and_every_leaf_subscribes`
  and `nodes_forward_a_publish_along_exactly_the_tree_they_all_compute_under_mixed_costs`;
  and `with_every_edge_of_one_cost_the_tree_is_the_hop_tree_of_adr_0013`, against
  ADR 0013's algorithm kept in the test. ADR 0013's own tests pass unchanged.
- Origination, messaging-proto `tests/adjacency.rs`:
  `when_the_active_link_ends_and_the_next_costs_more_each_end_originates_an_lsa_of_that_cost`
  (L13 reworded, the other half),
  `only_a_link_that_changes_the_adjacencys_cost_originates_an_lsa`,
  `changes_of_cost_within_the_holddown_are_coalesced_into_one_origination`.
- messaging-sim `tests/costs.rs`, on a ring with chords whose ends draw their costs,
  before and after the cheapest link is cut, every node routing over a path of
  least cost, computing the same tree, each tree link on a path of least cost, a
  publish crossing exactly the tree and delivered once at each subscriber:
  `on_twelve_nodes_of_mixed_costs_routes_and_trees_follow_the_least_cost` (20 seeds)
  and `hundred_nodes_of_mixed_costs_route_and_publish_by_least_cost_0` to `_3`
  (20 seeds); `hundred_nodes_split_by_a_slow_bridge_send_every_lsa_across_it`.
  `tests/scenarios.rs`:
  `the_ttl_must_cover_the_hops_of_the_least_cost_path_not_the_shortest`. Every
  simulation's `check_routes` checks least cost.
- messaging-node `tests/bearers.rs`, end to end over two bearers of the memory link:
  `a_triangle_routes_over_the_cheap_two_hop_path_and_takes_the_dear_link_when_it_is_cut`
  and `a_peer_whose_cheap_link_ends_lists_the_dearer_cost_and_the_others_reroute`
  (with `Builder::cost`).
- meshd: `a_status_carries_every_list_and_count_under_its_own_name` and the example
  of `status::render` (the costs in the status).

What holds today and has to keep holding:

- R-011: messaging-proto stays sans-IO; the adjacency, the choice of the active
  link and the cost are inputs and outputs.
- R-012: only messaging-node depends on a concrete link; `Bearer` belongs to the
  contract, messaging-link.
- R-014 and R-017 (`xtask arch-check`, harness/arch.toml), unchanged.

Each stage is done when tests show its part, and names them here before this ADR is
accepted: for stage 1, a node with two bearers linking over both; for stage 2, the
reworded L13 and L14, one LSDB exchange per adjacency, and a queue that outlives
its link, in the in-process run of ADR 0023; for stage 3, the same routes and the
same tree at every node by cost, in messaging-sim and in the 100-node simulations.
