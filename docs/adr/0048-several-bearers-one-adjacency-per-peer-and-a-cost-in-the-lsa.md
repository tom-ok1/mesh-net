# 0048: A node has several bearers, a peer is one adjacency, and an LSA carries a cost

Status: proposed; stage 1 is built (see Built), stages 2 and 3 are not. Amends ADR 0002 and ADR 0015 (what a node is
composed of), ADR 0003 and ADR 0005 (which of the links to one peer carries the
traffic, what an LSA holds and how a route is chosen), ADR 0007 (one link per peer),
ADR 0013 (what the delivery tree is built by), ADR 0019 (L13 and L14 reworded),
ADR 0026 (where the schedule lives) and ADR 0044 (the frame version). Three points
are the owner's to decide and are written below as recommended, not as decided: one
cost per adjacency, a cost the bearer declares, and the order of the first two
stages. They are marked "Recommended".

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
- One link at a time carries an adjacency's traffic. Order is still a link's own
  (L11), so nothing has to be put back in order across links.

Discovery follows:

- `Discovery` counts links and decides to dial per (peer, segment). A segment is
  (bearer, interface).
- The neighbour limit still counts peers. A peer has at most a set number of links,
  2 by default: the best, and one on another bearer.

The wire does not change in this stage. Two promises of ADR 0019 are reworded:

- **L13**: of the links to one peer, the two-way one with the least (cost,
  `LinkId`) carries the traffic. When it ends, the next takes over, what waited for
  the peer is still sent, and no LSA is originated unless the adjacency's cost
  changed.
- **L14**: discovery holds one link per peer and segment, at most the set number
  per peer, and never dials a peer that has a static link.

### 3. An LSA carries a cost

- A neighbour in an LSA is `(NodeId, Cost)`. The frame version goes up from 6, and
  so does the version in the tag an LSA signs.
- An adjacency's cost is the least cost of its links. Of the costs its two ends
  give, the greater is used, so the graph stays undirected.
- Routes are the least-cost paths (Dijkstra), and the delivery tree is built by
  cost. Every node still computes the same tree from the same LSDB, origin and
  topic (ADR 0013); ties are broken by `NodeId` as today.
- **Recommended: one cost per adjacency.** Two, one per kind of traffic, would let
  a slow radio carry requests and no publishes, at the price of two route
  computations. The encoding leaves room to add a second.
- **Recommended: the bearer declares its cost**, a coarse step by the order of
  magnitude of its nominal rate. A cost then changes only when the links of an
  adjacency change, which the existing hold-down of 1 s (`lsa_holddown_ms`) already
  covers. A measured cost (ETX, round-trip time) needs hysteresis against flapping
  and comes later.

Every node of a mesh takes this stage at once: a frame of another version is not
decoded.

### Order

**Recommended: stage 1 first** if QUIC and a radio are to run together soon; stage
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
- **One keep-alive for all the links of a peer**, as Zenoh has. A link that died
  would not be noticed while another lives.
- **QUIC multipath in place of the adjacency.** quinn had none when this was
  written, and a bearer that is not IP needs the adjacency anyway.
- **Distance-vector routing, or Reticulum's single path with hops that are not
  authenticated.** The delivery tree needs the LSDB every node shares, and trust
  rests on authenticated links. Reticulum's author lists multipath as future work
  (markqvist/Reticulum discussion 659).

### Not decided here

- The width of `Cost` on the wire and the scale of its steps.
- How meshd's configuration file names bearers (ADR 0045). meshd keeps its one
  QUIC bearer.
- A budget for control traffic on a slow bearer (see Consequences).
- Whether the end that accepts a QUIC link can tell which interface it came in on.
  Until it can, that end cannot name the segment of a link it accepted, and the
  limit per (peer, segment) can only be kept by the end that dials.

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

## Consequences

- A peer reached by two bearers stays a neighbour while either works, and what was
  waiting for it when the better one ends is sent on the other. What ADR 0026
  counts as unsent when a link ends is then counted when the last link of an
  adjacency ends, not at each. L6 of ADR 0019 ends a link whose waiting bytes pass
  their limit; with the queue at the adjacency, which link that ends has to be said
  in stage 2.
- A node keeps up to twice as many links as neighbours. A standby link costs its
  Hellos.
- `tree.rs` is built in tiers of hop distance. Building it by cost is the largest
  change here, and the properties ADR 0013 tests (the same tree at every node,
  every leaf a subscriber) have to be shown again.
- A route may have more hops than the shortest. `default_ttl` and the check that
  ties `lsa_refresh_ms`, `default_ttl` and `hop_decrement_ms` to `lsa_lifetime_ms`
  still count hops; a mesh whose cheap paths are long needs them looked at.
- Stage 3 changes behaviour that depends on the size of the mesh, so it needs the
  100-node simulations (`cargo xtask ci`, ADR 0025).
- **A slow bearer that is the only bridge between two parts of a mesh carries
  every LSA.** An estimate from the figures of earlier ADRs, not a measurement: 100
  nodes, about 440 bytes per LSA, refreshed every 30 s, is about 12 kbit/s, more
  than a 9 600 bit/s link has. A cost keeps traffic off the radio while a better
  path exists; it does nothing when the radio is the only path. That case needs a
  budget of its own and is not solved here.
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
