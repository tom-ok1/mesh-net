# 0046: A node holds links of several kinds at once, and routes by their cost

Status: proposed, a draft for the owner; nothing is built. Amends ADR 0002 (what a
link reports with its peer), ADR 0003 (routing by hop count; the kinds of frame;
"a lost parallel link changes the next hop without changing any LSA"),
ADR 0007 (one link per peer; `Interface` and `SegmentId`; a limit per bearer),
ADR 0008 and ADR 0009 (one transport a node), ADR 0013 (the levels of the delivery
tree; decides its "Link costs other than hops"), ADR 0019 (L13, L14 and N1 reworded,
six new rows, and "Links over two bearers at once [...] are not part of this
decision"), ADR 0023 (a profile is the condition of every link) and ADR 0044 (the
LSA's layout, size and signing tag; the frame version becomes 7). ADR 0042's Hello
is left as it is.

## Context

A node on DDIL links seldom has one way out. A vehicle has an Ethernet radio of
megabits and short range, a narrowband radio of 9 600 bit/s and long range, perhaps
a SATCOM modem. The mesh uses one of them well and cannot weigh two.

**Read from the code** on 2026-12-01:

- Routes are shortest paths in hops. `spf::first_hops` is a breadth-first search over
  the edges two LSAs both list, and `DeliveryTree::compute` puts every node at its
  level, its distance in hops from the origin. The LSA carries origin, seq, run,
  neighbours and subscriptions, each node as the two bytes of its number (signing
  tag `mesh-lsa-v4` and the mesh id, frame version 6; ADR 0044), and no cost. A
  link of 9 600 bit/s and one of a gigabit are the same edge.
- A Hello is one byte, whether its sender heard its peer on the link. It names no
  node and says nothing of the link (ADR 0042), and no other frame is about a link.
- Of several links to one peer the lowest `LinkId` with an up adjacency carries
  every Data frame and every publish (`recompute_routes`, `forward_publish`; L13).
  A `LinkId` is the runtime's counter, so the lowest is the link that came up
  first: "chosen by age, not by quality" (ADR 0019, Consequences). LSAs are not
  held to that: `flood` sends each on every two-way link, parallel ones included,
  and a link that becomes two-way is sent the whole LSDB.
- Discovery makes one link a peer (L14): `may_dial` refuses a peer that has a link, a
  dial in flight or a static link, whatever segments it was heard on. Parallel links
  arise only from a static dial beside an accepted or discovered link.
  `Discovery::link_up` admits them and counts the peer once.
- One node has one transport. `LinkRuntime<T: Transport, B: Beacon<Addr = T::Addr>>`
  holds one transport, one beacon and one address type. messaging-node's `start`
  gives it QUIC and `start_with` an embedder's `RawTransport` inside `Secured`;
  both end in the private `compose`.
- An embedder cannot put QUIC and its radio in one node, even with a transport of
  its own that combines them. `start_with` takes a `RawTransport` and runs the
  mesh's TLS over it (ALPN `mesh-raw/1`); QUIC is a `Transport`, already
  authenticated, and messaging-node does not hand `QuinnTransport` out. A composite
  written outside can join several raw transports and nothing else. Joining QUIC
  means leaving messaging-node and assembling `Node`, `Discovery` and `LinkRuntime`
  again, the copy that drifts of ADR 0008.
- The contract has no word for what a link is like. A QUIC link follows the round
  trip of its path (ADR 0039, `QueueDelay`) and keeps it to itself; it is
  "configured with no rate" and measures none. A raw link knows nothing.
- There is no multipath, no choice of link by class of traffic and no NAT traversal
  (ADR 0003 excludes them, docs/roadmap.md repeats it).

Three ADRs left this open: ADR 0013 ("Link costs other than hops"), ADR 0019
("Links over two bearers at once, chosen by quality [...] needs link costs") and
ADR 0026 ("A second radio or frequency for control is another matter and needs link
costs"). ADR 0041 leaves "a link other than QUIC on slow radios" to the product;
such a link is only worth having if a node can hold it beside QUIC. ADR 0044 made a
node two bytes in an LSA, so a cost beside each neighbour now doubles what a
neighbour takes, four bytes where the neighbour alone took 32.

ADR 0019's reading of Lattice says nothing of several links or of costs, and
nothing more was read for this ADR.

### What other systems do (informative)

| System | What a cost is | Where it comes from | How it stays still |
|--------|----------------|---------------------|--------------------|
| OSPF (RFC 2328) | A 16-bit output cost per interface, summed along the path; each router states the cost of its own side, so the two directions may differ | Configured; by convention 10^8 over the interface speed (RFC 1850) | It never moves by itself. Where delay is measured and advertised (RFC 7471) it is averaged and sent only past a threshold |
| Babel (RFC 8966) | A cost per neighbour, added to the metric a route was announced with | The receiver computes it: k-out-of-j on wired links, ETX from lost Hellos on wireless (Appendix A.2); delay from timestamps in RFC 9616 | Hysteresis in route selection (Appendix A.3): a route is left only for one that has been better for a while |
| OLSRv2 (RFC 7181, RFC 7779) | A directional metric per link, 12 bits on the wire, summed; the receiver of a link owns its value. RFC 7779 makes it airtime: loss times the time a frame takes at the link's rate | Measured from sequence numbers of received packets, and the rate where the driver tells it | Loss is averaged over a window of packets |
| batman-adv (B.A.T.M.A.N. V) | Throughput; a path is worth its slowest link less a penalty per hop, halved when a frame leaves on the half-duplex interface it came in on | The Wi-Fi driver's expected throughput, the Ethernet speed, or a figure the operator sets per interface | Throughput is sampled and averaged, and the operator's figure overrides both |
| ARPANET (Khanna and Zinky, 1989) | Measured delay of each link, queue included | Measured | It did not: traffic moved to the idle path, which then was the loaded one. The revised metric bounds how far and how fast a cost may move |

What recurs: a cost is a small integer per direction, summed; a configured cost is
the stable default and measurement is added with averaging and a threshold; a cost
that follows the load oscillates. Two of them state the cost of a slow link as the
time a frame takes to cross it, which is the figure that separates this mesh's
links: 1 s for 1 200 bytes at 9 600 bit/s, under a millisecond on Ethernet.

## Decision

A **bearer** is one transport of a node with its beacon: QUIC over IP, a radio, a
serial line, a modem. A node holds any number, a link runs over one, and every link
has a **cost**. Routes and delivery trees take the least cost; of the links to one
peer the cheapest carries. A cost is declared, not measured.

### A node holds several bearers (messaging-link, messaging-node)

- messaging-link gains `BearerId` (a `u8`), `Either<L, R>` and `Both<A, B>`.
  `Both` of two transports is a `Transport`: its address is `Either<A::Addr,
  B::Addr>`, `connect` goes to the side the address names, `accept` returns
  whichever side has a link first. `Both` of two beacons is a `Beacon` in the same
  way. A bearer's id is its position: `Both<A, B>` keeps the ids of `A` and shifts
  those of `B` by the number of bearers in `A`. Three bearers are `Both<A, Both<B,
  C>>`.
- `Link` gains the bearer it runs over and its declared cost, beside `peer`.
  `Interface` gains its bearer, so two beacons may use the same index;
  messaging-proto's `SegmentId` widens to hold both and stays opaque.
- The contract gains one sentence, which `Secured` already relies on for a raw
  transport: an `accept` whose future is dropped loses no link. `QuinnTransport` and
  `Secured` keep their handshakes in themselves and hold it.
- messaging-runtime does not change shape. It is still generic over one `T:
  Transport` and one beacon and names no link (R-012); it reads the bearer and the
  cost off each `Link` and hands them to `Node::link_up` and `Discovery::link_up`.
  `LinkId` stays the runtime's counter.
- messaging-node gains a builder, and stays the only crate that names QUIC:

      messaging_node::builder(seed, mesh, issuer, members)
          .quic(QuicBearer { listen, dial, discovery, send_window, cost, interface_cost })
          .raw(radio, radio_beacon, RawBearer { dial, cost, max_links })
          .raw(modem, NoBeacon::default(), RawBearer { .. })
          .start()

  Each call wraps what is there in one more `Both`; `raw` puts the transport in
  `Secured` as `start_with` does, so an embedder still handles no key. `start`,
  `start_with` and `start_with_static` keep their signatures and become the builder
  with one bearer. The result is the `Box<dyn Messaging>` of today, so
  coordination-node's `start_on` and everything above it do not change.

Refused:

- **A list of boxed transports in the runtime.** `Transport` returns `impl Future`
  and has three associated types, so it is not object safe; a second, boxed contract
  beside it would be what messaging-runtime drives and what nothing else checks.
- **The composite left to the embedder.** It cannot include QUIC (Context), and
  each embedder would write the same enum of addresses and halves.
- **One node per bearer, joined inside the host.** Two `NodeId`s for one vehicle,
  each a number and a record its issuer has to give (ADR 0044); every entity and
  task above would have to know that they are one.

### What a cost is (messaging-link, messaging-proto)

- A cost is the time in milliseconds a frame of 1 200 bytes takes to cross an idle
  link, and a floor for the hop:

      cost = 10 + one-way delay in ms + 9 600 000 / rate in bit/s (rounded up)

  at least 1, at most 65 535, a `NonZeroU16` in a type `LinkCost`. A bearer with no
  rate stated costs 10 and its delay. The floor makes hops count among fast links,
  so a mesh of one kind of link routes as it does today.

  | Link | Cost |
  |------|------|
  | QUIC on a LAN, nothing stated | 10 |
  | 1 Mbit/s, 5 ms | 25 |
  | 64 000 bit/s | 160 |
  | SATCOM, 512 kbit/s, 300 ms | 329 |
  | 9 600 bit/s | 1 010 |
  | 2 400 bit/s | 4 010 |

- It is declared where the bearer is configured: a rate and a delay, or the cost
  outright. The QUIC bearer may state one per interface name, which a discovered
  link and a link accepted from a link-local address take from their scope, and one
  per static dial; any other link takes the bearer's.
- The two ends agree. Each tells the other its declared cost of the link once,
  when the link comes up (below), and the cost of the link is the larger of the
  two. An end that cannot tell which interface a link came in on, or was not told
  the radio is slow, then learns it from the other, and a peer can make a link
  dearer and never cheaper.
- A cost is not in a member record (ADR 0044). A record is about a node, is the
  issuer's and changes only by a new revision given to every node; a cost is about
  one link and is known where the bearer is configured.
- Nothing is measured. A measured cost needs a rate, which no link has; the delay
  QUIC does have is that of a path with its queue. It also has to be shown not to
  flood: at 9 600 bit/s an LSA of ten neighbours is 0.13 s of air on every thin
  link of the mesh. When it comes, it comes through the same door (the link states
  its cost) and under the rules of Not decided here.

Refused: **hops weighted by a class** (fast, slow, very slow). It is this with
three values, and the operator still has to say which link is which. **Throughput
with the path worth its slowest link** (batman-adv). It is not additive, so the
levels of the delivery tree and the proof that forwarding does not loop would both
need another rule.

### How a cost travels (messaging-wire)

The frame version becomes 7. A version 6 frame is rejected, Hellos and
announcements included, so old and new nodes do not link (as at 5 and 6, ADR 0042
and ADR 0044).

    Cost  = cost:u16                                          (kind 7)
    Lsa   = lifetime_ms:u32 origin:u16 seq:u64 run:u64
            count:u16 (neighbor:u16 cost:u16)*count
            patterns:u8 (kind:u8 len:u8 bytes)*patterns signature:[u8;64]

- `Cost` is a new frame, four bytes with its header and 30 on a link. A node sends
  it once on every link, ahead of its first Hello, and a link keeps its order
  (L11), so both costs are held before the adjacency is two-way. A Hello on a link
  whose peer stated no cost is dropped; a second `Cost` on a link is ignored. It is
  not signed: like a Hello it is its link's authenticated peer's.
- The Hello keeps the three bytes of ADR 0042. A cost in it would be two bytes a
  second on every link for a figure that does not change while the link lives, on
  the frame ADR 0042 cut to what does change: 29 bytes on a link would be 31.
- `cost` in an LSA is what the origin pays to send to that neighbour. It is inside
  the signature; the signing tag becomes `mesh-lsa-v5`, followed by the mesh id as
  before. A cost of 0 is rejected at decoding, in both frames, and the type cannot
  hold one. Neighbours stay strictly ascending.
- An LSA grows by two bytes a neighbour, from 91 + 2n to 91 + 4n before its
  patterns: 111 to 131 bytes with ten. The largest grows from 6 363 to 8 411,
  far below `MAX_FRAME_LEN`.
- The layout is directional, as OSPF's is, though the rule of the larger makes
  declared costs equal at both ends: a cost that differs by direction later needs
  no new frame. The golden vector of the LSA changes with this section, `Cost`
  gets one, and the Hello's changes in its version byte alone.

### Routes and the delivery tree (messaging-proto; amends ADR 0003 and ADR 0013)

- The graph is as before: an edge joins two nodes whose LSAs list each other. The
  edge from u to v costs what u's LSA states for v.
- `first_hops` becomes Dijkstra's algorithm. A route is a path of least total cost;
  among equals the one of fewer hops, then the lowest `NodeId` of the first hop,
  which is the lowest number (ADR 0044).
  Every cost is positive, so each hop is strictly nearer the destination and
  forwarding cannot loop once the LSDBs agree.
- The delivery tree keeps the rules of ADR 0013 with distance in place of level.
  A node's distance is its least cost from the origin; its candidates are the
  neighbours on a least-cost path to it; nodes at one distance are handled together,
  from the farthest, by rules 1 and 2 unchanged. With equal costs the distances are
  the levels and the tree is the tree of today.
- A node sends to a neighbour on the link that carries (below), a relayed publish
  to a child of the tree included.

### Links to one peer (amends ADR 0003 and ADR 0019, L13)

- Of the links to one peer with an up adjacency, the cheapest carries, the lowest
  `LinkId` among equals. The node advertises that link's cost for the peer. Both
  ends hold one cost for each link, so they choose alike but among equals, where
  each has its own `LinkId`s, as today.
- Falling back is immediate, moving up waits. When the link that carries ends, the
  next cheapest carries at once. A cheaper link takes over only when its adjacency
  has been up for `link_settle_ms` (10 s, in `Config`). A peer's only link carries
  at once.
- An LSA is originated when the cost advertised for a neighbour changes, under the
  hold-down like any other. A fat link that flaps faster than the settle time costs
  one LSA in all, and a slower one two for each time it comes and goes.
- Every link still has its own Hellos and adjacency, and LSAs still go out on every
  up adjacency. Nothing is delivered twice (L12).

Refused: **taking a cheaper link at once**. A fat link at the edge of range would
move the cost with every contact, and each move is an LSA every node of the mesh
has to carry.

### Discovery holds one link per peer and kind (amends ADR 0007 and ADR 0019, L14)

- Two links are of one kind when they run over the same bearer at the same declared
  cost. `segment_up` states the kind of its segment. Discovery dials a peer once
  per kind it is heard on; who dials, the backoff and the dials in flight are kept
  per peer and kind. Two interfaces of one kind still give one link.
- A peer with a static link on a bearer is not dialed by discovery on that bearer,
  and is on the others.
- `max_neighbors` counts peers, as today: a second link to a peer takes no slot.
- A bearer may state `max_links`, below `max_neighbors`: the peers it may bring.
  First come, first served, refused and counted as at the node's limit. Without it
  a radio that hears thirty nodes fills the ten slots before the LAN is heard.

### Choosing neighbours is left

N7 stays not promised. Choosing means ending a link the node holds for a better
one, which ADR 0007 removed (`DiscoveryOutput::Close`) and whose test is the
100-node simulations. This ADR gives that work what it lacked: every node now sees
the cost of every link in the LSDB. `max_links` is a bound, not a choice, and
first come, first served as `max_neighbors` is: where the numbers follow the order
nodes start in, it can split a full segment into cliques as ADR 0044 found.

### What stays out, and why

- **Multipath and load sharing.** MPTCP (RFC 8684) and the multipath extension of
  QUIC (draft-ietf-quic-multipath) spread one connection over several paths; they
  can because one end-to-end sequence space puts the bytes back in order. Here each
  link is its own session with its own order (L11), and what crosses two arrives
  out of order, which a channel answers by dropping the older (N16). The gain would
  be the sum of the rates, and beside a megabit a link of 9 600 bit/s adds a
  hundredth. What several links give is that one may fail, and that is taken. One
  next hop a destination; equal-cost paths are not shared either.
- **A link chosen by the class of traffic** (control on the thin robust link, bulk
  on the fat one). Between two neighbours it needs the schedule of ADR 0026 kept
  per peer and class, not per link, and nothing else of the lanes but the sentence
  that already holds: nothing orders two classes against each other. End to end it
  needs a cost per class in the LSA and a route per class, as multi-topology OSPF
  has (RFC 4915). It is the step after this one. The LSA's entry is two bytes a
  neighbour and a class would add two more, with another frame version.
- **NAT traversal and relays.** Tailscale's DERP relays packets addressed by public
  key for peers that cannot reach each other, until hole punching finds a direct
  path. Every node of this mesh already relays for the nodes it links: a node
  behind a NAT dials out to one that can be reached and is routed through it, and
  the cost says what that path is worth. Hole punching is not planned.
- **Store and forward across a partition** (Bundle Protocol, RFC 9171). A request
  waits at its origin for a route until its deadline (N9), a relay holds nothing
  beyond its schedule, and a publish with no path is lost (D5). Several bearers
  make partitions rarer, not survivable.

### Rows of ADR 0019

| ID | Promise | Kind | |
|----|---------|------|-|
| L13 | Of the links to one peer, the cheapest with an up adjacency carries the traffic, the lowest `LinkId` among equals. When it ends the next takes over at once; a cheaper one takes over once it has been up for the settle time (10 s). An LSA is originated only when the cost to the peer changes | recovers | reworded |
| L14 | Discovery holds one link per peer and kind, a kind being a bearer at a declared cost, whatever the number of shared interfaces of that kind, and never dials a peer over a bearer on which it has a static link | always | reworded |
| N1 | Nodes joined by links see each other as reachable and route along a path of least cost; where every link costs the same, a shortest in hops | recovers | reworded |
| L20 | A node holds links over every bearer it was started with. A bearer that fails, or on which nobody is heard, leaves the links of the others up | always | new |
| L21 | The two ends of a link hold one cost for it from before its adjacency is two-way, the larger of the two declared | always | new |
| L22 | While one link to a neighbour stays up, the loss of another to it makes no node unreachable and loses only what waited in the link that ended, which is counted (N5) | always | new |
| N21 | A neighbour whose links come and go changes the cost a node advertises for it at most twice per settle time | bound | new |
| N22 | That the path of least cost is the fastest for a given message. A cost is declared, for 1 200 bytes on an idle link; load, size and what a radio does today are not in it | not promised | new |
| N23 | That two links to one peer carry more than the cheaper one alone | not promised | new |

The numbers are free: L19 (ADR 0026) and N20 (ADR 0030) are the last taken, and
ADR 0042 to ADR 0045 add no row. L9 and N7 keep their words; L9 now holds for each
bearer by itself. N3 is unchanged
and bounds the LSAs of N21. ADR 0019's "Links over two bearers at once, chosen by
quality, are not part of this decision" and its consequence "Two links to one peer
still carry on one, chosen by age, not by quality" are replaced: by cost, and still
on one. ADR 0003's "a lost parallel link changes the next hop without changing any
LSA" is limited to links of equal cost. ADR 0013's "A node's level is its distance
in hops from the origin" is replaced by the distance above.

### Verification

- **messaging-wire.** Golden vectors of version 7, `Cost` among them; a cost of 0,
  a version 6 frame and a version 6 announcement are rejected; the signing bytes of
  an LSA are the tag, the mesh and the body with its costs; the round-trip and
  mutation properties.
- **messaging-proto.** Hand-fed LSDBs: least cost beats fewer hops, and the
  tie-breaks. Two properties over random graphs: with equal costs `first_hops` and
  the tree equal what the code of today gives, kept in the tests as the oracle;
  with random costs every node computes the same tree and every subscriber is at
  its least cost. The larger of two stated costs, and no adjacency without one;
  the link that carries, the settle time and the
  LSAs they cost; discovery per peer and kind, and `max_links`.
- **messaging-sim** gives a link and a medium a cost, and `check_routes` checks
  least cost. Scenarios, each over 20 seeds: a fast and a slow link to one peer (the
  fast carries; cut, the slow carries and nothing is unreachable; back, the fast
  after the settle time); a fast path of four hops against a slow link between its
  ends; a fat link that flaps every 2 s and every 20 s, with the originations of
  the whole mesh inside N21. The layouts of `layouts.rs` draw costs at random.
- **The 100-node simulations** (`cargo xtask ci`; ADR 0025): a switched fast medium
  and a radio medium of 9 600 bit/s over the same hundred nodes. Converged,
  loop-free routes of least cost; `check_links_maximal` per kind; the fast medium
  taken away and brought back, with the LSAs counted. Routing by cost and discovery
  per kind both depend on the size of the mesh.
- **The in-process run** (ADR 0023). A scenario's link names its bearer, and a
  profile gives each bearer its condition; the player gives each node a radio on
  two `Air`s joined by `Both`. New profiles on the five nodes in a line:
  `dual-9k6` (each pair has a clear link and one of 9 600 bit/s; the nominal load
  must meet the bounds of `clear` and drop no publish), `dual-fat-denied` (the
  clear bearer away for 120 s and back; the rows of `limited-9k6` while it is
  away, no node reported unreachable, L22) and `dual-fat-intermittent` (the clear
  bearer in range 5 s in every 30 s; N21 and L5). One new topology, `shortcut`: the
  line on clear links and a link of 9 600 bit/s between its ends, on which E5 has to
  meet the bound of `clear`. Each is a block of `harness/ddil-expectations.txt`.
  The checkers still read only what an application saw: the bounds, the notices of
  N14 and the counters.
- **The netns run** plays `dual-9k6`: two veth pairs between neighbouring
  namespaces, one of them shaped, the QUIC bearer with a cost per interface, and
  discovery makes both links. V2 compares it with the in-process verdict.
- **messaging-node** `tests/two_bearers.rs`: QUIC on loopback and the in-memory
  radio in one node, written against the re-exports alone, as `custom_link.rs` is.

### Not decided here

- **A measured cost.** The owner decided on 2026-12-01 that the declared cost is
  where this starts and not where it should stay: a cost somebody has to configure
  is wrong on a path nobody configured and on one that changed. It is kept as open
  work in docs/roadmap.md, Next, and needs its own ADR. What it must keep: it follows the least round trip of a
  link, never the present one; it moves in steps of a factor of two and only after
  the new value held for a minute; N21 bounds it as it bounds a declared one. A
  rate needs a measure no link has.
- LSAs on a link that does not carry. They go out on every up adjacency, the thin
  parallel one included. Sending them on the carrying link alone needs a rule for
  what the other missed when it takes over.
- How meshd is told costs and interfaces, and whether `Status` lists links with
  their bearer and cost. ADR 0045 gave meshd its file and `GetStatus`, and left out
  both the interfaces discovery uses and what a link is doing. The `link` span
  gains bearer and cost (ADR 0024).
- A session other than TLS over a raw channel for a radio that loses messages
  (ADR 0009, Consequences), and the link of ADR 0041.
- Choosing neighbours, a cost per class, and the rest of What stays out.

### Questions for the owner

1. Answered on 2026-12-01: declared cost first, and the measured one is open work
   (Not decided here, docs/roadmap.md).
2. All nodes of a mesh change together at frame version 7, as at 5 and 6. Does any
   deployment need a version 6 node to stay linked?
3. Is the cost a time (1 200 bytes, a floor of 10), or a plain number the operator
   sets as in OSPF, with the formula only a helper?
4. Both ends take the larger declared cost. Or each its own, so that an operator
   can make one direction dearer on purpose?
5. The ends tell each other a cost once, in a frame of its own, since ADR 0042
   took out of the Hello all that does not change. Or two bytes in every Hello (31
   on a link for 29) and no new kind of frame?
6. One link per peer and kind: should two radios of the same rate both be held to
   one peer, as a spare that is already up?
7. `max_links` here, or with choosing neighbours?
8. Is 10 s the settle time, given that V1 asks a contact of 5 s to be enough? A
   peer's only link carries at once, so V1 itself does not wait for it.
9. meshd reaches several interfaces over QUIC and no embedder's link. Is a cost per
   interface in its file (ADR 0045) part of this work?
10. A member record (ADR 0044) says nothing of links. Should the issuer be able to
    state in it what a node may declare, its bearers or a least cost, so that one
    place says which radio is slow? It is left out here, and a record would need a
    version 2.

### Order of work

A failing test comes before each change. Each step leaves `cargo xtask check`
passing.

1. messaging-wire: version 7, the `Cost` frame and the cost in the LSA, the tag,
   the golden vectors. messaging-proto writes 10 everywhere and reads none: no
   route changes.
2. messaging-proto: `link_up` takes a cost, the larger of the two, the link that
   carries and the settle time, Dijkstra, the tree by distance, with the two properties.
   messaging-sim: costs, the scenarios. The runtime passes 10. Needs `cargo xtask
   ci`.
3. messaging-link: `BearerId`, the bearer and cost of a `Link`, `Either`, `Both`,
   the bearer of an `Interface`. messaging-runtime passes them on. Still one bearer
   a node.
4. messaging-proto: discovery per peer and kind, `max_links`; the media of
   messaging-sim get a kind. Needs `cargo xtask ci`.
5. messaging-node: the builder, the cost per interface of the QUIC bearer,
   `two_bearers.rs`; `start` and `start_with` over it.
6. The two runs: bearers in a scenario, the profiles, the topology, the netns
   pairs, the expectations.
7. docs/architecture.md, docs/roadmap.md and AGENTS.md follow; drone-mesh pins the
   revision and moves its radio to the builder.

## Consequences

- An embedder runs QUIC and its radio in one node, with one `NodeId`, and nothing
  above messaging-node changes.
- A mesh of one kind of link routes and delivers as today: every cost is 10. A
  mesh that states costs sends a small request the long way round a thin link,
  which hop count never did; `default_ttl` (64) still bounds the hops.
- A cost is what the operator said. A radio that is slower today than its
  configuration is routed over as if it were not (N22), and a wrong figure at one
  end is corrected only upward by the other.
- Request and response still may take different paths, and with costs that differ
  by direction they would more often.
- When the fat link of a pair ends, what waited in it is lost and counted, and the
  thin link takes a load it may not carry: the schedule of ADR 0026 then decides
  what is sent, and D7 begins earlier.
- A thin link that never carries still costs its Hellos and every LSA of the mesh.
  By arithmetic, not measured: a hundred nodes of ten neighbours refresh, every
  30 s, LSAs of 131 bytes, 157 on a link: 523 bytes a second, 44% of the 1 200 a
  link of 9 600 bit/s carries, and 457 before this ADR. With the 32-byte ids of
  before ADR 0044 it was above the link; now it fits at this size, passes the link
  near 230 nodes, and is already above the 300 bytes a second of 2 400 bit/s. A
  thin bearer in a larger mesh, or a thinner one, needs the rule left open above.
- A node holds up to one link per peer and kind, so at most `max_neighbors` times
  the kinds it has; its LSA still lists a peer once.
- `Both` nests one type per bearer. The type of a node with three is long and never
  written by the embedder, which sees a `Box<dyn Messaging>`.
- All nodes of a mesh change together: the frame version moves to 7.
- `LinkConfig::link_send_window` is read by no raw link today; the builder leaves
  it to the QUIC bearer.

## Enforced by

Proposed; nothing is enforced until it is built. When it is:

- R-012 and R-013 as they stand: messaging-link keeps no workspace dependency and
  names no transport, `Both` and `Either` included; messaging-runtime names no
  concrete link; messaging-node alone names QUIC. No entry of `harness/arch.toml`
  changes.
- Types: `LinkCost` cannot be 0, a `Link` cannot be made without its bearer and
  cost, and an address of one bearer cannot be dialed on another (`Either`).
- The tests and scenarios of Verification, the 100-node simulations in
  `cargo xtask ci`, and the lines of `harness/ddil-expectations.txt` for the new
  profiles in both runs.
- N22 and N23 are not promised and never asserted. That a declared cost is true of
  the radio is the operator's, and nothing checks it.

## Done when

1. The oracle properties hold: with equal costs, routes and trees are those of
   frame version 6.
2. messaging-sim shows the three scenarios over 20 seeds, and `cargo xtask ci` the
   hundred nodes on two media.
3. `two_bearers.rs` passes: one node, QUIC and a radio, the cheaper carrying.
4. `cargo xtask ddil` gives the expectations of `dual-9k6`, `dual-fat-denied`,
   `dual-fat-intermittent` and `shortcut`, and `cargo xtask ddil-netns` those of
   `dual-9k6`, with V2 agreeing.
