# 0007: Link to the neighbours heard on every interface, up to a limit

Status: accepted

## Context

ADR 0004 lets predefined nodes on one L2 segment find each other and link without
per-node wiring. Three of its assumptions do not hold where the mesh is meant to
run: radios whose neighbours change as nodes move, and hosts with several
interfaces.

- **One interface.** `MulticastBeacon` joins the group only on the interface of the
  `--listen` address, which must be a concrete IPv4 address fixed at start. A node
  with two interfaces discovers on one; an address that changes at run time is
  never announced.
- **Every node sees the same set.** The Chord-style selection (`link_targets`) is
  computed from each node's own view, and only the lower `NodeId` of a chosen pair
  dials. On one switched segment every view converges to the same set. Within radio
  range it does not: hearing is not transitive, and a node that hears many peers
  may not choose a node that hears only it, which then has no link although it is
  in range.
- **Membership is the segment.** A node that leaves range, or an interface that
  goes down, is only noticed through a link failing; nothing tracks which
  interface a peer was heard on.

Relaying between segments already works: link-state routing (ADR 0003) carries
traffic through any node that has links on both sides. What is missing is a node
that discovers on several interfaces at once, and a link rule that does not
assume every node sees the same set.

Decided with the human owner (2026-11-23): a node has at most about ten direct
neighbours and reaches the rest through relays. When more are in range, the first
ones to link win and later ones are refused and logged; no smarter choice is
needed for the MVP. IPv4 discovery and the Chord selection may be removed rather
than kept for compatibility.

The trust model of ADR 0003 is unchanged: only keys on the static trust list may
link. Joining here means a trusted node coming into range, not a new key being
admitted.

## Scope

In:

- Discovery on every chosen interface at once, following interfaces and their
  addresses as they appear, change and disappear while the node runs.
- Linking to trusted nodes heard on any interface, first come first served, up to
  a neighbour limit.
- Leaving and rejoining driven by range and interfaces, and behaviour when a peer is
  heard but cannot be linked, or links and drops repeatedly.

Out (see docs/roadmap.md):

- Admitting keys that are not on the trust list, revocation, gossip membership.
- Choosing which neighbours to keep (by link quality, to keep the graph connected,
  or to replace a worse one). The limit is first come first served.
- Holding back a new adjacency until it proves stable before advertising it.
- Discovery beyond the link (routed multicast, rendezvous). `--dial` stays for that.
- IPv4 discovery.

## Decision

### Which pairs link

- A node links to the trusted nodes it currently knows on any interface and that
  announce addresses, where "knows" is as in ADR 0004: heard within `expiry_ms`, or
  linked. Who dials (the lower `NodeId`), the selection hold before the first dial,
  backoff, early announcement and "linked peers are not forgotten" stay as in
  ADR 0004.
- `link_targets` (the Chord finger rule), `DiscoveryOutput::Close` and the retiring
  state are removed. A link ends only when it fails or its Hellos stop (ADR 0003
  dead interval), which is also what happens when a neighbour moves out of range.
  ADR 0004's "Which pairs link" is superseded, not kept as an option: it is only
  correct when every view is the same, and a second policy doubles what must be
  tested.
- One link per peer, whatever the number of shared interfaces. When it fails, the
  next dial uses the addresses heard most recently, which may be on another
  interface.

### Neighbour limit

- `max_neighbors` (default 10) bounds the number of distinct peers a node has a
  link to. Every link counts, including static `--dial` ones.
- First come first served. A node at the limit does not dial, and refuses an
  inbound link, or a dial of its own that completes after it reached the limit, by
  closing it at once without handing it to the protocol. The runtime reports each
  refusal as a notice (`refused <peer> neighbour-limit` in meshd) and counts it in
  `Status`. A static `--dial` link is never refused by the node that dialed it, so
  the operator can always add one, and a node can therefore exceed the limit by its
  static links. The node dialed may still refuse it: a static link that goes down
  within `stable_link_ms` (runtime, default 10 s) is re-dialed after a doubling delay
  from `redial_after_ms` (1 s) up to `redial_max_ms` (30 s) instead of every second, so
  a static dial into a full node costs one refusal and one log line per 30 s at most
  once it has backed off. A static link that stayed up resets the delay.
- A node at the limit announces with an empty address list. Its neighbours still
  learn that it is alive (and its seq, ADR 0006), but have nothing to dial, so they
  stop trying. When it drops below the limit it announces its addresses again, and
  a neighbour that hears addresses from a peer that had none dials it without
  waiting for its backoff. Crossing the limit either way brings the next
  announcement forward to within the startup interval, at most once per announce
  interval. This budget is separate from the early announcement's: a node that just
  started has always spent that one on hearing its peers, and sharing it delayed the
  empty announcement by up to an interval, during which every lower neighbour kept
  dialing and being refused (found by the lo0 transcript).
- The limit and the empty announcement are decided in mesh-proto (`Discovery`);
  the runtime only executes the refusal.

### Links that do not stay up

- A link this node dialed that goes down less than `stable_link_ms` (default 10 s)
  after it came up counts as a failed dial: the backoff doubles instead of being
  reset, and the peer's next announcement does not trigger the ADR 0004 immediate
  retry. Only a link that stayed up that long resets the backoff.
- This one rule covers a peer that refuses at its limit (it closes at once), a
  unicast path that connects but does not carry traffic (the dead interval closes
  it), and a neighbour at the edge of range whose link drops within seconds. Each
  costs a dial at a doubling interval up to `backoff_max_ms` instead of one per
  announcement.
- A link that lasted longer and then drops is re-dialed at once, as before; a
  neighbour that flaps more slowly than `stable_link_ms` costs one LSA origination
  per change, which the 1 s LSA hold-down already bounds.

### Interfaces are segments in mesh-proto

- mesh-proto gets an opaque `SegmentId` (the OS interface index, `u32`). It knows
  nothing else about interfaces.
- `Discovery` takes `segment_up(segment, addrs)` (also used when the addresses
  change), `segment_down(segment)` and `receive(segment, bytes)`; it emits
  `Announce { segment, bytes }` and `Dial { peer, addrs }`, where each address list
  is paired with the segment it was heard on, most recent first.
- On each schedule tick a node sends one announcement per segment that is up,
  carrying only that segment's addresses (none at the limit). Each takes the next
  seq from the node's one `OwnSeq` (ADR 0006), so seqs stay monotonic per segment.
  A segment that comes up or changes its addresses is announced on at once.
- Receiver state that ADR 0004 and 0006 keep per origin is kept per
  (origin, segment): the held copy and its give-back, and the signature-check
  bound. Per origin alone, a node on two segments would drop the second of two
  honest announcements sent together, or take an older one arriving late on the
  other segment as stale and give the wrong copy back. A give-back is sent on the
  segment the stale copy arrived on.
- A peer is known while it was heard on some segment within `expiry_ms`, or is
  linked. A segment going down forgets what was heard only there.

### The beacon contract follows interfaces

- `Beacon::recv` returns an event: a datagram with the interface it arrived on, or
  an interface that came up (with this node's addresses on it, encoded) or went
  down.
- `Beacon::send` takes the interface to send on.
- `Beacon::decode_addr` takes the interface the address was heard on, so a
  link-local address can be given its scope. Datagram sources are still discarded;
  only signed addresses are dialed (ADR 0004).

### IPv6 link-local only (mesh-link-quinn)

- Discovery runs over IPv6 link-local multicast, group `ff02::114` (IANA, private
  experiments), port 7700, hop limit 1. Every IPv6 interface has a link-local
  address without DHCP or configuration, which is what ad hoc radio needs.
- The IPv4 `MulticastBeacon` and `DEFAULT_GROUP` are removed.
- An announced address is the interface's link-local address and the QUIC port; the
  scope is the receiver's interface, supplied by `decode_addr`. The existing family-6
  encoding of `encode_addr` is used, so mesh-wire does not change.
- The QUIC listener binds `[::]` on one port (`--port`), dual-stack, so `--dial` to
  an IPv4 address keeps working.
- Interfaces: those named by `--interface` (repeatable), or by default every
  interface that is up, multicast-capable, not loopback and has a link-local
  address. The beacon re-reads the interface list every 2 s and reports changes as
  interface events. Loopback is used only when named; macOS `lo0` has `fe80::1` and
  carries multicast, which is how several processes on one Mac run the demo. Linux
  `lo` has neither, so a Linux demo uses network namespaces joined by veth pairs.
- Listing interfaces adds one dependency to mesh-link-quinn, checked by cargo-deny.

### Simulation models who hears whom

- mesh-sim replaces the single segment with media. A node attaches an interface to a
  medium; on a switched medium every attached node hears every other, on a radio
  medium only the pairs set in range do. A dial succeeds only between a pair in range
  of each other on the medium it was dialed on, and only if unicast between them is
  not blocked. A link carries frames only while its pair is in range on its medium,
  so moving apart ends it by the dead interval, as a real one would.
- Fault knobs: block unicast for a pair (announcements arrive, dials fail); make a
  pair's links die a given time after they come up; attach, detach and move while
  running.
- New check `check_links_maximal`, replacing `check_links_follow_selection`: no node
  exceeds the limit, no pair has two links, every link joins a pair in range, and no
  two running nodes that are in range of each other with unicast open, both below
  the limit, are left unlinked.

### Done when

1. **mesh-proto tests**: the limit stops dialing and refuses links beyond it, a
   static link is never refused, an announcement at the limit has no addresses and
   one below it has them again (brought forward), and hearing addresses again
   dials at once; a short-lived dialed link backs off and is not retried on the
   next announcement, a stable one resets the backoff; per-(origin, segment) state:
   two honest announcements sent together on two segments are both accepted, an
   older one on another segment is not stale, a give-back goes out on the segment
   the stale copy came from, a segment going down forgets only what was heard on it.
2. **mesh-sim scenarios**, each over 20 seeds:
   - 100 nodes on one switched segment start at once: maximal, at most
     `max_neighbors` each, converged, loop-free routes, and every node below the
     limit has only full or already linked nodes left; a crashed node's neighbours
     refill their slots, and when revived it rejoins and delivers unless every
     other node is full (then it stays isolated, as Consequences accepts: 6 of 20
     seeds).
   - Heard but not dialable: pairs with blocked unicast stay unlinked, the rest is
     maximal and converged, and the dial attempts per blocked pair stay within one
     per announcement.
   - Links that die after a short time: dial attempts per pair grow no faster than
     the backoff, and the LSA originations of the whole mesh stay bounded.
   - Churn: nodes on a radio medium move in and out of range every few seconds for
     two minutes inside the storm budget; once they stop, the mesh is maximal,
     converged and routes are loop-free.
3. **mesh-sim, property-based** (proptest over seed and layout, regressions
   committed). Layouts: 1 to 4 switched segments with 6 to 30 nodes, each node on
   1 or 2 segments; and random radio layouts on one interface. After settling:
   maximal, converged, loop-free shortest routes. Then random crashes, revivals,
   detaches, attaches and moves; after each settles, the same checks, and delivery
   between every pair of running nodes with a path.
4. **mesh-runtime tests** over the in-memory transport: a runtime at the limit
   refuses an inbound link and reports it; interface events reach `Discovery`.
5. **Command transcript** on one Mac over `lo0`: three meshd discover, relay,
   survive `kill -9` and rejoin (scripts/discovery-demo.sh moved to IPv6), and a
   node started with `--max-neighbors 1` refuses its second neighbour and logs it.
6. **Command transcript** on Linux network namespaces (scripts/netns-demo.sh): five
   meshd on three bridges, three of them dual-homed, every node reaching every other;
   one dual-homed node's leg taken down and back. Run on a Mac inside Docker
   Desktop's Linux VM (aarch64, kernel 7.0) with a privileged container; the script
   header has the commands.

## Consequences

- Per-node cost is bounded by the limit: at most `max_neighbors` links, and LSAs
  list at most that many neighbours, so dense neighbourhoods no longer cost O(n²)
  links.
- With more nodes in range than the limit, the links are first come first served
  and the link graph can be partitioned although radio connects everyone: a node
  whose only neighbours are all full stays isolated, and two dense clusters may
  fill up internally and leave no slot for the node between them. Accepted for the
  MVP; choosing neighbours to keep the graph connected is future work.
- Asymmetric range is not handled: multicast often travels further than the unicast
  a link needs. A peer that is heard but cannot hold a link costs one dial per
  announcement while dials fail outright, and one per backoff when they connect
  and die; the pair stays unlinked. A pair where only the higher `NodeId` hears the
  lower is never linked, because only the lower dials.
- A refusal is visible to the dialer only as a link that closed at once; it backs
  off. Between a node reaching the limit and its next announcement (at most a
  startup interval), neighbours can still dial and be refused.
- A neighbour that flaps more slowly than `stable_link_ms` costs an LSA origination
  per change, bounded by the hold-down, not suppressed.
- An attacker on one segment can replay a genuine announcement captured on another.
  The receiver accepts it if its seq is above the held copy for that segment, and
  dials a link-local address scoped to the wrong interface. TLS still authenticates
  the peer, so the result is a failed dial until that origin's next announcement on
  the segment.
- No IPv4-only network can use discovery; IPv4 peers need `--dial`.
- Interface indexes can be reused by the OS after an interface is removed; a reused
  index is a segment that went down and came up, which forgets and relearns.

## Enforced by

The mesh-proto tests and mesh-sim scenarios above, with `check_links_maximal` run
after every settle; the removal of `link_targets` and `DiscoveryOutput::Close`, so
no second selection rule can survive; `Discovery` as the only place that counts
neighbours; arch-check and cargo-deny for the interface-listing dependency.
