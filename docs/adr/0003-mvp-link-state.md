# 0003: MVP scope and link-state protocol

Status: accepted. ADR 0012 adds the sender's subscriptions to the LSA (signing tag
`mesh-lsa-v2`) and makes the frame version 2.

## Context

The long-term goal is a mesh that heals itself after partitions, gives every node a
view of the whole topology through simple link-state routing, and delivers opaque
payloads peer to peer, relayed through intermediate nodes.

All of that rests on one mechanism: link-state routing. Partition healing is far
cheaper to design in from the start than to retrofit, so it is part of the MVP.

Decisions taken with the human owner:

- Target scale is tens to about a hundred nodes. Plain flooding is sufficient.
- Admission is a static list of trusted public keys.
- Reliability is hop by hop only (the link is reliable); no end-to-end retransmission.

## Decision

### Phases

- Phase 1 (simulation only): mesh-wire, mesh-identity, mesh-proto, mesh-sim. No sockets.
  Done when seeded simulation tests show: LSDB convergence on line, ring and mesh
  topologies; A to C delivery relayed by B; partition then heal re-converges and
  restores delivery; no forwarding loops at quiescence after random link flaps.
- Phase 2: the mesh-link contract (message oriented, reliable, explicit MTU),
  mesh-link-quinn, mesh-runtime, meshd. Done when three meshd processes on localhost
  relay A to B to C, shown by a command transcript.

Out of the MVP: broadcast dissemination, automatic discovery (peers are given at
start-up), end-to-end encryption or signing of data, key revocation, NAT traversal,
multipath, QoS, flooding rate limits, hierarchical areas.

### Identity

- A node is identified by its Ed25519 public key; `NodeId` is those 32 bytes.
  A hash would shorten nothing that matters at this scale and would force every
  LSA to carry the key anyway.
- A trusted `NodeId` must be the canonical encoding of a prime-order point, so
  each key has exactly one id and small-order keys cannot validate forgeries.
  LSA signatures are verified strictly (no small-order R, canonical S).
- Every node is configured with the same set of trusted `NodeId`s. Frames naming
  an untrusted origin or sender are dropped.

### Wire format

Hand-written, big-endian, no serialization framework, so that signed bytes are
canonical by construction and decoding untrusted input needs no dependency.
A frame is exactly one link message; the link provides boundaries.

    frame   = version:u8 (=1) kind:u8 body
    Hello   = sender:NodeId heard:u8 (0|1) [peer:NodeId if heard=1]
    Lsa     = lifetime_ms:u32 origin:NodeId seq:u64 count:u16 neighbor:NodeId*count signature:[u8;64]
    Data    = src:NodeId dst:NodeId ttl:u8 payload:bytes (rest of frame)

- Kind values: Hello = 1, Lsa = 2, Data = 3. All integers are big-endian.
- `MAX_FRAME_LEN` = 65535 bytes. `MAX_NEIGHBORS` = 1024 (the largest LSA is
  32880 bytes). Data payloads fill the rest of the frame, up to 65468 bytes.
  ADR 0005 lowers this to 65426 bytes, the limit shared with Flood (kind 5).
- LSA signing bytes = the ASCII tag `mesh-lsa-v1` (11 bytes, no terminator)
  followed by origin, seq, count and neighbors exactly as encoded in the frame.
- Golden byte strings for each kind live in mesh-wire's tests and must change
  only together with this section.
- Decoding rejects unknown versions and kinds, truncation, trailing bytes and
  frames longer than `MAX_FRAME_LEN`.
- LSA neighbor lists are strictly ascending (sorted, no duplicates); anything else
  is rejected. The type that holds them can only be built in that form.
- The LSA signature covers a domain tag, origin, seq and neighbors. It does not
  cover `lifetime_ms`, which every hop rewrites.

### Protocol (mesh-proto)

- Adjacency: each link sends Hello periodically, carrying the last `NodeId` heard
  on that link. An adjacency is up when the peer reports having heard us (two-way),
  and down after the dead interval without a Hello or when the link goes down. A link
  silent for the dead interval is also forgotten and reported as `Output::Close`, so
  the runtime tears it down and re-dials: a peer that dies without closing its
  transport (crash, power loss) is otherwise invisible to the transport for its idle
  timeout.
- Origination: a node originates a new LSA (seq + 1) listing its up adjacencies
  whenever that set changes, and refreshes it well before its lifetime runs out.
- Flooding: an LSA with a higher seq than the stored one replaces it and is sent on
  every up adjacency except the one it came from. Equal or lower seq is dropped.
  Seqs above `MAX_SEQ` (2^63 - 1) are dropped everywhere, so no copy, however it was
  signed, can exhaust an origin's sequence space.
- Ageing: each stored LSA expires at `received_at + lifetime_ms`. When re-sent, the
  lifetime is the remaining time minus a fixed per-hop decrement, so a copy can
  never outlive its first expiry; expired copies are not resurrected by peers.
- Diameter: `default_ttl` is also the largest diameter in hops the protocol supports.
  Config validation requires `lsa_refresh_ms + default_ttl * hop_decrement_ms <
  lsa_lifetime_ms`, so a refresh always crosses the network before the previous copy
  expires at its far end. Defaults: refresh 30 s, lifetime 120 s, decrement 100 ms,
  ttl 64.
- Healing: when an adjacency comes up, each side sends its whole LSDB to the other.
  At this scale this is simpler than a summary/request exchange and has the same result.
- Restart: if a node receives an LSA claiming its own origin with a higher seq than
  its own, or the same seq with different content (a copy from before a restart), it
  jumps its seq above it and re-originates. An echo of its current LSA, which flooding
  routinely produces in meshes with cycles, is ignored.
- Routes are recomputed whenever the LSDB or the set of up links changes (a lost
  parallel link changes the next hop without changing any LSA).
- Routing: shortest path by hop count over edges that both endpoints list (two-way),
  ties broken by lowest `NodeId` of the next hop so every run is deterministic.
- Forwarding: Data whose dst is this node is delivered; otherwise ttl is decremented
  and the frame is sent to the next hop. No route or ttl reaching 0 drops it.

## Consequences

- Flooding the whole LSDB on every adjacency-up and re-originating on every change
  cost O(nodes x links) per event. Fine for about a hundred nodes; a larger target
  needs summaries, rate limits or areas and a new ADR.
- Data frames are not signed: a relay can forge `src`. Accepted for the MVP because
  links are mutually authenticated in Phase 2; end-to-end authenticity is future work.
- `lifetime_ms` is outside the LSA signature, so a malicious trusted relay can
  shorten or extend a copy's lifetime. It cannot alter topology (origin, seq,
  neighbors are signed), and outsiders cannot reach the field once links run over
  TLS. Accepted for the MVP; the worst case is premature expiry or a stale LSA
  lingering until the origin's next refresh replaces it.
- Binding the link's TLS identity to `NodeId` was decided in ADR 0002 (Peer
  authentication binding): `link_up` takes the authenticated peer, and a Hello whose
  sender is not that peer is dropped.

## Enforced by

Wire canonicality and bounds: types in mesh-wire plus its tests.
Sans-IO and determinism of the protocol: R-001..R-005, R-011, R-016.
The Phase 1 done criteria: crates/mesh-sim/tests/scenarios.rs, each over 20 seeds
(convergence on line/ring/full mesh, relayed delivery, partition and heal, random
link flaps to loop-free shortest paths, restart, no re-origination between refreshes,
silent links and the dead interval, parallel links, TTL bounds, tie-break, diameter
equal to the TTL, seq exhaustion, determinism). The simulator fails a run that
exceeds an event budget, so storms are reported instead of hanging.
