# 0004: Automatic connection among predefined nodes

Status: accepted

## Context

After the MVP (ADR 0003), every node is started with a trust list of `NodeId`s and a
separate list of `--dial` addresses. The operator must decide by hand which node dials
which, and keep the two lists consistent. Only the dialing side re-dials after a
failure; a node that is only ever dialed waits until its peer comes back to it.

The goal of this phase is that a set of nodes defined in advance connects by itself
and recovers by itself: if a node's process is running and reachable, the mesh links
to it without per-node wiring, and after a crash or restart it rejoins without
manual action.

Peers, in the sense of a direct link, are machines on the same L2 segment. A node
reaches nodes beyond its segment through relays (ADR 0003 routing); no node is
expected to link directly to every other node.

A simulation with all links coming up at once (time-shortened config, seed 1)
exceeded mesh-sim's storm budget for a full mesh at 30 nodes and for a log-degree
topology at 60 nodes. Every adjacency change re-originates and floods, and every
adjacency-up sends the whole LSDB. Manual `--dial` never brought many links up at the
same moment; automatic connection does.

## Scope

In:

- Finding the addresses of predefined nodes on the local L2 segment.
- Connecting automatically to the predefined nodes found there, and re-establishing
  links when a process restarts or a link fails.

Out (see docs/roadmap.md):

- Membership that changes at run time, gossip, dynamic key distribution.
- End-to-end authenticity of Data.
- Publish/subscribe dissemination.
- Discovery beyond the L2 segment and NAT traversal. Explicit `--dial` stays
  available for links that discovery cannot find.

The trust model of ADR 0003 is unchanged: only predefined, trusted keys may connect.

## Decision

- **What is shared.** The predefined nodes are described by `NodeId`s only: the
  existing trust list. Addresses are not configured; they are learned at run time
  from announcements on the L2 segment.
- **How addresses are found.** Each node periodically sends an announcement by UDP
  multicast scoped to the link (IPv6 `ff02::/16`, or IPv4 with TTL 1), on every
  interface, more often right after start. It does not use raw L2 frames: they need
  privileges, differ per OS, and QUIC runs over IP anyway. The first implementation
  (`mesh_link_quinn::MulticastBeacon`) is IPv4 only: group 239.255.77.1:7700, TTL 1,
  loopback on so several processes on one host share the group, and the announced
  address is the transport's `--listen` address, which must therefore be a concrete
  IPv4 address. The receiving socket is bound to the group address, so unicast
  datagrams to the group port from anywhere are not received. IPv6 link-local
  announcements are not implemented yet.
- **Announcements are signed and carry their own addresses.** An announcement holds
  the `NodeId`, the node's listening addresses, a sequence number and an Ed25519
  signature over all of them. A receiver dials only the signed addresses, never the
  packet's source address, so replaying a genuine announcement from another host
  only repeats the true addresses. An announcement whose sequence number is not
  higher than the last one accepted from that node is dropped, and a receiver keeps
  that last sequence number for as long as it runs, even after it forgets the node
  (one number per trusted key). Forgetting it on expiry would let anyone who captured
  a genuine announcement replay it after the node dies and bring it back, displacing
  live pairs. So that a restarted node is not dropped, its sequence numbers start from
  the wall-clock time at process start (passed in by the runtime, R-001). Sequence
  numbers above `MAX_SEQ` (the LSA ceiling, 2^63 - 1) are dropped, and a node refuses
  to start with less than 2^32 announcements of room below it. Announcements from
  keys not on the trust list are ignored. The link handshake still authenticates the
  peer independently (ADR 0002).
- **Bounded verification.** Before checking a signature, a receiver drops an
  announcement for an origin whose signature it checked less than half the startup
  interval ago. Honest announcements are never that close together, so this bounds
  the cost of a flood of forged announcements to a few checks per trusted key per
  second.
- **Linked peers are not forgotten.** While a link to a peer is up, the peer counts as
  heard; its expiry starts when the last link goes down. Lost multicast alone never
  closes a working link.
- **Which pairs link.** A node does not link to every peer it discovers. Ids are
  points on a ring modulo 2^256; a node's k-th finger (k = 1..256) is the first node
  at or after `id + 2^(256-k)`, and a pair is chosen if either node is a finger of the
  other (Chord-style). Every node with the same view makes the same choice. The
  immediate successor is always a finger, so the links are connected; for random ids
  a node has O(log n) links, the diameter is O(log n) hops, and a node joining or
  leaving changes O(log n) pairs. A choice by rank on the ring was rejected because
  one join or leave shifts every rank and re-chooses about half of all pairs.
- **Who dials.** For each chosen pair, the lower `NodeId` dials and the higher only
  accepts, so a pair never holds two links from discovery.
- **Selection hold.** A newly chosen peer is dialed only after it has stayed chosen
  for `select_hold_ms`, and a link this node dialed to a peer that is no longer
  chosen is closed after it has stayed unchosen for the same time. Links from other
  sources (inbound, static `--dial`) are never closed by discovery. Without the hold,
  nodes dial from a partial view right after start and open links they later close.
- **Origination hold-down.** mesh-proto coalesces adjacency changes within a
  hold-down interval into one LSA origination, so links coming up together do not
  cause a storm. This narrows the ADR 0003 exclusion of flooding rate limits to this
  one mechanism.
- **Re-dial.** Exponential backoff with jitter drawn from the injected RNG, reset on
  success. After a failed dial, the peer's next announcement triggers one retry at
  once, so recovery after a restart does not wait for the backoff; a peer that keeps
  announcing but cannot be dialed is retried at most once per announcement.
- **Early announcement.** A node that hears a peer it should be linked to but is not
  sends its own next announcement within the startup interval, at most once per
  announce interval. A node that just started thus learns within a fraction of a
  second about the peers it must dial, instead of waiting for their periodic
  announcement; in steady state every chosen peer is linked and nothing extra is sent.
- **Where the logic lives.** Peer selection, dial direction, backoff and hold-down are
  pure and sans-IO (`mesh_proto::Discovery`, `mesh_proto::link_targets`), tested in
  mesh-sim. mesh-runtime executes the dials, generic over the link contract. Sending
  and receiving announcements on the network is a transport-specific component that
  only meshd chooses, like a concrete link.

Defaults, set by the done criterion: LSA hold-down 1 s; announce every 5 s (jittered
to 2.5-5 s) plus 3 announcements 250 ms apart at start; expiry 15 s; selection hold
1 s; backoff 0.5 s doubling to 30 s. Every node verifies every honest announcement
on its segment, so the announce interval bounds that cost (about 20 verifications
per second per node at 100 nodes); forged ones are bounded as above.

### Announcement wire format

One announcement is one datagram, in the ADR 0003 style (big-endian, hand-written):

    announce = version:u8 (=1) kind:u8 (=4) origin:NodeId seq:u64
               count:u8 (len:u8 addr:[u8; len])*count signature:[u8;64]

- Kind 4 is never a link frame: `Frame::decode` rejects it, and `Announce::decode`
  rejects every link frame kind.
- At most 8 addresses of at most 64 bytes each, so the largest announcement is 627
  bytes. Addresses are opaque to mesh-wire and mesh-proto; the announcing transport
  encodes them, in order of preference.
- Signing bytes = the ASCII tag `mesh-announce-v1` followed by origin, seq, count and
  addresses exactly as encoded. The tag differs from the LSA tag, so a signature for
  one is never valid for the other.
- Golden bytes live in mesh-wire's tests (`announce_matches_the_adr_layout`) and
  change only together with this section.

### Done when

- mesh-sim: 100 nodes started at once, with links chosen by the selection rule,
  converge within the storm budget over 20 seeds, and a restarted node rejoins.
- Tests: a genuine announcement replayed from another host never makes a node dial
  an address the announcement does not sign; a forged or untrusted one is ignored; a
  restarted node's announcements are accepted.
- A command transcript: three or more meshd processes on one host, started with the
  trust list only (no `--dial`), link up and relay, and a killed and restarted
  process rejoins without manual action.

## Consequences

- The crate placement of the announcement component and its contract change
  harness/arch.toml; that change lands with the implementation.
- On one segment, nodes whose views of the discovered set differ may briefly choose
  different pairs; links converge once the views agree.
- The hold-down delays topology changes by up to its interval.
- A node whose wall clock went backwards across a restart is not readmitted by peers
  that remember a higher sequence number until its clock passes it, or until those
  peers restart. Accepted: replay protection matters more than a backwards clock.
  ADR 0006 removes this: peers give the newer copy back and the node jumps over it.
- An attacker who can send to the group can send a forged announcement for a trusted
  origin just before each genuine one and have the genuine one dropped by the
  verification bound. That only delays discovery of peers that are not yet linked;
  linked peers are not forgotten.

## Enforced by

To be written with the implementation: mesh-sim scenarios for the done criterion,
arch-check entries for the announcement component, R-004 for the backoff jitter.
