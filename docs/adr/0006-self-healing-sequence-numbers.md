# 0006: Sequence numbers that heal from copies held by peers

Status: proposed

## Context

Three signed messages carry a per-origin sequence number, and receivers drop a
number they have already passed:

| Message | Receiver keeps | Start after a restart | Recovers how |
|---------|----------------|-----------------------|--------------|
| LSA (ADR 0003) | the stored LSA, until its lifetime ends | 0 | adjacency-up sends the whole LSDB; a node that sees a copy of its own LSA above its seq jumps over it |
| Announcement (ADR 0004) | the last seq, for as long as it runs | wall clock (ms) at start | only by the clock being ahead |
| Flood (ADR 0005) | a window per origin, forgotten 60 s after the last acceptance | wall clock (ms) × 1000 | by the clock being ahead, or after 60 s |

No state is written to disk. An announcement receiver remembers the last seq on
purpose: forgetting it would let a recorded announcement bring a dead node back
(ADR 0004). The cost is that a restarted node is ignored by every peer that
remembers a higher seq whenever its start value is not above the old one: the
wall clock went backwards, a VM was restored from a snapshot, or the start value
is ever taken from something other than the clock. Ignored is worse than slow.
A pair links only if the lower `NodeId` dials, and it dials only addresses from
an announcement it accepted, so a restarted node with a higher `NodeId` is never
dialed again by those peers.

Persisting a counter (written and synced before use, as Raft persists its term)
was considered. It needs a data directory, a lock against two processes with one
key, and still fails when the directory is deleted or restored with the VM.
Linux offers nothing better: `boot_id` is unordered and per boot, the monotonic
and boot clocks restart from zero, and TPM counters are slow, wear out and are
restored with a vTPM.

The LSA already solves this without storage, as OSPF and IS-IS do and as SWIM
membership (memberlist) refutes with a higher incarnation: the peers are the
storage. A receiver that holds a newer signed copy than the one it just got has
proof of where the origin's sequence is; giving that proof back to the origin
lets it jump. Because the proof is the origin's own signature, nobody can move an
origin's sequence anywhere it did not sign itself.

## Decision

- **One rule for an origin's own sequence.** mesh-proto gets one crate-internal
  component, `OwnSeq`, used by every message kind that has an origin seq. It
  hands out the next seq and decides when the origin must jump: on a verified
  copy of its own message whose seq is above its current seq, or equal to it with
  different content (a copy from before a restart that reused the seq). It then
  takes that seq, so the next message is one above it. A copy equal to what it
  last sent (an echo through a cycle, or multicast loopback) changes nothing. The
  ceiling `MAX_SEQ` (2^63 - 1) applies as before: a copy above it is never
  verified. The LSA moves onto `OwnSeq` without a change in behaviour.
- **Announcement receivers keep the copy, not just the number.** Per trusted
  origin a receiver keeps the last accepted announcement as signed bytes (at most
  627 bytes per trusted key) for as long as it runs, instead of only its seq.
  Acceptance is unchanged.
- **A receiver gives the copy back.** When an announcement from a trusted origin
  is dropped as stale (its seq is below the held copy's, or equal with different
  bytes), the receiver schedules sending the held copy to the segment after a
  jittered delay of half to one `startup_interval_ms`. The stale announcement is
  not verified first: the held copy was verified when it was accepted and was
  already sent to the whole segment, so sending it again reveals nothing and
  costs no signature check.
- **Suppression and rate.** The scheduled copy is cancelled if, before it is due,
  the receiver hears bytes identical to it (another receiver gave it back first)
  or accepts a newer announcement from that origin. Per origin, a receiver sends
  or cancels at most one copy per `announce_interval_ms`. Receivers that hear
  each other therefore send about one copy per origin per interval in total,
  however many hold it; an attacker replaying old announcements gets no more
  than that per trusted key.
- **The origin jumps and announces.** A node that hears its own announcement
  applies `OwnSeq`. The copy is verified against its own key, inside the
  existing per-origin verification bound (ADR 0004). A check that leads to a
  jump does not count against that bound, so copies from several holders are
  all checked; a forged copy still does, and a genuine copy can lead to a jump
  only once, because the node then takes it as what it last sent with that seq.
  On the first jump the node sends its next announcement one startup interval
  later, and no earlier announcement (early or regular) is sent before it.
  Holders give back within one startup interval of the same stale announcement,
  so that one announcement is above every copy they held. This happens at most
  once per `announce_interval_ms`; later jumps inside that interval only move the
  seq and wait for the regular schedule. That bounds the traffic when two
  processes run with the same key, each jumping over the other.
- **The start value stays the wall clock.** It is no longer needed for
  correctness, but it spares the round trip in the common case and keeps a
  previous run's recorded announcements stale after every peer has restarted.
- **Floods are not changed here.** Giving a copy back would mean keeping each
  origin's newest flood, payload included (up to 64 KiB), on every node, and the
  window is forgotten after 60 s anyway. A restarted origin whose clock went
  backwards stays dropped for up to that interval (ADR 0005). A flood can use
  `OwnSeq` once a copy to give back is cheap, for example a signed seq without
  its payload.

The wire format does not change: the copy given back is an ordinary
announcement, and the transport sends it as one.

### Done when

- mesh-proto tests: a receiver that holds a copy gives exactly that copy back
  after a stale announcement, not before half a startup interval, and keeps its
  timer due for it; an identical copy heard first, or a newer announcement
  accepted, cancels it, and a cancel counts toward the rate; at most one copy per
  origin per announce interval; an origin that hears its own higher copy, or its
  own seq with other addresses, announces one above it within a startup
  interval; two holders at different seqs are both overtaken within two startup
  intervals; its own current announcement, a forged copy and a copy above
  `MAX_SEQ` change nothing; forged own copies cost no more signature checks than
  the ADR 0004 bound, and a replayed genuine own copy is checked once; repeated
  jumps announce at most once per announce interval. The existing LSA restart
  tests pass unchanged.
- mesh-sim: on the segment, a node restarted with its clock far behind, after
  its peers have forgotten it but still hold its last announcement, links again
  by the selection rule over 20 seeds.
- mesh-runtime: over the in-memory transport, a runtime restarted with a lower
  start value is found and linked again.

## Consequences

- A clock that went backwards, a restored VM or a lost start value delays a
  restart by one rejected announcement and up to two startup intervals, instead
  of excluding the node. This replaces the ADR 0004 consequence that such a node
  is not readmitted.
- Recovery needs a peer that holds a copy to hear the restarted node. If none
  does, every peer accepts any start value, so nothing is lost.
- Two processes with the same key keep jumping over each other, bounded to one
  announcement per announce interval each. Running one key twice stays a
  misconfiguration.
- A receiver keeps up to 627 bytes per trusted key instead of 8.
- Receivers that cannot hear each other may each give the same copy back once
  per interval; that is bounded by the number of receivers.
- An attacker who can send to the segment can delay recovery: forged own copies
  use up the origin's check slot, and a replayed held copy cancels a scheduled
  give-back. Both are the same class as the ADR 0004 verification bound, and
  the next interval tries again.

## Enforced by

The mesh-proto, mesh-sim and mesh-runtime tests above. `OwnSeq` is the only place
that compares an origin's own seq; nothing enforces that a future message kind
uses it, which is accepted and left to review.
