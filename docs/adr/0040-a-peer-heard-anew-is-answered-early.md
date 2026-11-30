# 0040: A peer heard anew is answered early

Status: proposed. Amends ADR 0004 (the early announcement: its budget of one per
announce interval no longer applies to a peer heard for the first time since it was
forgotten).

## Context

On CI, after ADRs 0038 and 0039, the netns run's cell `nominal` on
`intermittent-5-30` (seed 1; five processes in a line, every link in range 5 s of
every 30 s, out of range being both veth ends set down) had L2 and V1 unmet. The
contact at 30 009 ms brought up n1-n0 at 31 050, n1-n2 at 31 223 and n3-n4 at
33 031 ms, and n3-n2 not at all; all four links were up by 61.05 to 61.26 s in the
next contact.

The first explanation was ADR 0038's cost: a dial in flight when the range returns,
its Initial lost into the downed interface, resent only at the probe timeout of 3 s.
The code and the log refute it. Out of range, messaging-runtime's interface rescan
(every `interface_poll_ms`, 2 s) reports the interface down within 2 s, discovery
forgets what it heard there, and when the link dies (dead interval, 3.4 to 4 s after
leaving range) the peer is forgotten and its dial target dropped. No dial is
started until the peer is heard again, and none was in flight: a dial lasts at most
quinn's idle timeout, 10 s, and the log has no `dial failed` in the whole cell. The
dialer starts afresh after the range returns, one `select_hold_ms` after it hears
the peer.

What decides when that is: the lowest-id end must hear the other's announcement.
Each node notices its interface back at its own next rescan, up to 2 s after the
return, and a node is deaf on an interface until then. The peer that noticed first
has announced into it, startup announcements included, and to hear it again the
late node needs that peer to answer its own announcement early (ADR 0004). The
budget of one early announcement per announce interval, per node, was already spent
if the peer had answered another newcomer in the last 5 s, on that or another
interface; it then answers at its next periodic announcement, 2.5 to 5 s after the
last. In the log: n3 noticed both its interfaces back on one rescan about 2 s after
the return (n3-n4 at 33 031 ms, one rescan plus the hold); n2 had answered n1 at
about 30.2 s, so n3's announcement got no answer, and n2's next one came too late
for the 5 s contact. Neither the initial round trip nor anything else of QUIC is in
this; whether a cell meets it depends on where the 2 s rescans of the processes fall
against the return, which moves by a few milliseconds a tick.

Reproduced off the netns run:

- messaging-sim, three nodes in a line whose middle one has the highest id, each
  pair on a medium of its own: all detached for 25 s, then the middle and one end
  attached, and the other end 2 s later. From that end's attach to its link with the
  middle, over seeds 0 to 19: before, 1 180 to 4 330 ms, 14 seeds above 1.5 s;
  after, 1 180 to 1 250 ms.
- A model of the netns cell over messaging-proto's `Discovery` (five nodes in a
  line, a rescan every 2 s at a random phase per node, the contacts of
  `intermittent-5-30`, QUIC as a handshake that succeeds at its first send in range,
  with probe timeouts of 1 s or 3 s): over 1 000 sets of phases, before, 309 of
  4 000 links missed the second contact and 303 cells had at least one link miss it;
  after, none, and every link was up 1.09 to 3.25 s after the return (median 2.5 s).
  The probe timeout changed nothing: no dial was in flight at a return.

## Decision

A node that hears a peer it should be linked to but is not, and did not know
(heard for the first time, or for the first time since it forgot the peer), brings
its next announcement forward to within the startup interval whatever earlier
early announcements it made. Hearing a peer it knew still does so at most once per
announce interval, as ADR 0004 has it; an answer to a new peer spends that budget
too.

It still waits for a jump to settle: after a node jumps over a copy of its own
announcement, nothing is announced before the startup interval it set (ADR 0006).

A peer is new to a node only once per time it is forgotten, which takes `expiry_ms`
without hearing it, its interface going down, or its link dying while nothing is
heard from it, and an origin is counted only once its signature verified. So the
answers this adds are at most one per trusted peer per appearance.

An early announcement, for a new peer or a known one, is sent no sooner than one
startup interval after this node's last announcement of any kind. A peer heard
meanwhile is answered by that next announcement, which every newcomer on the
segment hears: many newcomers arriving together cost one announcement, and a stream
of them at most one per startup interval. A newcomer is answered within two startup
intervals.

Without that floor, an adversarial review found the rate unbounded but by the
newcomers: one node hearing 39 newcomers 130 ms apart announced 19 times in 5 s,
the closest two 168 ms apart, where ADR 0004 alone gave 5 announcements, 437 ms
apart at the closest. With the floor it announces 19 times, never closer than
250 ms: the stream is faster than the floor, so the floor is what binds. A floor of
500 ms or 1 s would answer such a stream more cheaply, but it delays the answer at a
return of range: in the phase model below, the slowest link came up 3.48 s and
3.96 s after the return instead of 3.25 s. One startup interval costs the return
nothing.

Not taken:

- **A budget per interface.** It fixes the line of the netns run, where the two
  newcomers arrived on two interfaces, and not two newcomers on one shared medium.
- **Restarting a dial on a beacon, or a short dial timeout.** No dial was in flight;
  the late link was never dialed in time because the dialer did not hear the peer.
- **A shorter `interface_poll_ms`, or interface events from the kernel.** They
  shorten the deafness that makes this matter, but every node still notices at its
  own time; the answer is needed whatever the delay. The poll stays 2 s.

## Consequences

- After a return of range, a link is up within the later end's notice of its
  interface (up to `interface_poll_ms`, 2 s) plus at most one startup interval
  (250 ms) plus `select_hold_ms` (1 s): about 3.25 s at the worst on a clear link,
  inside L2's 5 s. The notice is the largest part, and stays.
- While new peers keep appearing a node announces early at most once per startup
  interval (250 ms), up to 20 announcements in 5 s where ADR 0004 allowed one
  early announcement per announce interval. On a 9 600 bit/s link that is up to
  about 6 kbit/s of announcements (about 190 bytes each) while a stream of
  newcomers lasts, and a stream needs at least two trusted nodes new to this one
  every startup interval. In the phase model of `intermittent-5-30` (five nodes,
  1 000 sets of phases) the floor changed nothing: no link missed a contact and
  every link was up 1.09 to 3.25 s after the return (median 2.49 s), as without it.
  The 100-node simulations pass unchanged.
- ADR 0038's cost, a lost first handshake packet resent after about 3 s, is not
  what failed here, and still applies to a dial in flight while its peer goes out of
  range and back: a dial lasts up to 10 s and starts at most about 2 s after leaving
  range (a rescan), so a gap shorter than about 12 s can catch one. No profile has
  such gaps; nothing checks it.

## Enforced by

- messaging-proto's tests `a_peer_heard_for_the_first_time_is_answered_early_after_another_peer_was`
  (fails before: the second newcomer waited 1 147 ms) and
  `a_peer_heard_for_the_first_time_does_not_announce_before_a_jump_settles`; the
  budget for a known peer stays checked by `early_announcements_are_limited_to_one_per_interval`.
- messaging-proto's test
  `newcomers_heard_in_a_stream_are_answered_within_two_startup_intervals_by_announcements_one_apart`:
  the review's 39 newcomers 130 ms apart; no two announcements closer than a startup
  interval, every newcomer answered within two (fails before: 19 announcements, the
  closest two 168 ms apart).
- messaging-sim's test `neighbours`,
  `a_node_that_notices_its_interface_back_late_is_linked_within_a_fresh_dial`: over
  20 seeds, within `select_hold_ms` and two startup intervals of the late end's
  attach (fails before on seed 0, 1 510 ms).
- At run time, the netns run's L2 and V1 on `intermittent-5-30`.
