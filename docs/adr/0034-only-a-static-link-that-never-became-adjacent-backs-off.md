# 0034: Only a static link that never became adjacent backs off

Status: proposed, implemented. Amends ADR 0007 (when the delay before a static
address is dialed again grows) and ADR 0031 (V1 on `intermittent-5-30` is met; the
checkers of L2, L7, L8 and V1 judge an instance that never finished).

## Context

ADR 0007 made messaging-runtime wait before it dials a static address again when
the link to it went down within `stable_link_ms` (10 s), doubling the wait from
`redial_after_ms` (1 s) up to `redial_max_ms` (30 s); a link that stayed up 10 s
reset it. It was written for a peer at its neighbour limit, which closes a static
link at once: the dialer then costs it one refusal per 30 s.

The in-process run of ADR 0023 left one row unmet, V1 on `intermittent-5-30` (every
link in range for 5 s at the start of every 30 s) in `partition-120s` with seed 2,
and ADR 0031 recorded it as a contact of 5 s after a partition that did not carry
the task. The rule above was the cause. A link of a 5 s contact never lives 10 s, so
every contact doubled the wait: 1, 2, 4, 8, 16, 30 s. The links of the contact at
150 s went down at about 159 s (the dead interval), waited 30 s and missed the whole
contact of 180 to 185 s; from then on each link came up in every other contact. On
seeds 1 to 3, at 184.5 s only n2-n3 of the four links of the line was adjacent, and
at 214.5 s n2-n3 was the one missing. A task created at 160 757 ms was seen running
at 211 000 ms on seed 2; on seeds 1 and 3 one created then was never seen running.
With `redial_max_ms` at 8 s in the player every link was adjacent in both contacts
and V1 was met in 1 991 ms on all three seeds.

The checkers did not see it either:

- L2 counted a return of contact once both ends listed each other adjacent, or
  after `SETTLE` (45 s) without. A contact of 5 s that ended unlinked was counted by
  nothing, and L2 said met (1 492 ms) while three of the four links never came up in
  the contact at 180 s.
- V1 left out a task that had a path back within its lifetime and whose author
  never saw it RUNNING or DONE, so seeds 1 and 3 were met.

The dialer can tell a refused link from one lost to range. A node at its limit
closes a link before its protocol sees it (ADR 0007), so it never sends a Hello, and
the dialer's protocol never reaches a two-way adjacency on that link. The error the
link ends with cannot tell them apart: the dialer reads `closed` from the in-memory
links and `transport` from QUIC in both cases.

## Decision

- The delay before a static address is dialed again grows only when its link ended
  without ever having been adjacent: refused, closed by the peer or silent before
  the peer's Hello named this node. A link that was adjacent, however short and
  whatever ended it, starts the delay over at `redial_after_ms`. How long the link
  lived no longer counts.
- The runtime keeps it per link as a value, `Adjacency` (`Never` or `Reached`), set
  from messaging-proto's new `Node::is_adjacent(link)` after each frame it hands the
  node, and `detach` passes it to the delay. Nothing else decides the delay.
- `RuntimeConfig::stable_link_ms` is removed: nothing reads it, and a setting that
  changes nothing invites tuning it.
- Discovery is unchanged. ADR 0007 has `Discovery` back off a link it dialed that
  reached adjacency and dropped within `stable_link_ms` at the edge of range, which
  this rule would not; and a peer not heard for `expiry_ms` (15 s) is forgotten and,
  heard again, dialed from `backoff_min_ms`. A contact whose gaps are shorter than
  `expiry_ms` and whose contacts are shorter than `stable_link_ms` would grow its
  backoff as the static one did; no run plays one, and the netns run's
  `intermittent-5-30` has gaps of 25 s.
- The checkers judge an instance that never finished, when the bound fits:
  - L2, L7 and L8: a return of contact, or a first link, after which an end never
    listed the other adjacent is unmet when the two stayed in range for the bound,
    until the next mark that takes either away or the end of the run. L1 keeps
    `SETTLE`.
  - V1: a task with a path back within its lifetime that its author never saw
    RUNNING or DONE is unmet when the path came back at least the bound before the
    end of its lifetime, of the run, and of the runs of its author and owner. A
    task created while its owner was down is left to T7, as T6 leaves it: the
    owner's next run never held it, and the author reports it lost (ADR 0021).
    Counted, such a task made V1 unmet on `clear` and `denied-10min` in `restart`
    with seed 3.
  - A return of contact that a mark at the same time takes away again, as a
    partition that starts with a periodic contact does, is no contact, for L1 too.
- `intermittent-5-30 V1` is expected met.

## Considered and not chosen

- **A shorter `stable_link_ms`.** Any figure is a guess at the shortest contact of a
  profile; a shorter contact resonates again, and a refusal that took longer would
  reset the delay.
- **A lower `redial_max_ms`.** A link misses a contact when its delay passes the
  period, so 8 s mends a period of 30 s and not one of 8 s or less, and makes a
  refusing peer pay more often.
- **The reason the link ended.** It does not tell a refusal from range (Context).
- **Any frame received.** A peer whose Hellos never name this node, a path that
  carries one way, would reset the delay at every link.
- **Leaving V1 unpromised on this profile.** It would record a fault of the runtime
  as a property of the link.

## Consequences

- A static link lost to range is dialed `redial_after_ms` after it went down and
  then every `redial_after_ms` while dials fail, as before, so it comes up within
  that of the start of every contact, whatever came before.
- A static dial into a full node still backs off to one refusal per
  `redial_max_ms`.
- A static link that becomes adjacent and drops within seconds, at the edge of
  range or ended for a full queue, is dialed again after `redial_after_ms` instead
  of backing off, and each time costs an LSA origination, which the hold-down
  bounds, as ADR 0007 accepts for a neighbour that flaps more slowly than
  `stable_link_ms`.
- An embedder that set `RuntimeConfig::stable_link_ms` drops the field.
- On `intermittent-5-30`, `partition-120s`, every link is adjacent in every
  contact on seeds 1 to 3, the task created at 160 757 ms runs at 181 to 182 s, and
  V1 is met in 1 991 ms. ADR 0031's consequence that the row is expected unmet is
  corrected there; it was proposed.
- A contact or a task that did not finish within a bound that fit is unmet where it
  was left out. On the old runtime the stricter L2 and V1 are unmet on all three
  seeds of that cell.

## Enforced by

- messaging-runtime test
  `a_static_link_lost_to_range_after_every_short_contact_is_made_again_in_each`
  (default `RuntimeConfig`, ten contacts of 5 s every 30 s; on the rule of ADR 0007
  contacts 6 and 8 had no link), and
  `a_static_dial_refused_at_the_limit_is_retried_at_a_growing_interval`, unchanged.
- The doctest of `Node::is_adjacent`.
- coordination-node checker tests
  `l2_judged_wants_a_contact_that_ends_unlinked_unmet_when_the_bound_fits_in_it`,
  `v1_judged_wants_a_task_never_seen_running_unmet_when_the_bound_fits` and
  `a_return_of_contact_taken_away_at_the_same_time_is_no_contact`.
- The line `intermittent-5-30 V1 met` of `harness/ddil-expectations.txt`, which
  `cargo xtask ddil` checks in CI's job `ddil`.
