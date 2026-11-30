# 0041: N2 on a slow link has a bound of its own

Status: proposed. Amends ADR 0031 (the table of bounds: N2 gets a row for a slow
link, as E5 and V1 have) and ADR 0019 (N2's limit on a slow link). The protocol does
not change.

## Context

N2 is the time N1 takes after the links settle: from the last fault, or the start
of a run, until every node lists every node it has a path to as reachable. ADR 0031
bounds it by 5 s and twenty times the one-way delay, on every profile, and says of
each of its bounds that it "is what three seeds of the in-process run gave on
2026-11-30, with a margin, and not a model of the protocol". On `limited-9k6` the
in-process run gave 3 501 ms. Its nodes are linked statically, with no handshake:
a link is up as soon as the run starts, and N2 there is only Hellos and LSAs
crossing the line.

The 5 s is not a requirement. The owner asked where it comes from, and it comes
from that measurement alone.

The netns run links its nodes over QUIC. At 9 600 bit/s, from the start of a run:

- a node holds 1 s before it selects and dials its first neighbour (`select_hold`);
- QUIC's handshake is three flights, each datagram of the first padded to 1 200
  bytes (ADR 0038): about 3.4 s of air a link before any mesh traffic, and the netns
  links came up at 4.5 to 4.8 s after ADR 0038;
- then Hellos and LSAs cross the four hops of the line, about 2 to 2.5 s;
- the checker samples once a second, so the measure moves in steps of 1 s.

That is about 7.5 s, and 5 s cannot be met while a link is QUIC on a slow radio.
Measured in CI on the netns run, `limited-9k6`, seed 1:

| | light | nominal |
|-|-------|---------|
| Before ADR 0038 | 10 497 to 10 500 ms | 10 497 to 10 500 ms |
| After ADR 0038 (initial round trip 1 s, no spurious resend of the handshake; links up at 4.5 to 4.8 s instead of 5.7 to 7.4 s) | 7 498 ms | 9 495 ms |
| After ADR 0038 and ADR 0039 (a congestion controller that follows the delay) | 7 495 ms | 7 499 ms |

One earlier run of an intermediate design of ADR 0039 gave 8 496 ms on light.

## Decision

N2 on a slow link, one of 9 600 bit/s or slower as ADR 0031 defines it, has a bound
of its own: **12 s**. It is the measure after ADR 0038 and ADR 0039, 7.5 s, with
ADR 0031's margin of about 1.5 to 1.8 times (7.5 s and 1.6 times), and is also the
bound of V1 on a slow link. On a path that also loses packets or announcements, the
bound of L7 or L8 is added on top, as before. Elsewhere N2 keeps 5 s and twenty
times the one-way delay.

The bound is the same in both runs. ADR 0031 rejects separate bounds for the netns
run because V2 compares the two runs' verdicts row by row; the in-process 3 501 ms
meets 12 s, so V2 agrees, and `limited-9k6 N2 met` in
`harness/ddil-expectations.txt` stays as it is.

ADR 0031's table gains the row:

| Row | Bound | The worst measured (run, profile) |
|-----|-------|-----------------------------------|
| N2, slow link | 12 s | 7 499 of 12 000 (netns, `limited-9k6`, seed 1); 3 501 of 12 000 (in process, `limited-9k6`) |

and ADR 0019's N2 reads: "5 s and twenty times the one-way delay; on a link of
9 600 bit/s or slower 12 s; on a path that loses packets or announcements the limit
of L7 or L8 besides".

Not taken:

- **Keeping 5 s and recording the netns line as unmet.** The row would be unmet for
  a figure that has no basis but a run with no handshake, and an expectation of
  unmet hides any later change of the measure on that profile. V2 would also fail on
  it, for a difference of the testbed and not of the in-process link model.
- **A bound for the netns run alone.** ADR 0031 rejects it: V2 would compare
  different rows.
- **Measuring N2 from link-up instead of from the start of a run.** Asked in ADR
  0037. It would hide the handshake, which is what a node on a slow radio waits
  for, and the start of a run would need a rule of its own beside the last fault,
  which has no handshake to subtract from a link that stays up.
- **A link other than QUIC on slow radios.** It is the only way to a real N2 of 5 s
  or less there: QUIC's padding of its first flight alone is over 3 s at 9 600
  bit/s. It is a question of the product and is left open.

## Consequences

- On a slow link N2 promises 12 s from the last fault or the start of a run, with
  the bound of L7 or L8 on top on a lossy path. The bound does not follow the delay
  there, as V1's on a slow link does not; no profile today is both slow and late.
- The in-process run on `limited-9k6` is held to 12 s, not 5 s: a change that made
  it slower from 3.5 s up to 12 s there would no longer be unmet. The bound covers
  what the netns run needs, and the two runs share it.
- The netns line of `limited-9k6` for N2, 7.5 s, now has a margin of 4.5 s; the
  first run of `ddil-netns` after this change shows it met on both loads, or a
  finding.
- `select_hold` (1 s) and `lsa_holddown` (1 s) could still take about 1 s off the
  netns measure. They were left alone: they shape every profile, and 12 s holds
  without them.

## Enforced by

- `Bounds::of` in coordination-node's `tests/ddil/checkers.rs` (`SLOW_N2_MS`), and
  the checkers' tests in `checker_tests.rs`:
  `the_bounds_follow_the_delay_the_publish_interval_the_rate_and_the_losses` (a
  slow link's N2 is 12 s) and
  `n2_judged_on_a_slow_link_wants_every_instance_within_the_slow_bound` (7 500 ms
  met and 12 001 ms unmet on `limited-9k6`, 7 500 ms unmet on `limited-64k`).
- `cargo xtask ddil` and `cargo xtask ddil-netns` fail when the line
  `limited-9k6 N2 met` of `harness/ddil-expectations.txt` differs, in CI's jobs
  `ddil` and `ddil-netns`; V2 fails when the two runs differ on it.
- That the bound is not loosened again to get green is review (R-101).
