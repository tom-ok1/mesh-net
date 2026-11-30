# 0031: The bounds of the DDIL rows are verdicts, and the netns run checks what only it can

Status: proposed, implemented. The owner decided on 2026-11-30 that what is left open
of the verification of ADR 0019 is closed, taking the figures measured that day as
the truth; that what CI does not check is made checked; and that the tests that are
missing are added. Amends ADR 0019 (the limits of L2, L7, L8, N2, N6, E5 and V1,
written into its rows; V2 checked), ADR 0023 (the bounds of "The measures, and the
bounds proposed for ADR 0019" read as sums, a bound of its own for `limited-9k6`,
the bounds as verdicts, L7, L8 and N6 built, V2 a check that fails, the netns
expectations, the order of the driver) and ADR 0026 (the netns run on
`limited-9k6`, and the netem limit that run needs). The protocol does not change.

## Context

ADR 0023 built the two runs and left five things open, each named in its "Built so
far": the bounds were measured and printed, not judged; L7, L8 and N6 had no
checker; V2 was a table to read, not a check; `cargo xtask ddil` ran nowhere but on
an agent's machine; and coordination-node's driver chose among ready inputs at
random. ADR 0026 left the netns run on `limited-9k6` waiting, with a note that a netem
limit of one packet "drops what the radio would hold".

The bounds ADR 0023 proposes are written "5 s and six times the one-way delay"
(L2), "5 s and twenty times" (N2), "one publish interval, 3 s and twenty times"
(E5). Read as the larger of the two, L2 breaks on `disrupted-1s`: contact to
adjacency took 7 492 ms in ADR 0023's own table, above six times 1 s. Read as a sum,
every figure of both runs holds. ADR 0023 also says that a contact of 5 s carries a
task on clear links (V1), and ADR 0026 gives `limited-9k6` figures after the
schedule with no bound for E5 and V1.

## Decision

### The bounds (amends ADR 0019 and ADR 0023)

A bound is a sum, as ADR 0023 wrote it. "The one-way delay" is the profile's delay
of the slower direction; "a slow link" is one of 9 600 bit/s or slower. Each is
what three seeds of the in-process run gave on 2026-11-30, with a margin, and not a
model of the protocol.

| Row | Bound | The worst measured, in process (profile) |
|-----|-------|------------------------------------------|
| L2 | 5 s and six times the one-way delay | 7 492 ms of 11 000 (`disrupted-1s`); 2 492 of 6 500 (`disrupted-250ms`); 1 492 of 5 000 elsewhere |
| N2 | 5 s and twenty times the one-way delay | 17 492 of 25 000 (`disrupted-1s`); 3 501 of 5 000 (`limited-9k6`) |
| E5 | one publish interval, 3 s and twenty times the one-way delay | 24 556 of 33 000 (`disrupted-1s`, light); 11 124 of 18 000 (`disrupted-250ms`, light); 10 607 of 13 000 (`limited-64k`, light) |
| E5, slow link | one publish interval and 10 s | 6 236 of 11 000 (nominal); 11 765 of 20 000 (light) |
| V1 | 5 s and twenty times the one-way delay | 15 207 of 25 000 (`disrupted-1s`); 4 864 of 10 000 (`disrupted-250ms`) |
| V1, slow link | 12 s | 8 124 |
| V1, the sweep | a contact of 5 s in every 60 s carries every task from creation to its first Status, on clear links | every contact from 2 s carried every task |

On a path that loses packets or announcements, N2 and E5 get the bound of L7 or L8
besides: from the start of a run they measure the links coming up, which those rows
bound.

The netns figures of ADR 0023 hold under the same bounds: E5 3 344 ms of 4 000 on
`limited-64k`, L2 3 492 of 5 000 and V1 4 028 of 5 000 on `intermittent-5-30`. The
closest is E5 on `limited-64k`; one run of CI confirms it or makes it a finding.

`limited-9k6` gets bounds of its own for E5 and V1, and the general one for N2,
which holds there since ADR 0026. What a slow link shows is the load's backlog;
the margin is about 1.5 to 1.8 times what was measured, as on the other profiles.

### The netns rows (amends ADR 0019 and ADR 0023)

| Row | What it is played on | What the checker reads | Bound |
|-----|---------------------|------------------------|-------|
| L7 | `lossy-100ms`: 100 ms each way varying by a fifth, 10% of the packets lost each way (netem `loss`) | the links a run starts with, from the later start of the two nodes, and every return of contact, to adjacency at both ends | the bound of L2 and four announce intervals: 25.6 s |
| L8 | `beacon-loss-50`: half the beacons lost each way, at random, by an nftables rule in the receiver's namespace on the UDP beacon port of the link's interface (`numgen random mod 1000 < 500 drop`) | the same | eight announce intervals: 40 s |
| N6 | every profile of the netns run | `memory peak_kib=…` that each node process writes with its samples, its `VmHWM` from `/proc/self/status` | 64 MiB a process |

They are figured from the protocol's timers, as the netns run cannot be played
where they were written (a container with no netem and no IPv6), and wait for the
first run in CI to be confirmed:

- L7: one announcement of four at start gets through 10% loss all but once in
  10 000; QUIC's retransmissions of the handshake, at a timeout that starts near 1 s
  and doubles, cost a few seconds; four announce intervals are left for a dial that
  fails and its backoff.
- L8: the lower node dials the higher once it hears it (ADR 0007). With half the
  beacons lost, four at start and one an interval after, a pair is still unlinked
  after eight intervals about once in 4 000.
- N6: a node process on loopback, a debug build, held 11.5 MiB at its peak under
  the nominal load. A link's schedule holds about 5 MiB at its limits (ADR 0026),
  and a node of the line has two links: 64 MiB is above both with room.

The in-process run never exercises L7, L8 or N6: the radio loses nothing a link
carries, its nodes link statically without beacons, and they share one process. Its
expectations say so on every profile, and the in-process player refuses the two
profiles.

### The netns run on `limited-9k6` (amends ADR 0026)

`limited-9k6` joins the netns run, with both loads. Its netem limit is not one
packet. The radio of the in-process run holds a second of air and then makes the
sender wait; netem cannot make a sender wait and drops what passes its limit, and
QUIC then sends it again and slows down, which the radio never does. What QUIC may
have unacknowledged on a link is its send window (L17, 16 KiB), so a direction with
a rate gets a limit that holds the send window in the smallest packets QUIC sends,
64 bytes: 256 packets, at every rate. netem then drops nothing a node sends, and
what waits, waits in quinn, as it waits in the writer above the radio. The radio's
one second is a figure of its model, not of the link, and stays only as a floor.
That on QUIC at 9 600 bit/s a Hello can wait behind up to 16 KiB in quinn, 14 s, is
what this run will show or not.

### Expectations of the netns run (amends ADR 0023, Expectations)

`harness/ddil-expectations.txt` keeps one line per profile and row. A line whose
profile is `netns:<profile>` is read by the netns run alone, in place of the
in-process line of its profile and row; the in-process run skips it. That carries
N6 on every profile the netns run plays, and every row of `lossy-100ms` and
`beacon-loss-50`. The line `intermittent-5-60 V1` is the verdict of the V1 sweep.

### V2 fails (amends ADR 0023)

After each scenario the netns harness plays the same scenario, profile and seed with
the in-process player, on a paused runtime of its own, and compares the verdicts
row by row, L7, L8 and N6 aside. A verdict that differs either way fails the run
(exit code 1) and names the row and both verdicts; the measures may differ. A
profile the in-process player cannot give is not compared, and the summary says so.
The comparison is a pure function with its own tests. `--local` compares too.

A row that one of the two runs did not exercise is no verdict and is not compared;
the harness names it ("V2 not compared"). The first run in CI counted N2, not
exercised in the netns run on `intermittent-5-30` and met in-process, as a
difference: it was an absence of an instance in a run of one seed, not a contrary
verdict. A run where nothing links still differs, on N1 and the rows it judges.

### CI (amends ADR 0023)

A job `ddil` runs `cargo xtask ddil`, the whole in-process matrix over three seeds
and the sweep, on pull requests and on pushes to main, with nextest, and keeps
`target/verify/ddil` as an artifact. The job `ddil-netns` installs nftables beside
netem.

### Determinism (amends ADR 0023, What the runs found)

coordination-node's driver waits on four inputs: a closed handle, the engine's
timer, a command of the application and an event of the mesh. It took whichever
tokio chose at random when several were ready. A test that puts every publish and
creation on the 100 ms grid of the protocol's timers and plays one seed four times
gave different transcripts; the loads of the matrix keep off that grid, which is why
the test that plays one seed twice never saw it. The driver now takes, of the
inputs ready at once:

1. a closed handle: there are as many as the application dropped, so the branch
   cannot be ready for ever, and closing first means nothing is handed to a watcher
   that is gone;
2. the engine's timer: `handle_timeout` does everything due at that time, so the
   branch is ready once a deadline; a deadline that stayed due would hang
   coordination-sim's simulations, which call the engine the same way;
3. a command and a mesh event, the one the driver did not take last first. Either
   can be ready for ever, an application that never stops calling or a mesh under
   load; strict order would starve the other, and the mesh's timers run only while
   its `next` is awaited. Taking them in turn starves neither, and the order is a
   function of what came before.

The server of typed tasks takes a finished handler before the next offer: there are
as many as it took offers. The TLS layer over raw channels takes a finished
handshake before the next raw channel, for the same reason. The test plays one seed
four times with commands on the grid and fails without the order.

### Considered and not chosen

- **Bounds as the larger of the two terms.** Breaks L2 on `disrupted-1s` by its own
  measure; the sum is what ADR 0023 wrote.
- **Separate bounds for the netns run.** V2 would then compare different rows. The
  bounds hold the netns figures there are; if CI shows one that does not, it is a
  finding of V2 for the owner, not a looser number.
- **No limit on netem.** Its default of 1 000 packets also drops nothing at these
  rates; a stated limit says why it is large enough.
- **Bounding V1 on a periodic contact by the contact and its period.** It would have
  turned the one task that needed two contacts of `intermittent-5-30` into a pass,
  and hidden the fault of the runtime ADR 0034 found behind it.

## Consequences

- `cargo xtask ddil` fails when a bound breaks, like any other row. A change that
  makes the mesh slower on a profile turns a row from met to unmet there.
- Every row of the in-process run is expected met or not exercised. V1 on
  `intermittent-5-30`, in `partition-120s` with seed 2, was unmet (a task created
  out of contact was seen running two contacts later, 30 991 ms from the first) until
  ADR 0034 found the cause in the static redial backoff, not in the contact. The
  sweep, on clear links with a contact every 60 s and no partition, carries every
  task from a contact of 2 s.
- L7, L8 and N6 have checkers and expectations and have not yet run: the first CI
  run of `ddil-netns` confirms their bounds and the lines of `lossy-100ms`,
  `beacon-loss-50` and `limited-9k6`, or shows a finding. A row that differs there is
  not hidden by changing the expectation without the owner.
- The netns run grows by `limited-9k6` (two loads, 6 min), `lossy-100ms` and
  `beacon-loss-50` (2 min each) and the in-process play of every scenario; its job
  gets 60 minutes.
- Pull requests and pushes to main wait for the `ddil` job too, about 20 minutes of
  four cores.
- A transcript's condition line carries the delay, the publish interval and the
  losses, and a node process writes `memory` records. Older condition lines read as
  clear links.

## Enforced by

- The in-process checkers judge L2, N2, E5 and V1 against their bounds, and the
  netns ones L7, L8 and N6; `harness/ddil-expectations.txt` holds a line for each
  row and profile, and `cargo xtask ddil` and `cargo xtask ddil-netns` fail on a
  difference. The checkers' tests (`checker_tests.rs`) show each bound met, broken
  and not exercised.
- `cargo xtask ddil` runs in CI's job `ddil`; `cargo xtask ddil-netns` in `ddil-netns`.
- V2: `examples/ddil_process/v2.rs` and its tests; the harness fails on a difference.
- Determinism: `the_same_seed_gives_the_same_transcript_when_commands_meet_the_timers`
  in coordination-node's `ddil` test target, which `cargo xtask check` runs.
- That a bound is not loosened to get green is review (R-101).
