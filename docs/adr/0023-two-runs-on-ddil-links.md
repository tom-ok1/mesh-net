# 0023: Two runs that check the promises on DDIL links

Status: proposed, implemented in part. Designs the two runs of ADR 0019, Verification,
and settles what its "Not decided here" leaves open about them. Amends ADR 0015 (the
in-memory radio gains shaping and a seed), ADR 0018 (a process comes back, as an
example), ADR 0019 (which run checks which row) and ADR 0020 (what the gates run).
"Built so far" says what exists, what building it changed and what the first runs
gave.

## Context

ADR 0019 lists what each part promises on links that are denied, disrupted,
intermittent and limited, and ADR 0021 implements the rows that needed a protocol.
Every row that ADR 0021 implements has a test, by hand-fed frames, in the two
simulators, or with nodes in one process over the in-memory link. None of those
tests runs on a link that is slow, late or comes and goes on a schedule:

- messaging-sim and coordination-sim run the sans-IO state machines. They have no
  writer queue, so they cannot show what a low rate does (ADR 0019, Context).
- messaging-link-memory has a table of which stations are in range, and nothing
  else. Its channels are unbounded and instant.
- Nothing runs nodes as separate processes since ADR 0018, and discovery over real
  interfaces is tested on macOS only.

So the rows whose bound is open (L2, L5, L7, L8, N2, N6, E5, V1) have no checker,
and no row has been seen to hold end to end under a DDIL condition.

The owner decided on 2026-11-28: both runs are built; the in-process run is what an
agent runs as a skill and shows the promises hold end to end, the netns run shows
them on what production is made of and runs in CI on pull requests; the link
figures and the load below are the ones to start with; the netns run starts an
example of coordination-node; rows the code does not meet are carried in a table of
expectations; a small part of the in-process run joins `cargo xtask check`.

## Decision

### One scenario, two runs

A scenario is data: the nodes and their links, the condition on each link over
time, what each application does and when (subscribe, publish and republish an
entity, create a task, take it, report progress, end it, cancel it, restart a
node). A run plays a scenario and records a transcript: for every node, what its
application saw and when (entity changes, task offers and changes, lost), and at
the end and at fixed steps its tasks, its entities, `messaging_status()` and
`counters()`.

A checker reads a transcript and gives one verdict for one row of ADR 0019. It
sees what an application sees and nothing of the protocol's internals. The same
scenarios and the same checkers serve both runs; only what plays the scenario
differs.

| | In-process run | Netns run |
|---|---|---|
| A node | `coordination_node::start_on` over the in-memory radio, in one process | one process per node, `coordination_node::start`, in a Linux network namespace |
| A link | a radio channel shaped by the `Air` | a veth pair between the two namespaces, shaped by the kernel (`tc netem`) |
| Time | tokio's paused clock: a partition of ten minutes costs no wall time | wall time: scenarios are minutes long |
| Repeatable | a run is a function of its seed: the same seed gives the same verdicts | no: a verdict has to hold on every run, so its bounds are loose |
| Runs | part in `cargo xtask check`; all of it by `cargo xtask ddil`, which the skill uses | `cargo xtask ddil-netns`, in CI on pull requests |
| Shows | the promises hold end to end under each condition, and the open bounds | the same on real QUIC, real multicast and separate processes |

### Shaping the in-memory radio (amends ADR 0015)

`Air` gains, per ordered pair of stations, a shape:

- a delay and how much it varies;
- a rate in bits per second, and how many bytes may wait: a sender whose channel
  is full waits, which is what fills a writer queue above it (ADR 0019, L4 to L6);
- a stall: for a time nothing arrives and nothing is lost;
- a share of beacon datagrams that are lost.

A channel stays reliable and ordered (L11): a shape delays, never drops or
reorders. Coming in and out of range stays `set_range`; a schedule of contact is a
scenario calling it. Delay, rate and stall use tokio's clock, so they follow paused
time. What varies is drawn from a seed given to `Air`.

ADR 0015 said of the radio: "It is not a simulator: it has no seed and no modelled
clock." It now has a seed and follows the clock of the runtime it runs in. It still
models no protocol: the real messaging-proto, messaging-runtime and link security
run on top of it.

### Conditions and load

Every scenario runs once on clear links, as the control, and once per condition.

| Condition | Profile | The links |
|-----------|---------|-----------|
| Limited | `limited-9k6`, `limited-64k` | 9 600 and 64 000 bit/s each way |
| Disrupted | `disrupted-250ms`, `disrupted-1s` | 250 ms and 1 s each way, varying by a fifth; a stall of 2 s, and of 8 s (below and above the dead interval of 4 s) |
| Intermittent | `intermittent-5-30`, `intermittent-30-300` | in range 5 s in every 30 s, and 30 s in every 300 s |
| Denied | `denied-120s`, `denied-10min`, `denied-heard` | a partition of 120 s and of 600 s, then contact; a pair that hears each other's beacons and cannot open a channel |

The load is five nodes in a line. Each publishes one entity of 200 bytes once a
second with a lifetime of 10 s, and subscribes to every entity. Every 10 s one node
creates a task of 100 bytes with a lifetime of 60 s for another node's entity; the
owner's agent takes it, reports three times and ends it. That is the nominal load.
The light load is a tenth of it: at 9 600 bit/s the nominal load is above what a
link carries, the light one below. These figures are a start, not a claim about a
radio; a profile is one line to change.

### Which run checks which row (amends ADR 0019, the Checked column)

A checker sees what an application sees. ADR 0019 named a run for rows that only
the protocol's internals show; those stay with the tests of ADR 0021 and of the
ADRs before it, and no run checks them again.

| Row | What the checker reads from the transcript | Run |
|-----|--------------------------------------------|-----|
| L1 | after contact returns, each end lists the other adjacent again | both |
| L2 | the time from contact to adjacency | both, measured |
| L4 | under the nominal load on a limited link, `publishes_dropped` rises and no adjacency is lost | both |
| L5 | under the light load on a limited link, no adjacency is lost and no link ended at a full queue | both |
| L6 | `links_ended_full_queue` rises only where a link carried more requests than it could | in-process |
| L7, L8 | the time to adjacency with loss and delay on the path, and with beacons lost | netns, measured (not built) |
| N1 | once links settle, every node lists every other reachable | both |
| N2 | the time N1 takes | both, measured |
| N4 | a node stopped and started again is reachable again and its tasks and entities flow | both |
| N6 | the memory of each process stays under a limit | netns, measured (not built) |
| N9, N10, N11 | through T4 and T6: a task created with no route, or whose route changed, ends DONE or lost by its lifetime, never neither | both |
| N14, N15 | through T7 | both |
| N16 | through T1: a detail never goes back | both |
| D1, E2 | a node holds no entity it neither publishes nor subscribes to | both |
| E1 | the versions a subscriber sees of one owner only rise | both |
| E4 | once faults stop, after the owner's next publish every subscriber with a path holds its last version | both |
| E5 | the time E4 takes | both, measured |
| E6 | two nodes publishing one id: every subscriber settles on the lower `NodeId` | in-process |
| T1 | at the author a task's state and detail never go back, nothing after DONE | both |
| T2 | an agent is offered a task at most once per run of its node | both |
| T4 | a creation with the owner out of reach succeeds and the task is PENDING | both |
| T6 | contact inside the lifetime: the task ends DONE at both ends | both |
| T7 | an owner out of reach for 60 s, or restarted: lost at the author, and reported again by a later Status | both |
| V1 | on an intermittent link, the shortest contact in which a task goes from creation to its first Status | both, measured |
| V2 | the verdicts of the two runs on the same scenario are the same | both |

Left to the tests that exist, because an application cannot see them: L3, L11, L12,
L13, L14, N3, N5, N8, N12, N17, N18, D2, D3, D4, E3, E7, T3 and T10.

### Expectations

`harness/ddil-expectations.txt` says, for each row and profile, what the run is
expected to give, one line each: `met`, `not-exercised` with why the profile cannot
show the row, or `unmet` with the ADR that owns the row and what was seen. It is
the worst verdict over every scenario and three seeds. A run fails when a verdict
differs from its expectation, either way: a row that stops holding, and a row
marked `unmet` that now holds, which is fixed by editing the table. So a row the
code does not meet is not hidden and does not keep the gate red, and no checker is
weakened to pass (AGENTS.md).

A run of fewer than three seeds is a part of that matrix and is compared as one: a
row expected `met` may be met or not exercised, a row expected `not-exercised` only
not exercised, and a row expected `unmet` may be anything, because the seed that
breaks it may not be among those played. Three seeds or more are compared exactly.

A row whose bound is open has no verdict yet. The run measures it and writes the
number into the transcript; the number is then proposed as an amendment to
ADR 0019 and becomes the bound the checker enforces.

### The in-process run

- The scenarios, the transcript and the checkers live in coordination-node's
  tests, the only place that may name both `CoordinationHandle` and the in-memory
  radio (R-017).
- A part of it, the nominal load with one seed on the control and on one profile of
  each condition, is an ordinary test and so runs in `cargo xtask check` at every
  commit. The other cells of the matrix are ignored tests.
- `cargo xtask ddil [--seeds N]` runs every scenario on every profile over three
  seeds unless told otherwise, the ignored cells included, writes each transcript
  and a table of row by profile to `target/verify/ddil/`, and compares the table
  with the expectations. It also writes the expectations the run would give, to
  copy when a difference is a decision and not a fault.
- A failure names its scenario, profile and seed, which reproduce it.
- A project skill, `.claude/skills/verify-mesh`, tells an agent how to run it, read
  the table and find the transcript of a row; its feature map lists the scenarios
  as an application sees them.

### The netns run (amends ADR 0018)

- The node is an example of coordination-node, `examples/ddil_node.rs`: a process
  that starts a node with `start(Config)`, reads one command a line on stdin and
  writes one event a line on stdout, bodies opaque. ADR 0018 said "The repository
  ships no binary"; an example is built for this run and shipped to nobody. It is
  not the HTTP interface of docs/roadmap.md.
- A harness, a second example of coordination-node, `examples/ddil_netns.rs`,
  makes one namespace per node and one veth pair per link, applies a profile with
  `tc netem`, starts one process per node, plays the scenario over their stdin and
  reads the transcript from their stdout. Stopping it removes what it made, and
  `--cleanup` removes what a crashed run left. It is an example and not an
  integration test because it has to be started as root with arguments, and it
  takes the scenarios, the checkers and the expectations from the tests' modules
  by path, so there is one copy of each. With `--local` it plays the clear control
  on loopback on any system, which shows the processes and the player work where
  namespaces cannot be made.
- `cargo xtask ddil-netns` builds the example and runs the harness. It needs
  Linux and the right to make namespaces. On a Mac it runs in a privileged
  container; the command to start one is in the skill.
- CI gains a job on pull requests that runs it. The first step of the work is to
  show that the runner has `netem`; if it does not, the job installs the kernel's
  extra modules.
- It plays the scenarios that fit in a few minutes of wall time: the clear control,
  `limited-64k`, `disrupted-250ms`, `intermittent-5-30`, `denied-120s`, and the
  restart of a node. Its bounds are loose enough to hold on a shared runner.

### Order of work

1. Side by side:
   - messaging-link-memory: shapes and the seed, with tests of the radio alone
     (order kept under delay, a full channel makes the sender wait, a stall, the
     rate);
   - coordination-node tests: the scenario, the transcript, the checkers and the
     clear control, on the radio as it is.
2. The profiles, the full matrix, the expectations and `cargo xtask ddil`; the part
   that joins `cargo xtask check`. The open bounds are measured.
3. Side by side with 2: the example node, the netns harness, `cargo xtask
   ddil-netns` and the CI job.
4. The skill and its feature map, run once end to end by an agent.
5. An amendment to ADR 0019 with the measured bounds, and V2 across the two runs.

### Considered and not chosen

- **Adding the conditions to messaging-sim.** It has no runtime, so no queue: the
  rows about a limited link could not fail there.
- **A new crate for the scenarios and the node.** It would be one more member that
  names both layers. The tests and an example of coordination-node already may.
- **A decorator crate around any `RawTransport`.** It could shape QUIC too, but
  nothing needs that: the kernel shapes the netns run. The radio is where the
  table of range already lives.
- **Checkers that read the protocol's state.** They would be the simulators' tests
  again. These runs exist to show what an application gets.
- **Failing the gate on every unmet row.** The gate would be red until the
  protocol is changed, and a red gate hides the next failure.
- **Dropping messages in the radio.** A link is reliable while it is up (ADR 0002).
  Loss below it shows as delay, a lower rate or a link that ends, and those are
  what a shape gives.

### Not decided here

- The bounds themselves: they follow the measurements.
- Conditions that differ by direction, and more than one bearer between two nodes.
- Whether the example node grows into the HTTP interface.
- What to do about a row that turns out unmet. Each gets its own decision.

## Built so far

Steps 1 to 4 of the order of work are built. Step 5 is proposed below and waits
for the owner.

### What building it changed

- **The radio's clock.** messaging-link-memory reads tokio's clock and sleeps in
  its own `sys.rs`, the third file that may (R-001, R-002, docs/rules.md), with two
  lint exceptions the owner added to `harness/expect-baseline.toml`. It spawns no
  task: a sender waits while as many bytes wait as the shape allows, and a receiver
  sleeps until a frame's arrival.
- **The expectations are lines, not TOML**, and have a third verdict,
  `not-exercised`, with the reason (Expectations, above). Without it a profile that
  cannot show a row would read as met.
- **`denied-heard` is not played.** The radio gives range to beacons and channels
  together; a pair that hears and cannot connect needs a new feature of it. The
  table says so under "Not played".
- **The netns links are veth pairs between namespaces**, not ports of a bridge: the
  load is a line, so a link is a pair. A direction is one `netem` qdisc (delay,
  rate, limit); a stall is a loss of every packet for its time; out of range is
  the link set down. `netem` cannot lose beacons only, so L8 has no profile.
- **The harness is an example**, and has two more players: loopback (`--local`)
  and the in-process player (`--in-process`), which puts the verdicts of the two
  runs side by side for V2.
- **What a seed fixes.** The same seed gives the same events at the same times
  and so the same verdicts. Task ids and entity versions differ from run to run
  (a version comes from the wall clock), and the test that plays one seed twice
  compares transcripts with both masked. A failure is found again by its time
  and nodes, not by an id.
- **`cargo xtask ddil-netns` takes no arguments** and plays the whole netns run;
  one scenario is played by starting the harness.
- **Not built:** L7, L8 and N6 in the netns run; the comparison of V2 as a check
  that fails; the bounds as verdicts.
- **Not yet run:** the CI job on a runner. The whole netns run has been played in
  a privileged container on a Mac (below).

### The first table (in-process, 3 seeds, 6 scenarios, 18 runs a profile)

Every row is met or not exercised on every profile, except on `limited-9k6`:

| Row | Runs that broke it | What was seen | Owner |
|-----|--------------------|---------------|-------|
| T2 | 1 of 18 | a Create that waited in a backlog past its lifetime of 60 s was handed to the agent again at 99 s, after the owner had forgotten the task (first handed at 33 s) | ADR 0011 |
| T6 | 11 of 18 | the owner ended a task; the author listed the owner reachable and had not seen the end 45 s later. RUNNING arrived 41 s late. No adjacency was lost and nothing was dropped | ADR 0021 |
| L4 | 15 of 15 under the nominal load | no publish was ever dropped: the writer queue of 1 024 frames never filled, and the delay of an entity grew instead (E5 up to 27 s) | ADR 0005 |

ADR 0019 expected L5 to be unmet. It is met on both limited profiles: under the
light load no adjacency was lost and no link ended at a full queue.

Not exercised, and why: N1 and E4 on `intermittent-5-30`, and E6 on both
intermittent profiles, because no contact lasts the 45 s the checkers give links
to settle; L4 where no link is slower than the load, and L5 where no link has a
rate; L6 on a limited link unless `links_ended_full_queue` rises.

### The measures, and the bounds proposed for ADR 0019

Milliseconds, the median and the worst of the runs with an instance. A node's
status is sampled once a second, so a figure is good to a second. Adjacency was
seen within 0.5 s of contact on `limited-64k` and only after it on `clear`, with
contact at the same instant in both; why is not known (the phase of a node's
beacon or hello timer is the guess), and it is inside that second.

| Row | clear | limited-64k | limited-9k6 | disrupted-250ms | disrupted-1s |
|-----|-------|-------------|-------------|-----------------|--------------|
| L2, contact to adjacency | 1 492 / 1 492 | 492 / 492 | 1 492 / 2 492 | 2 492 / 2 492 | 7 492 / 7 492 |
| N2, the last fault to every node reachable | 1 501 / 1 501 | 1 501 / 1 501 | 3 501 / 22 492 | 2 492 / 3 492 | 16 492 / 18 492 |
| E5, the last fault to every subscriber holding the owner's next version | 1 403 / 10 403 | 1 607 / 10 607 | 11 765 / 26 697 | 3 077 / 11 124 | 16 670 / 24 498 |
| V1, contact to the author's first sight of RUNNING or DONE | 991 / 991 | 611 / 747 | 7 379 / 53 387 | 3 617 / 4 819 | 14 351 / 15 053 |

The worst E5 near 10 s on fast links is the light load, whose owners publish
every 10 s: E5 is one publish interval and the path's delay. On five nodes in a
line a contact of 2 s carries a task from creation to its first Status on clear
links (the sweep of 2 to 30 s of contact in every 60 s; none missed a task).

Proposed, as the figures ADR 0019 leaves open. They are what three seeds on five
nodes in a line gave, with a margin, and not a model of the protocol:

| Row | Bound | Holds on |
|-----|-------|----------|
| L2 | 5 s and six times the one-way delay | every profile played, in both runs |
| N2 | 5 s and twenty times the one-way delay | every profile but `limited-9k6` |
| E5 | one publish interval, 3 s and twenty times the one-way delay | every profile but `limited-9k6` |
| V1 | a contact of 5 s carries a task on clear links | the sweep, with a margin over the 2 s seen |

`limited-9k6` gets no bound for N2, E5 and V1 until T6 and L4 are decided: what it
shows there is a backlog, not a figure of the protocol.

### The two runs side by side (V2)

The netns run played its seven scenarios once, seed 1, in a privileged container:
the nominal load on `clear`, `limited-64k`, `disrupted-250ms`, `intermittent-5-30`
and `denied-120s`, the restart on `clear`, the light load on `limited-64k`. Every
verdict was the expected one. The in-process player played the same seven
(`--in-process`), and all sixteen rows have the same verdict in both runs on all
seven. Only the measures differ, in milliseconds:

| Scenario on profile | Measure | In-process | Netns |
|---------------------|---------|------------|-------|
| nominal on `clear` | N2, E5 | 1 501, 1 403 | 2 499, 3 002 |
| restart on `clear` | N2, E5 | 492, 994 | 2 490, 2 995 |
| nominal on `limited-64k` | N2, E5 | 1 501, 2 218 | 3 499, 3 344 |
| light on `limited-64k` | N2, E5 | 1 501, 10 607 | 2 500, 10 632 |
| nominal on `disrupted-250ms` | E5 | 2 871 | 3 515 |
| nominal on `intermittent-5-30` | L2, V1 | 1 492, 1 991 | 3 492, 4 028 |
| nominal on `denied-120s` | E5 | 2 394 | 3 095 |

Processes over QUIC and multicast discovery are later than the radio by 1 to 2 s.
The proposed bounds hold in both runs; the bound of L2 is 5 s and not 3 s because
of the 3.5 s the netns run took on `intermittent-5-30`. This is one seed and one
play of a run that is not repeatable.

### What the runs found beyond the rows

Each is a decision of its own (Not decided here):

- A task that outlives a partition longer than the grace period and the retention
  (60 s and 60 s) is forgotten by its author, and its outcome never arrives.
- After a heal the Create is sent again before the Cancel, so a cancelled task is
  offered to the agent for an instant.
- A restarted node is heard on a channel only once its new LSA arrives, up to
  `lsa_refresh_ms` (30 s).
- A merge of two partitions can report a node restarted twice.
- coordination-node's driver picks among ready events at random
  (`tokio::select!` without `biased`), so the same seed could give another
  transcript when two of a node's events are ready at once. The test that plays
  one seed twice has given the same transcript every time so far; the in-process
  player orders its own events, and the driver's are not its to order.

## Consequences

- messaging-link-memory depends on tokio's `time`. A test that uses a shape has to
  run under paused time or wait in earnest.
- `harness/`, `xtask/` and `.github/` change (the expectations, two commands, a CI
  job). They are owned files (CODEOWNERS).
- The netns run cannot run on macOS without a Linux virtual machine, and needs
  rights a sandbox does not give.
- The netns run is not repeatable. A failure there is first reproduced in the
  in-process run on the same scenario; if it cannot be, the in-process model of a
  link is wrong (V2) and is fixed before the protocol is.
- Pull requests take longer by the netns job.
- An example that reads commands is one more thing that follows every change of
  coordination-node's interface, which is why ADR 0018 removed meshd. It is kept
  small and has one user.
- The figures of the profiles are not measurements of a radio. A verdict says the
  mesh holds on the profile, not in the field.

## Enforced by

Built, except where "Built so far" says otherwise:

- `cargo xtask check` runs the part of the in-process run that is an ordinary test.
- `cargo xtask ddil` and `cargo xtask ddil-netns` fail on a verdict that differs
  from `harness/ddil-expectations.txt`.
- The CI job runs the netns run on pull requests.
- That a profile's figures are sensible, and that the rows left to other tests stay
  tested there, is review.
