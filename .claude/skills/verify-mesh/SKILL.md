---
name: verify-mesh
description: Check end to end what the mesh promises on DDIL links (docs/adr/0019), by playing the scenarios of docs/adr/0023 in one process over shaped in-memory links or as processes in Linux network namespaces, and reading the table of row by profile. Use after a change to messaging or coordination behaviour, when asked whether a promise holds on a slow, late, intermittent or denied link, or to reproduce a verdict.
---

# verify-mesh

Two runs play the same scenarios and judge them with the same checkers. A checker
reads only what an application saw (the transcript) and gives one verdict for one
row of docs/adr/0019.

| | In-process run | Netns run |
|---|---|---|
| Command | `cargo xtask ddil [--seeds N]` | `cargo xtask ddil-netns [--partition K/N]` |
| Where | anywhere, paused time, minutes | Linux as root; on a Mac in a privileged container |
| Repeatable | yes: the same seed gives the same events at the same times | no |
| Use it | first, and for every question | to confirm on real QUIC, discovery and processes |
| CI | jobs `ddil-cells` (four shares) and `ddil` (the table), on pull requests and pushes to main | job `ddil-netns` (four shares, an artifact `ddil-netns-share-K` each), on pull requests |

Start with the in-process run. Go to the netns run when the question is about
sockets, discovery or separate processes, or when a pull request needs it.

## The in-process run

    cargo xtask ddil --seeds 1     # a quick look, a part of the matrix: 2 to 3 minutes
    cargo xtask ddil               # the whole matrix, 3 seeds

It exits 0 when every verdict is the one `harness/ddil-expectations.txt` expects,
and prints the table. It clears and writes `target/verify/ddil/`:

- `table.md`: row by profile, the worst verdict over scenarios and seeds, as
  `unmet k/n` when k of n runs broke the row; the measures (L2, N2, E5, V1, and
  L7, L8, N6 where the netns run gives them) as min / median / max in milliseconds,
  N6 in KiB; the V1 sweep of contact lengths; the differences from the
  expectations.
- `<profile>/<scenario>-<seed>.transcript`: what every node's application saw.
- `<profile>/<scenario>-<seed>.table`: that one run's verdicts, and why a row is
  unmet.
- `<profile>/<scenario>.cell`: the verdicts and measures of every seed, one a
  line; `table.md` is folded from these.
- `intermittent-<n>-60/`: the runs of the V1 sweep (in range n s in every 60 s).
  They are not profiles of the matrix.
- `expectations.proposed.txt`: the expectations this run would give.

One cell alone, with its files (the test is `cells::<profile>_<scenario>`, dashes
as underscores; needs cargo-nextest):

    MESH_DDIL_REPORT=1 MESH_DDIL_SEEDS=3 cargo nextest run -p coordination-node \
      --test ddil --run-ignored all -E 'test(=cells::limited_9k6_partition_30s)'

It rewrites that cell's files and leaves `table.md` as the last `cargo xtask ddil`
wrote it.

CI splits the run (docs/adr/0035): each of four jobs plays a share of the cells,
and one job folds the files of all four into the table. The same locally:

    cargo xtask ddil --partition 2/4   # share 2 of 4 of the cells; clears nothing, no table
    cargo xtask ddil --table           # the table of the cells in target/verify/ddil

A cell whose file is missing is a difference of the table, so the table of a
share that did not play fails. The table folds whatever cell files are there, old
ones too: clear `target/verify/ddil/` before playing the shares into it. The
`ddil` artifact of CI holds the same files as a local run.

### Reading a verdict

- `met`: the row was exercised and held.
- not exercised (`-` in `table.md`, `not exercised` in a `.table`, `not-exercised`
  in a `.cell` and in the expectations): the scenario or profile cannot show the
  row. It is not a pass. The expectations say why for each.
- `unmet`: the row broke. The `.table` of the run says at which node and time;
  open the `.transcript` at that time. Its lines are
  `<ms> <node> <what> key=value…`: `call` (what the application asked and the
  answer); `task-offered`, `task-changed`, `task-cancel-requested`, `task-lost`
  and `entity-changed` (what it was told); `status`, `counters`, `task` and
  `entity` (what it holds, sampled every second); `mark-…` (a fault or a condition
  starting).
- L2, N2, E5, V1, L7, L8 and N6 are bounds (docs/adr/0031): each has a verdict,
  every instance within the bound of the run's condition, and a measure, the worst
  instance. The bounds, `Bounds` in `checkers.rs`, are sums: L2 5 s and six times
  the one-way delay; N2 5 s and twenty times the delay, on a link of 9 600 bit/s or
  slower 12 s (docs/adr/0041); E5 one publish interval, 3 s and twenty times the
  delay, on such a slow link one publish interval and 10 s; V1 5 s and twenty times
  the delay, 12 s on such a slow link; on a path that loses packets or beacons N2
  and E5 get the bound of L7 or L8 on top. L7 is
  L2's bound and four announce intervals, L8 eight announce intervals, N6 64 MiB
  a process. The V1 sweep also has a verdict, the line `intermittent-5-60 V1` of
  the expectations: a contact of 5 s carries every task on clear links.

### When the run fails

A failure names the scenario, the profile and the seed. The same three give the
same events at the same times again. Task ids and entity versions differ from run
to run, so find a task in a new transcript by its time, author and owner, not by
an id quoted from an old one.

1. A row expected `met` is `unmet`: a regression. Reproduce the cell, read the
   transcript, write a failing test in the crate that owns the behaviour, fix it
   there. Do not edit the expectations.
2. A row expected `unmet` is now `met` over 3 seeds: the code got better. Say so,
   and change that line of `harness/ddil-expectations.txt`; the file is owned
   (CODEOWNERS), so the change is the owner's to accept.
3. Never change a checker, `SETTLE`, `SLACK`, a bound or an expectation to get
   green (AGENTS.md). If a checker looks wrong, stop and say why. A bound that
   breaks is a regression of time, read as 1.

Five cells (the nominal load with one seed on `clear`, `limited-9k6`,
`disrupted-1s`, `intermittent-5-30`, `denied-120s`) are ordinary tests and run in
`cargo xtask check`. A run of fewer than 3 seeds is compared as a part of the
matrix: a row expected `unmet` may then be anything, so such a cell passes while
its `.table` shows the row unmet.

## The netns run

On Linux, as root or with `sudo`:

    cargo xtask ddil-netns

The command plays every cell (a scenario on a profile), or with `--partition K/N`
share K of N of them, dealt out in turn (docs/adr/0036); CI plays four shares, each
the whole verdict on its cells. For one scenario or profile, start the harness it
builds (`--help` lists every option, `--partition` among them):

    cargo build -p coordination-node --example ddil_node --example ddil_netns
    target/debug/examples/ddil_netns --list
    sudo -E target/debug/examples/ddil_netns --node target/debug/examples/ddil_node \
      --profile clear --scenario nominal

On a Mac, in Docker (a privileged container; the build goes to `target/linux` so
it does not mix with the Mac's):

    docker run --rm --privileged -v "$PWD":/src -w /src \
      -e CARGO_TARGET_DIR=/src/target/linux -v mesh-net-cargo:/usr/local/cargo/registry \
      rust:1-bookworm bash -c 'apt-get update -qq && apt-get install -y -qq iproute2 \
      && (rustup show active-toolchain || rustup toolchain install) \
      && cargo xtask ddil-netns'

Docker needs to run outside the agent's sandbox; ask before starting it.

It makes one namespace per node (`mddil-<pid>-n<i>`), one veth pair per link, a
`tc netem` qdisc per shaped direction and, where beacons are lost, an nftables
rule in the receiver's namespace, starts one `ddil_node` process per node and
plays in wall time: a scenario of 120 s takes 120 s. A run needs netem only for
a profile that shapes with it and nftables only for `beacon-loss-50`: `clear` and
`beacon-loss-50` play where `tc ... netem` does not.

After each scenario it plays the same scenario, profile and seed with the
in-process player and compares the verdicts (V2): a verdict that differs fails
the run with exit code 1, the measures may differ. The in-process transcripts go
to `<report>/in-process/`. A profile the in-process player cannot give
(`lossy-100ms`, `beacon-loss-50`) is not compared, and `summary.txt` says so.

It compares its verdicts with the same expectations, reading a line
`netns:<profile> <row> …` in place of `<profile> <row> …`: the rows only it
exercises (L7, L8, N6) and the profiles only it plays. Reports go to
`target/verify/ddil-netns/` (`target/linux/verify/ddil-netns/` with the Docker
command above): `summary.txt`, then the same files as above, and each node's log.
Beside a cell's node logs, its link layer (docs/adr/0036), recorded on namespaces
only: `<scenario>-<seed>.n<i>.neigh.log` (node i's neighbour table at the start
and the end, and every change of it between, stamped with the wall time in UTC,
as every wall time of the link layer is),
`.n<i>.qdisc.log` (`tc -s qdisc show` once a second: sent, dropped, backlog),
`.n<i>.counters.log` (`ip -s ntable` and the ICMPv6, IPv6 and UDPv6 drop and
error counters of `nstat`), `.clock.log` (the wall time at which the cell's clock
read 0; the node logs and the transcript are on that clock) and `.link-layer.txt`,
a digest of them on the cell's clock, which CI prints when a share fails.
Under `sudo` they belong to root. Exit codes: 0 as expected, 1 a verdict differs,
2 usage, 3 not Linux, 4 the system cannot make namespaces or shape links (the
message names the missing module), 5 a scenario could not be played, 6 a node
failed, 130 interrupted.

- After a crash: the harness's `--cleanup`.
- Without namespaces (any system, clear links only): the harness's `--local`.
- The same scenarios by the in-process player, to put the verdicts of the two runs
  side by side: the harness's `--in-process`.
- A verdict that differs here is first reproduced in the in-process run on the
  same scenario, profile and seed. If it cannot be, the in-process model of a link
  is wrong, and that is fixed before the protocol (docs/adr/0023, V2).

## Feature map

What an application does in a scenario. Five nodes in a line, n0 to n4. Every
scenario but `light` runs on the nominal load. A scenario's own faults start after
the profile's have ended, on a whole 10 s; the times below are on `clear` and the
limited profiles, where that is 0.

| Scenario | What the applications do | Rows it adds |
|----------|--------------------------|--------------|
| `nominal` | each node publishes one entity of 200 bytes every second (lifetime 10 s) and subscribes to all; every 10 s a node creates a task of 100 bytes (lifetime 60 s) for another node's entity; the owner's agent takes it, reports three times, ends it | N1, E1, E4, T1, T2, T6, L6 |
| `light` | the same at a tenth of the rate | the same; L5 on `limited-9k6` |
| `partition-30s` | nominal; the link n2-n3 is out from 30 s to 60 s; n1 creates a task (lifetime 60 s) for n4's entity into the gap | L1, N9-N11, T4 |
| `partition-120s` | nominal; n2-n3 is out from 30 s to 150 s, past the 60 s grace; n1 has one task (lifetime 300 s, a report every 10 s) running at n4 across the gap and creates one into it | L1, N9-N11, T4, T7 |
| `restart` | nominal; n3 stops at 40 s and starts at 60 s while it owns a running task of n1 | N4, N9-N11, T7 |
| `shared-id` | nominal; n4 also publishes n0's entity id; n1 subscribes to two ids only | D1/E2, E6 |

L4 is judged in every scenario on the nominal load on `limited-9k6`, and L5 in
every scenario on `limited-64k`. L6 is judged wherever no link has a rate. The
measures: N2 and E5 in every scenario, L2 in the two partitions, V1 where a task
is created with no path to its owner.

| Profile | The links |
|---------|-----------|
| `clear` | the control |
| `limited-9k6`, `limited-64k` | 9 600 and 64 000 bit/s each way |
| `disrupted-250ms`, `disrupted-1s` | 250 ms and 1 s each way, varying by a fifth; one stall on every link at 40 s, of 2 s and of 8 s |
| `intermittent-5-30`, `intermittent-30-300` | in range 5 s in every 30 s, and 30 s in every 300 s |
| `denied-120s`, `denied-10min` | a partition of 120 s and of 600 s, then contact |

| `lossy-100ms` (netns only) | 100 ms each way varying by a fifth, 10% of the packets lost each way (L7) |
| `beacon-loss-50` (netns only) | half the beacons lost each way, at random, by nftables (L8) |

Not played: `denied-heard` (the radio cannot give a pair that hears beacons and
cannot open a channel). The netns run plays `nominal` on `clear`, `limited-64k`,
`limited-9k6`, `disrupted-250ms`, `intermittent-5-30`, `denied-120s`,
`lossy-100ms` and `beacon-loss-50`, `restart` on `clear`, and `light` on
`limited-64k` and `limited-9k6`. L7 and L8 are judged on the links a run starts
with and every return of contact; N6 on the peak memory (`VmHWM`) each node
process records with its samples.

Where things are: scenarios, profiles, checkers and the matrix in
`coordination/coordination-node/tests/ddil/`; the node and the harness in
`coordination/coordination-node/examples/`; the shaped radio in
`messaging/messaging-link-memory/`; the commands in `xtask/src/ddil.rs`.

## Report

Say which run, how many seeds, the exit code, and for every row that is not as
expected the scenario, profile and seed and the line of the transcript that shows
it. "It ran" is not evidence; the table and the reproducer are.
