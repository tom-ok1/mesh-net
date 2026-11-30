# 0036: The netns run plays in CI in four shares, on the in-process run's cache

Status: proposed. Amends ADR 0023 (`cargo xtask ddil-netns` takes no arguments and
plays the whole netns run; CI gains a job that runs it) and ADR 0031 (the job
`ddil-netns` plays the whole netns run and gets 60 minutes).

## Context

The CI job `ddil-netns` plays the 11 cells of the netns run (a cell is a scenario
on a profile) one after the other in wall time, 120 to 240 s each, 1 702 s
declared. It took 31 to 34 minutes. On run 46369775527 the job took 1 882 s: 22 s
to build xtask, 2 min 13 s to build the examples `ddil_node` and `ddil_netns` from
nothing, 1 705 s to play the 1 702 s of cells and 5.2 s for the in-process replays
of V2 (ADR 0031). Nine tenths of the job is waiting for scenario time.

Its build never had a cache: rust-cache said `No cache found` in four runs. The job
keyed its cache by itself, rust-cache saves only when the job passes, and the job
has always failed on a verdict; a job that runs on pull requests only would also
save to the pull request's ref, which no other pull request reads.

Nothing in the harness needs every cell in one process. Each cell is judged alone
against the netns expectations, V2 plays and compares that one cell, and the
summary is the cells' lines joined. Only `summary.txt`, at the root of the report,
assumes one process.

## Decision

- The harness takes `--partition K/N` (1 <= K <= N): share K of N of the cells the
  other options select, dealt out in turn in the order of the run, cell `i` (from
  0) to share `i mod N + 1`, so the N shares together are every cell, each once,
  in order. A share that holds no cell exits with 2 (usage) and plays nothing: it
  would otherwise pass having judged nothing. Without `--partition` the harness
  plays what it played. With it the harness names the share and its cells first,
  on stderr and as the first line of `summary.txt`.
- `cargo xtask ddil-netns [--partition K/N]` reads K/N with the `parse_partition`
  of `cargo xtask simulations` and `cargo xtask ddil` (ADR 0032, ADR 0035), before
  it builds anything, and passes the share to the harness as `--partition K/N`,
  written from what it read. It is an argument, not an environment variable:
  the runner's `sudo` does not keep the environment that `sudo -E` asks for
  ("preserving the entire environment is not supported").
- A share's exit code is the whole verdict on its cells, so no job folds the
  shares, unlike the table of `cargo xtask ddil` (ADR 0035).
- `.github/workflows/ci.yml`, the job `ddil-netns`: four shares (`cargo xtask
  ddil-netns --partition K/4`), `fail-fast` off, on pull requests as before, 20
  minutes each. Each uploads its report as the artifact `ddil-netns-share-K`, so no
  share overwrites another's `summary.txt`; the failure step and the `chown` step
  run in each share as before. It restores the cache of the jobs `ddil-cells` and
  `ddil` (`shared-key: ddil`) and saves none (`save-if: false`): the examples are
  built in the dev profile from the dependencies those jobs build, and share 1 of
  `ddil-cells` saves that cache on pushes to main, where every pull request finds
  it.
- The report also holds, always, the link layer of every cell played on
  namespaces, beside its node logs: per namespace the neighbour table at the start
  and the end and every change of it between (`ip -ts -6 monitor neigh`), the
  qdiscs once a second (`tc -s qdisc show`), and the neighbour table's statistics
  and the ICMPv6, IPv6 and UDPv6 discard and error counters (`nstat`); per cell the
  wall time at which its clock read 0, and a digest that the failure step prints,
  changes to INCOMPLETE or FAILED listed before the routine PROBEs of a neighbour
  only UDP reaches. Why: on `limited-9k6` under the nominal load, links close as
  `dead` 4 s after the last frame from a peer that kept sending; a packet lost
  outside netem, perhaps while a neighbour is probed behind seconds of netem
  queue, is the suspect, nothing in the report could confirm or refute it, and a
  failed share is diagnosed from its artifact alone. The monitor and the sampler
  are processes of their own, started before the first node and stopped and
  reaped after the last one, and the snapshots are taken outside the cell's clock,
  so the player's thread does nothing for them while a cell plays; sampling from
  that thread every second was not taken (verdicts sit 0.5 to 0.7 s from their
  bounds). The wall times are in UTC: `date` and `ip -ts` stamp them with `TZ` set
  to it, and the harness reads the wall clock when the cell's clock starts and when
  it stops, for the clock file alone, an exception to R-001 that labels a
  diagnostic and decides nothing.
  A diagnostic that cannot run is one line on stderr and never fails a cell.

The four shares, in declared seconds:

| Share | Cells | Declared |
|-------|-------|---------:|
| 1 | `nominal` on `clear`, `limited-9k6`, `denied-120s` | 480 s |
| 2 | `restart` on `clear`, `light` on `limited-9k6`, `nominal` on `lossy-100ms` | 490 s |
| 3 | `nominal` on `limited-64k`, `disrupted-250ms`, `beacon-loss-50` | 372 s |
| 4 | `light` on `limited-64k`, `nominal` on `intermittent-5-30` | 360 s |

The deal does not weigh durations, and need not: three cells take 240 s and eight
120 to 132 s, so of any four shares one holds two of the 240 s cells, or one and
two others, or at least five others. No partition into four has a longest share
under 480 s; the deal's is 490 s.

Four shares, not more or fewer. Dealt the same way, three shares have a longest
share of 612 s, five 480 s and six 360 s; but CI's wall time is already decided by
the shares of `simulations`, 14 to 19 minutes, and every share adds a runner's
setup and build to the minutes the repository pays for, being private. Four is
also what `simulations` and `ddil-cells` use.

Not taken:

- Several cells at once on one runner. Verdicts sit 0.5 to 0.7 s from their bounds
  on a sample grid of 1 s, and nothing yet shows that the load of other cells
  leaves them there.
- Not playing every cell on every pull request (some on main or nightly). It
  would weaken what ADR 0023, ADR 0028 and ADR 0031 make CI check; that is the
  owner's decision, not this one.
- Shorter scenarios. A scenario's length follows from its load and from its
  profile's last fault and the 90 s of settling after it (`profiles::AFTER`); a
  shorter one checks less.

## Consequences

- A share should take its setup and build, at most 490 s of cells and under a
  second of V2 per cell: about 11 minutes instead of 31 to 34, if the cache
  restores. Not yet measured on a runner.
- Four runners per pull request instead of one; the minutes grow by three more
  setups and builds.
- Four artifacts, `ddil-netns-share-1` to `-4`, where there was one, `ddil-netns`.
  Each holds its share's `summary.txt`, transcripts, tables and node logs, and
  each cell's link-layer record, some hundreds of KiB a cell, most of it the
  qdisc samples.
- Four checks, `ddil-netns (1)` to `ddil-netns (4)`, where there was one,
  `ddil-netns`: a branch rule that requires the check by name must name the four.
- A cell added to the run lands in some share with no change here. When a share
  nears its 20 minutes, add a share; the number of shares is a figure of CI.
- Locally, shares played one after another into one `--report` directory keep
  their cells' files apart, but each writes `summary.txt` over the last.
- When no cache matches, a share builds from nothing, as the job did.

## Enforced by

- The harness's tests (coordination-node's example `ddil_netns`):
  `the_shares_of_the_run_deal_its_cells_out_in_turn_each_once_in_order`,
  `a_share_of_the_cells_the_filters_select_is_never_empty`,
  `a_partition_is_k_of_n_from_one`,
  `a_share_is_k_of_n_from_one_and_without_one_every_cell_plays` and
  `a_share_that_holds_no_cell_is_a_usage_error_and_plays_nothing`.
- The link layer's record: `the_record_runs_these_commands_in_each_namespace`
  (the command lines), `a_recording_writes_its_files_and_leaves_nothing_running`,
  `a_diagnostic_that_ignores_sigterm_is_killed` and
  `a_recording_dropped_mid_cell_kills_what_it_started` (with stand-ins for `ip`,
  `tc` and `nstat`), and the digest's tests on hand-made output of those tools.
  Nothing runs the real commands but a share on a runner.
- xtask unit tests `the_netns_run_takes_a_share_or_nothing`,
  `a_share_of_the_netns_run_reaches_the_harness_as_an_argument_after_sudo`,
  `the_netns_harness_gets_its_node_and_report_and_sudo_when_asked` and
  `a_share_is_written_as_it_is_read`, and ADR 0032's
  `a_share_of_the_simulations_is_k_of_n_and_nothing_else` for K/N.
- `.github/workflows/ci.yml`: the job `ddil-netns`. Nothing checks that the shares
  stay balanced or that the cache restores but the jobs' timeouts and logs.
