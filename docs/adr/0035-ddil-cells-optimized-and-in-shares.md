# 0035: The cells of the in-process DDIL run build optimized and play in shares

Status: proposed. Amends ADR 0031 (CI's job `ddil` runs `cargo xtask ddil`, the
whole in-process matrix, in one job).

## Context

On the run of `4809b0a` the CI job `ddil` took about 30 minutes: 27 s to build and
1 783 s of tests. `cargo xtask ddil` plays 61 tests of coordination-node's target
`ddil` (the 54 cells of the matrix, the 6 of the V1 sweep and one check of the
part), three seeds each one after the other, then `cells::the_table`. The runner
has two cores (the repository is private), so two cells play at a time. Together
the cells were 3 557 s of one core; the six of `denied-10min` were 164 to 375 s
each, most others 10 to 70 s.

Two causes:

- The cells are bound by the CPU. Under paused time a partition of ten minutes
  costs no wall time, so a cell costs what its code costs to run, and coordination-
  node's code ran unoptimized. The dev profile builds dependencies at opt-level 3
  and, since `17d4f32`, the pure crates (model, messaging-wire, messaging-identity,
  messaging-proto, messaging-sim, coordination-proto, coordination-sim) at 2, for
  the 100-node simulations; coordination-node, messaging-runtime, messaging-node
  and the link crates at 0.
- One job of two cores plays every cell.

Four cells, three seeds, `--test-threads 2`, on a Mac, in seconds:

| Build | `denied_10min_partition_120s` | `v1_contact_30s` | `limited_9k6_light` | `clear_nominal` |
|-------|------:|------:|------:|------:|
| as on `4809b0a` | 117.9 | 29.2 | 17.1 | 9.6 |
| the whole workspace at opt-level 1 (`CARGO_PROFILE_DEV_OPT_LEVEL=1`) | 46.2 | 15.0 | 11.1 | 6.1 |
| the whole workspace at opt-level 2 | no faster than at 1 | | | |
| messaging-link, -link-memory, -link-tls, -link-quinn, -runtime, -node at 1 | 117.1 | 28.8 | 16.8 | 9.5 |
| those six and coordination-node at 1 | 45.8 | 14.9 | 10.9 | 6.0 |
| coordination-node alone at 1 | 46.3 | 15.0 | 10.9 | 6.1 |
| coordination-node alone at 2 | 43.7 | 14.5 | 10.7 | 6.0 |

The messaging crates' own opt-level does not matter; coordination-node's does, all
of it. The cells are tests of that package, so the player, the checkers and the
transcripts are compiled in it, and so is the generic code they instantiate:
messaging-runtime is generic over the link, and tokio's and futures' generic code
is compiled where it is instantiated.

What it costs to build, on the same Mac, every workspace crate's tests from
scratch with the dependencies built (`cargo nextest run --workspace --exclude
harness-canary --no-run`, as the gates do): 37.1 s with coordination-node at
opt-level 0, 54.8 s at 1, 58.4 s at 2. coordination-node has the most test targets
and the two examples of the netns run.

## Decision

- The dev profile builds coordination-node, its lib, tests and examples, at
  opt-level 1 (`[profile.dev.package.coordination-node]` in `Cargo.toml`), as it
  builds the pure crates at 2. Level 1 has nearly all of 2's gain for less build
  time. Debug assertions and overflow checks stay on, and the
  cells play in paused time, where the speed of the code moves no event; the table
  at opt-level 1 is every verdict as expected.
- `cargo xtask ddil [--seeds N]` does what it did: it clears `target/verify/ddil`,
  plays every cell, then the table. Two more forms split it:
  - `cargo xtask ddil [--seeds N] --partition K/N`: share K of N of the cells,
    nextest's `count:K/N` partition of the tests the filter of `cargo xtask ddil`
    selects, so the N shares together are every cell, each once. It parses K/N as
    `cargo xtask simulations --partition` does (ADR 0032), needs nextest, adds the
    files of its cells to `target/verify/ddil`, clears nothing and reads no table.
  - `cargo xtask ddil --table`: `cells::the_table` alone, over the cell files
    already in `target/verify/ddil`.
- A share is `count`, not `hash`. nextest deals the tests out in turn in the order
  of their names (the ordinary tests and the ignored ones each from the first
  share), so the six `denied-10min` cells, adjacent in that order, land one, two,
  two and one in four shares. On the times of the run of `4809b0a` the four
  `count` shares are 16, 16, 15 and 14 tests and 807, 1 001, 957 and 792 s of one
  core; the four `hash` shares 9, 13, 17 and 22 tests and 244, 1 054, 933 and
  1 326 s.
- A cell whose file is missing is a difference of the table. A cell of the matrix
  already was ("scenario … not played"); a contact of the V1 sweep was only for the
  contact of 5 s, so a share that held the cells of other contacts could fail to
  arrive and leave the table green. Now every contact of the sweep is one.
- `.github/workflows/ci.yml`:
  - The job `ddil-cells` plays the four shares (`cargo xtask ddil --partition
    K/4`), `fail-fast` off, 30 minutes each, and uploads the files of each as the
    artifact `ddil-share-K`, whether its cells passed or not. Those are kept one
    day: the artifact `ddil` holds the same files (219 MB uncompressed on the Mac),
    and the job `ddil` re-run alone a day later finds no cells and fails.
  - The job `ddil` needs it, downloads the four artifacts into one
    `target/verify/ddil`, runs `cargo xtask ddil --table`, and uploads the
    directory as the artifact `ddil` as before (the cells' transcripts, tables and
    `.cell` files, `table.md`, `expectations.proposed.txt`); 15 minutes. It runs
    when a share failed too (`if: !cancelled()`), so the table of what did play
    is uploaded, and it fails then: a cell that did not arrive is a difference of
    the table, and a last step fails the job when `ddil-cells` did not succeed.
    `always()` would also run it for a run cancelled by a newer push, whose table
    nobody reads; a share that times out does not cancel the run.
  - The five jobs restore one rust-cache (`shared-key: ddil`), and share 1 saves
    it: they build the same test target, and one key saved four times was three
    failures (ADR 0032).

## Consequences

- The job that gives the verdict keeps its name, `ddil`, and its artifact.
- On the Mac, with coordination-node at opt-level 1: the four shares, each with
  `--test-threads 2` as on the runner, took 101.6, 117.6, 105.8 and 92.6 s of
  tests, 418 s together; `cargo xtask ddil` with nextest's default threads took
  119 s where it had taken about 190 s. The four shares played into one directory
  and folded by `--table` gave the same 60 cell files, byte for byte, and the same
  `table.md` as `cargo xtask ddil`, every verdict as expected. The runner was 2.0 to
  3.2 times slower than the Mac on the four cells above, so a share should take
  about 4 to 6 minutes of tests after its build, and the table seconds after its
  build. Not yet run on a runner.
- Five runners per push instead of one.
- `cargo xtask check` builds coordination-node's tests at opt-level 1: on the Mac
  the from-scratch build of the workspace's tests grew by 18 s (37.1 to 54.8 s);
  its five DDIL cells play faster (`clear_nominal` above is one). Stepping through
  coordination-node in a debugger shows optimized code.
- The netns run's `ddil_node` and `ddil_netns` build at opt-level 1 too; they play
  in wall time, so a node only spends less CPU.
- A cell added to `cells::` lands in some share without a change here. The number
  of shares is a figure of CI, not of the code: when a share nears its 30 minutes,
  add a share.
- Locally, shares played into a directory that holds an older run's files fold
  those too: clear `target/verify/ddil` first. `cargo xtask ddil` clears it.

## Enforced by

- `Cargo.toml`: `[profile.dev.package.coordination-node]`. Nothing checks that the
  cells stay fast but the jobs' timeouts.
- `.github/workflows/ci.yml`: the jobs `ddil-cells` and `ddil`.
- xtask unit tests `seeds_default_to_three_and_take_a_positive_number`,
  `a_share_takes_seeds_in_any_order_and_the_table_takes_nothing`,
  `a_share_is_nextests_count_partition_of_the_cells_without_the_table` and
  `the_cells_run_before_the_table_and_the_table_alone`, and ADR 0032's
  `a_share_of_the_simulations_is_k_of_n_and_nothing_else` for K/N.
- coordination-node's `ddil::matrix::a_cell_whose_file_is_missing_is_a_difference_of_the_table`.
- That the four shares are every cell was checked once with `cargo nextest list
  --partition count:K/4` (16, 16, 15 and 14 tests, 61 together, the same set as
  without a partition). Nothing re-checks it but nextest's definition of a
  partition.
