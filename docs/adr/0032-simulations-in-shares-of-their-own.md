# 0032: The 100-node simulations run in CI in shares of their own

Status: proposed. Amends ADR 0028 (CI runs `cargo xtask ci` unchanged, as one job).

## Context

From 2026-11-28 every run of CI on `main` was cancelled, three in a row: the job
`gate` has 30 minutes and `cargo xtask ci` did not finish in them. On the run of
`b459b9d` the steps before the 100-node simulations took about 13 minutes, and at
30 minutes 27 of the 37 simulations had passed; one simulation took 245 s on the
runner. No commit after `42a352d` (2026-11-27) had a green CI, and since ADR 0028
CI is the only gate.

The simulations are independent of each other and of the static steps.

## Decision

- `cargo xtask ci` keeps its contents and stays what one runs locally for the full
  gate.
- Two commands split it for CI:
  - `cargo xtask ci-gate`: `ci` but the 100-node simulations (check, ast-grep rule
    tests, lint-selftest, cargo-deny).
  - `cargo xtask simulations [--partition K/N]`: the 100-node simulations, or share
    K of N. A share is nextest's `count:K/N` partition of the tests the filter of
    ADR 0025 selects, so the N shares together are every simulation, each once.
- A simulation is a test with a name of ADR 0025 in `coordination-sim` or
  `messaging-sim`, and the simulations build those two crates only: building the
  whole workspace was 7 of the 12 to 20 minutes of a share. A test with such a name
  in another crate runs in `check`, so the rule of ADR 0025 holds: a wrong name, or
  now a wrong crate, costs time, never a test that no gate runs.
- The four shares restore one build cache and the first saves it; they build the
  same thing, and four saves of one key were three failures.
- `.github/workflows/ci.yml` runs `ci-gate` in the job `gate` (30 minutes) and the
  simulations in a job `simulations` of four shares in parallel (45 minutes each),
  on every pull request and every push to `main`, as before.

## Consequences

- CI takes about as long as its slowest job instead of the sum of the steps, and a
  share that fails names its simulations without hiding the others (`fail-fast` is
  off).
- Four more runners per push.
- A simulation added under the names of ADR 0025 to one of the two crates lands in
  some share without any change here; the xtask unit test of the partition and the shared filter keep the
  split total.
- The number of shares is a figure of CI, not of the code. When a share nears its
  45 minutes again, add a share.

## Enforced by

- `.github/workflows/ci.yml`: the jobs `gate` and `simulations`.
- xtask unit tests `check_and_ci_split_the_tests_by_the_same_names_and_leave_none_out`,
  `the_simulations_build_their_crates_alone_and_check_builds_the_workspace` and
  `a_share_of_the_simulations_is_k_of_n_and_nothing_else`.
- That the four shares are every simulation was checked once with `cargo nextest
  list --partition count:K/4` (12, 10, 8 and 7 tests, 37 together, the same set as
  without a partition). Nothing re-checks it but nextest's definition of a partition.
