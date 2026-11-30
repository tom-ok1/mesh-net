# 0029: meshd logs on stderr

Status: proposed, implemented. Amends ADR 0024 ("No product crate installs a
subscriber or an exporter", and R-019 with it) for one crate, meshd, and decides
what ADR 0027 left under "Not decided here: Logging".

## Context

ADR 0024 kept every subscriber and exporter out of the repository's product crates:
the repository shipped libraries (ADR 0018), and which backend, sampling and format
to use is the application's choice. R-019 enforces it with a `[[forbid]]` entry in
harness/arch.toml that binds every product crate.

ADR 0027 brought back a binary, meshd. It is the process's entry point: no
application runs above it in the same process to install a subscriber, so the
choice ADR 0024 leaves to the application falls to meshd. Since it installed none,
`meshd run` printed nothing but the error it exited with. An operator could not see
that it had started, which node it was, on which socket it served, why it stopped,
or anything messaging-runtime, messaging-link-quinn and coordination-node emit
through `tracing` (links up and down, messages dropped and why). ADR 0027 named an
exemption for the binary, or a subscriber chosen at build time, as what the next
ADR touching meshd decides. The owner decided on 2026-11-30 that a daemon logs.

## Decision

### R-019 exempts meshd, by name, for the subscriber only

- R-019 becomes two `[[forbid]]` entries. The first keeps `tracing-opentelemetry`
  and `opentelemetry*` out of every product crate, meshd included. The second keeps
  `tracing-subscriber` out of every product crate except those its `except` names,
  and it names `meshd` only.
- `[[forbid]]` gains `except`: crates a rule that binds every product crate does not
  bind. Each name must be a workspace member, as in `crates`, so an exemption cannot
  outlive its crate unseen.
- The exemption is for a binary that is its process's entry point, and it is
  written out crate by crate. A library, coordination-node and messaging-node among
  them, installs nothing, so an embedder still chooses its subscriber. meshd's own
  library, the service, installs nothing either: the subscriber is installed in
  `main.rs`. Another binary that wants one is another name in `except` and another
  ADR.

### What meshd installs

- `meshd run` installs a `tracing_subscriber::fmt` subscriber that writes on stderr,
  before it reads the seed or binds the socket. `meshd node-id` and `--help`
  install none: they print one answer on stdout.
- The filter is `RUST_LOG`'s syntax (`EnvFilter`): `--log-filter <directives>` if
  given, else `RUST_LOG` if set and not empty, else `info`. The flag wins so a
  service unit says what it logs whatever the environment holds. A filter that does
  not parse ends meshd before it starts, with the reason, naming the flag or
  `RUST_LOG`.
- `--log-format text|json`: `text`, the default, is the `fmt` line (time, level,
  target, message, fields); `json` is one JSON object a line, for a log collector.
  It costs the `json` feature of tracing-subscriber, which brings `tracing-serde`
  and `serde_json` (already in the lock file through other crates).
  No colours: the `ansi` feature stays off, so stderr is plain text in a journal.
- meshd parses its own command line (ADR 0027); the two flags are parsed there and
  belong to `meshd run` only. `meshd node-id` refuses them.

### What meshd emits

- INFO `meshd is serving`, once the node has started and the socket is bound, with
  `node_id`, `listen` (the address the QUIC listener is bound to, so port 0 shows
  the port it got), `socket` and `discover`.
- INFO `meshd is stopping` with `reason` (`SIGINT`, `SIGTERM`, or that the node or
  the server stopped), or ERROR `meshd is stopping` with the failure if the node or
  the gRPC server failed. The failure is still what meshd exits with.
- DEBUG `stream opened` and `stream closed` for each `Subscribe`, `RunTask` and
  `Serve` stream, with `call` and `on` (the pattern, the assignee or the served
  entity). `closed` is logged when the stream is dropped, so it is logged however
  the stream ends.
- Everything the crates below emit, under their own targets, through the same
  subscriber: `--log-filter messaging_runtime=debug,info` raises one crate only.

### Not decided here

- An exporter (OpenTelemetry) in meshd. R-019 still forbids it; a collector reads
  `--log-format json` from stderr.
- A log file, rotation, or syslog. stderr goes where the supervisor sends it.
- Changing the filter while meshd runs.
- What a body looks like in a log: meshd never decodes one, so it never logs one.

### Considered and not chosen

- **Exempting the whole of meshd from R-019.** Simplest, and it would let meshd
  ship an exporter no ADR decided. The rule is split instead.
- **An exemption by kind, for any binary crate.** arch-check reads the dependency
  graph and does not tell a binary from a library; a crate that gains a `[[bin]]`
  would be exempt without a decision. Named crates are reviewed (CODEOWNERS on
  harness/arch.toml).
- **A subscriber chosen at build time, behind a cargo feature.** A feature of meshd
  is a feature of a product crate, so R-019 would still have to make an exception,
  and an operator who built without it would have no logs.
- **A separate binary crate that installs the subscriber and calls meshd's
  library.** It moves `main.rs` into a crate of its own to keep R-019 unchanged in
  letter, while doing what this ADR decides.

## Consequences

- An operator sees that meshd started, which node it is, where it serves and why it
  stopped, and can raise the level of any crate below it without rebuilding.
- meshd's shipped tree gains tracing-subscriber, matchers, regex-automata,
  tracing-serde and serde_json. cargo-deny checks their licences.
- stderr is no longer only the exit error: a script that read meshd's stderr as the
  reason for a failure reads log lines before it. The reason is still the last line.
- Every other product crate is bound by R-019 as it was.

## Enforced by

- R-019 (`xtask arch-check`, harness/arch.toml): the two entries, the subscriber's
  with `except = ["meshd"]`. xtask arch unit tests
  `entry_point_excepted_from_r019_may_ship_a_subscriber_but_not_an_exporter`,
  `forbid_rule_excepting_a_crate_that_is_not_a_member_is_rejected` and
  `repository_config_keeps_subscribers_out_of_every_product_crate_but_meshd_and_exporters_out_of_all`.
- meshd `tests/logs.rs`, which runs the binary:
  `run_logs_its_node_id_and_socket_when_it_serves_and_its_signal_when_it_stops`,
  `log_format_json_writes_one_object_a_line`,
  `log_filter_on_the_command_line_wins_over_rust_log`,
  `rust_log_at_debug_shows_each_client_stream_open_and_close`,
  `a_filter_meshd_cannot_read_ends_it_with_the_reason`; and the unit test
  `run_takes_a_log_filter_and_a_log_format` of `cli.rs`.
- That only `main.rs` installs the subscriber, and not meshd's library, is prose.
