# 0045: An operator runs meshd from a file, makes its key with it and asks it how it is

Status: proposed, implemented. Amends ADR 0027 ("Not decided here: a configuration
file ... and how a seed is stored"; "It is told what `Config` holds ... on its
command line"; the service gains an rpc), ADR 0015 (coordination-node's `Config`
"holds ... nothing that tunes one") and ADR 0029 (where the log filter comes from:
the file is a third place, after `--log-filter` and `RUST_LOG`). The service unit
ADR 0027 left open with them is ADR 0047's. Written before ADR 0044 and fitted to it
when the two met: the file and the flags name a mesh, its issuer and member records
where they named trusted nodes, `keygen` prints a public key, and a node's id is its
number.

## Context

ADR 0027 made meshd so that an application in any language uses the mesh without
Rust. An operator still needed Rust, or its source, for three things:

1. **Tuning.** `meshd run` took flags only, and only what coordination-node's
   `Config` holds: seed, listen address, the mesh, its issuer and the member records
   (ADR 0044), static dials, discovery on
   or off. The neighbour limit, the Hello and dead intervals, the LSA timing, the
   limits of what waits for a link and the send window of a QUIC link (ADR 0026,
   ADR 0039) are fields of messaging-node's `NodeConfig`. ADR 0015 kept them out of
   `Config` on purpose: an application that tunes builds its node with
   messaging-node and calls `start_on`. meshd cannot: what it ships depends on
   api-grpc and coordination-node only (R-017, harness/arch.toml), so a node behind
   meshd ran with the defaults, whatever its links were. The DDIL rows of ADR 0019
   are met on a 9 600 bit/s link with other timing than on a LAN.
2. **The key.** A seed was made by hand, `head -c 32 /dev/urandom | xxd -p`, and
   left with whatever mode the shell's umask gave it.
3. **Its state.** `GetNode` returns the node's id and the nodes it is adjacent to
   and reaches. model's `Status` and `Counters`, which the port `Messaging` gives
   and coordination-node passes on unchanged (`messaging_status`), hold what tells
   an operator why a message did not arrive: the nodes known and discovered, the
   links refused at the neighbour limit, each kind of message dropped, timed out or
   sent again. Nothing served them, and nothing printed even what `GetNode` has
   without a gRPC client.

## Decision

### A configuration file, TOML, named on the command line

- `meshd run --config <file>`. The file says what the flags say and what tunes the
  node. No path is searched: without `--config` meshd reads no file and behaves as
  before, so a flag-only command line means what it meant.
- **Precedence is flag, then file, then default**, as in cargo, vector and
  tailscaled: the file is what a host is, a flag is what one run changes. With
  `--config`, no flag is required; without it, `--seed-file`, `--listen`,
  `--socket`, `--mesh` and `--issuer` are, as before.
- **`--member`, `--members-file` and `--dial` add to the file's lists**, the file's entries first, an
  entry given twice kept once. This is cargo's rule for an array given in two
  places. The other choice, a flag replacing the list, makes "also link to this one
  node, this once" a copy of the whole list. An entry is taken out of the list in
  the file.
- `--discover` is new, beside `--no-discover`, so a flag can say either against
  the file; the last of the two on a command line wins.
- **A flag that takes one value is refused when given twice**, `--config` among
  them: of two files only the last would be read, and the first never checked.
  The flags that add to a list, and the two of discovery, may repeat.
- **A key or section the file may not hold is an error** that names it and its line
  (serde's `deny_unknown_fields`), as an unknown keyword is to `sshd`. A misspelt
  `max_neighbours` is not silently ten.
- **The sections** and what they hold; every key is optional, and an absent one
  keeps the default of the type below it:

  | Section | Keys | Becomes |
  |---------|------|---------|
  | `[node]` | `seed_file`, `listen`, `socket`, `mesh`, `issuer`, `members`, `members_files`, `dial` | what the flags of the same names say; `members` holds records in hex as `--member` takes them, `members_files` the paths `--members-file` takes |
  | `[discovery]` | `enabled`; `max_neighbors`, `announce_interval_ms`, `startup_announces`, `startup_interval_ms`, `expiry_ms`, `backoff_min_ms`, `backoff_max_ms`, `select_hold_ms`, `stable_link_ms`; `interface_poll_ms` | `Config::discover`; `DiscoveryConfig`; `RuntimeConfig` |
  | `[protocol]` | `hello_interval_ms`, `dead_interval_ms`, `lsa_refresh_ms`, `lsa_lifetime_ms`, `hop_decrement_ms`, `lsa_holddown_ms`, `default_ttl`, `link_message_bytes`, `link_publish_bytes` | messaging-proto's `Config` |
  | `[link]` | `send_window`; `redial_after_ms`, `redial_max_ms` | `link_send_window`; `RuntimeConfig` |
  | `[log]` | `filter`, `format` | `--log-filter`, `--log-format` |

  A key has the name of the field it sets, unit suffix included, so the field's
  documentation is the key's. Times are milliseconds and sizes bytes, as integers.
- **Values that cannot work together are refused before anything is bound**, with
  the message the part that refuses them gives (`invalid config: dead_interval_ms
  must exceed hello_interval_ms`), after the file's path. Discovery's values are
  checked even with discovery off: a file is not valid only until `enabled` flips.
  `Tuning::validate` adds three checks of its own: a send window of 0, a
  `redial_after_ms` of 0, with which a dial that fails at once is made again
  without a pause, and a `redial_max_ms` below `redial_after_ms`.
- **`hello_interval_ms` and `dead_interval_ms` have to agree across a mesh**, and
  nothing checks it: a node cannot see another's file. A link dies at the end that
  hears Hellos less often than its own dead interval, every time it comes up. The
  example file says so at the two keys.
- A path in the file is used as written; a relative one is relative to the
  directory meshd runs in, as a flag's is.
- **The log filter** is `--log-filter`, else `RUST_LOG`, else `filter` under
  `[log]`, else `info`: the environment over the file, as cargo orders them, so
  `RUST_LOG=debug` still raises one run without an edit.
- **`meshd check-config --config <file>`** takes every flag `run` takes, reads what
  `run` would read, the seed file included, binds no socket and starts no node. It
  exits 0 and prints `ok: node <id> would listen on <addr> and serve on <socket>`,
  or exits with the same reason `run` would, a log filter that does not parse
  included: one function reads the filter for both. The id is the number of the record of
  the mesh, at the highest revision, that holds the public key of the seed; when
  none does it says so, with the key the issuer needs. It checks no signature:
  meshd reaches `Membership` only by starting a node, so a record the issuer did
  not sign is refused by `run` alone. Prior art: `sshd -t`, `nginx -t`,
  `vector validate`.
- `api/meshd/examples/meshd.toml` holds every key at its default, with what it
  does. A test resolves it and compares the result with the defaults, so a key
  added, renamed or given another default without the example fails.

### Tuning reaches meshd through coordination-node

- coordination-node's `Config` gains `tuning: Tuning`. `Tuning` is non-exhaustive
  and holds messaging-node's `DiscoveryConfig`, protocol `Config` (re-exported as
  `ProtocolConfig`) and `RuntimeConfig`, and the send window of a link;
  `Tuning::default()` is messaging-node's defaults, and `Config::new` sets it, so
  every caller of `Config::new` builds the node it built.
- coordination-node re-exports those three types and `DEFAULT_SEND_WINDOW`: its
  signatures now name them. This is the rule ADR 0015 gave for its re-exports, and
  how `public_key` reaches meshd (ADR 0044).
- `Tuning::validate` runs the checks of the protocol and of discovery without
  starting a node, and refuses a send window of zero, which would let no link send.
  The types it calls keep their own error messages; `TuningError` shows them.
- harness/arch.toml is unchanged. meshd still names no messaging crate.
- ADR 0015's reason for a small `Config` was that its first reader should see only
  what a node must be told. That holds: those fields are still what
  `Config::new` and its documentation show, and the tuning is one field that most
  callers never touch. What `start_on` is for is now an application's own link, not
  its timing.

### `meshd keygen --out <file>`

- It writes 32 bytes from the OS random source as 64 hex digits and a newline, the
  format `--seed-file` already reads, in a file it creates with mode 0600, and
  prints the seed's public key on stdout, alone, as `meshd public-key` does: it is
  what the mesh's issuer is given for `meshd issue --key` (ADR 0044), and an
  issuer's own seed is made the same way. A node's id is not printed, since only a
  member record gives it one. It refuses a path
  that exists: a key is never overwritten. The seed is written whole in a file
  beside the path and given the path's name by a hard link, which fails when the
  name is taken, so a write that fails leaves no file, where an empty one would
  be refused as existing at the next try. Prior art: `wg genkey`, and `ssh-keygen`,
  which asks before it overwrites; meshd asks nothing, so it refuses.
- The bytes come from coordination-node's `generate_seed`, which reads the OS
  random source in `src/sys.rs`, the site that already seeds the task ids (R-004;
  docs/architecture.md). meshd gains no call to a random source and no dependency
  on `getrandom`.
- **A seed file its group or others can read is a warning, not a refusal**: WARN
  in the log of `meshd run`, a line on stderr from `meshd check-config`, with the
  file's mode. `ssh` refuses such a key. meshd does not, because every seed made
  the way README.md described until today has the mode the umask gave it, 0644 as
  a rule, and those nodes must still start after an upgrade. `wg` warns likewise.
- How the seed is kept is unchanged: a file. Nothing encrypts it.

### `GetStatus`, and `meshd status`

- mesh.proto gains `rpc GetStatus(GetStatusRequest) returns (NodeStatus)`.
  `NodeStatus` is model's `Status` and coordination-proto's `Counters` as they are:
  the node's id, the nodes adjacent, reachable, known and discovered, each a
  `uint32` as in `Node` (ADR 0044), the patterns
  subscribed to, the requests pending and the channels open, and two messages of
  counts, `MessagingCounters` and `CoordinationCounters`, one `uint64` field for
  each count under the name it has in Rust. meshd adds nothing of its own to it,
  and reads no clock for it.
- `GetNode` and `Node` are unchanged; no field number is reused (ADR 0027). A
  count added to `Status` or `Counters` later is a new field number.
- The counts are typed fields, not a list of name and value: the `.proto` file is
  then the list, every generated client has it, and a name cannot change unseen.
- **`meshd status --socket <path>`**, or `--config <file>` to take the socket from
  the file, calls `GetStatus` and prints it for a person: the node, one line for
  each other node with `adjacent` or `-` and `reachable` or `unreachable`, what is
  held open, and the counts that are not zero. Prior art: `tailscale status`,
  `wg show`. A program calls `GetStatus` itself. It gives the socket 5 s to
  take the connection and 5 s to answer, and says so when neither happened: it is
  the command asked about a meshd that is stuck.
- meshd ships a gRPC client for this: tonic's `channel` feature, which its tests
  already used. api-grpc's stubs still have no transport (ADR 0027).
- The service still spawns nothing and decodes no body.

### Not decided here

- A service unit, packages and a default path for the file. `--config` is always
  explicit; a unit names `/etc/meshd/meshd.toml`.
- Reading the file again while meshd runs. A change is a restart, and a restart is
  a new run of the node to its peers (ADR 0006).
- The interfaces discovery uses and the UDP port of its announcements, which
  messaging-node's `Discovery::LinkLocal` holds and `Config` does not.
- Environment variables for anything but `RUST_LOG`.
- `meshd status` as JSON, or following changes. `GetStatus` is the interface for a
  program.
- What a link is doing now: its peer's address, its delay, what waits for it.
  `Status` does not hold it, so no rpc gives it.
- An encrypted seed, a keyring, or a seed from a file descriptor.

### Considered and not chosen

- **meshd depending on messaging-node.** One line in harness/arch.toml, and the
  API layer would name a messaging crate: R-017 loosened to save a struct.
- **`Config` taking a whole `NodeConfig`.** It carries a seed, a listen address
  and member records of its own, so two places would say each.
- **A flag for each tuning value.** Thirty flags on a unit's `ExecStart` line,
  which is what a file is for. The flags stay the few a run changes.
- **YAML or JSON.** The repository reads TOML already (`toml` is in the lock file
  through xtask), TOML has comments, which JSON has not, and one way to write a
  list, which YAML has not.
- **A file found without being named**, `/etc/meshd/meshd.toml` if it exists. A
  flag-only command line would then start a different node on a host that happens
  to hold the file.
- **Unknown keys ignored, with a warning.** A warning in a log nobody reads while
  the node runs with a default the operator believes they changed.
- **Refusing a seed file others can read.** Right for a new tool; it would stop
  nodes that run today. The owner may still choose it: the check is one place,
  `keys::exposed`.
- **The counts as `repeated Counter { name, value }`.** No change of the contract
  for a new count, and every client then matches on strings no file lists.
- **New fields in `Node` instead of a new rpc.** `GetNode` is what a client calls
  to learn who it is; thirty-six counts do not belong in that answer.
- **`meshd status` reading a state file meshd writes.** A second interface beside
  the socket, stale when meshd dies.

## Consequences

- A node is installed with three commands and a text file, none of them Rust:
  `meshd keygen`, `meshd check-config`, `meshd run --config`.
- A node behind meshd can be tuned for its links, the slow ones of ADR 0019 among
  them. meshd does not check that a tuning keeps the promises of ADR 0019: the
  DDIL runs judge the defaults, and a file can make a node that never meets its
  peers' dead interval. Nodes of one mesh may run with different timing; nothing
  compares them.
- The keys of the file are the names of public fields of messaging-proto,
  messaging-runtime and messaging-node. Renaming one of those fields no longer
  breaks only Rust callers: the file's key stays, or operators' files break. The
  example test fails on such a rename until someone decides which.
- coordination-node's public interface grows by `Tuning`, `TuningError`,
  `SeedError`, `generate_seed` and four re-exports, and a change of
  `DiscoveryConfig`, `ProtocolConfig` or `RuntimeConfig` is now a change of
  coordination-node's interface too.
- The contract grows by one rpc and three messages. A client generated before sees
  nothing new; a meshd from before answers `GetStatus` with `UNIMPLEMENTED`.
- meshd's shipped tree gains `toml` (parsing only), `serde` with its derive, and
  tonic's client transport (hyper's client, tower), all in the lock file before.
  cargo-deny checks their licences.
- `meshd run` logs a WARN line for a seed file with a mode such as 0644, where it
  logged nothing. `chmod 600` ends it.
- With `--config`, an environment's `RUST_LOG` overrides the file's filter. A unit
  that must log what its file says, whatever the environment, says `--log-filter`.

## Enforced by

- R-014 and R-017 (`xtask arch-check`, harness/arch.toml), unchanged: meshd on
  api-grpc and coordination-node only.
- The compiler: `Tuning` is non-exhaustive, so it is built from its default; the
  generated `Mesh` trait requires `get_status`.
- coordination-node: `tests/three_nodes.rs`
  `start_passes_its_tuning_on_and_refuses_what_the_protocol_refuses`, and the
  doctests of `Tuning`, `Config` and `generate_seed`.
- Each layer's tests are its own: `cli.rs` reads flags into `RunArgs`, `config.rs`
  puts flags and file together, `settings.rs` says what a `Run` loads and logs,
  and the tests that start processes show one case a stage, that `check-config`
  and `run` go the same way.
- meshd unit tests. `cli.rs`: `run_takes_every_flag_and_repeats_members_and_dial`,
  `run_with_a_config_file_needs_no_other_flag_and_keeps_the_ones_given`,
  `keygen_takes_the_file_to_create_and_status_a_socket_or_a_config_file`,
  `a_missing_or_malformed_argument_is_a_failure_that_shows_the_usage`.
  `config.rs`: `the_example_file_holds_every_key_at_its_default`,
  `a_file_alone_says_what_the_flags_say_and_what_tunes_the_node`,
  `a_flag_wins_over_the_file_and_members_and_dial_add_to_its_lists`,
  `a_key_absent_from_the_file_keeps_its_default`,
  `a_key_or_a_section_the_file_may_not_hold_is_refused_with_its_name`,
  `a_value_of_the_wrong_kind_is_refused_with_its_line`,
  `tuning_that_cannot_work_is_refused_with_the_file_and_the_message_of_the_part_that_refuses_it`,
  `what_neither_the_flags_nor_the_file_give_is_named_with_both_places`.
  `keys.rs`: `a_generated_seed_file_is_its_owners_only_and_holds_the_seed_of_the_key_returned`,
  `a_file_that_exists_is_not_overwritten`,
  `a_seed_file_its_group_or_others_can_read_is_exposed`. The doctest of
  `status::render`.
- meshd `tests/operator.rs`, which runs the binary:
  `keygen_writes_a_seed_only_its_owner_reads_prints_its_public_key_and_overwrites_nothing`,
  `check_config_says_what_run_would_start_and_starts_nothing`,
  `check_config_and_run_refuse_the_same_file_with_the_same_reason`,
  `a_seed_file_others_can_read_is_a_warning_and_the_node_still_starts`,
  `the_filter_and_the_format_the_subscriber_is_given_are_the_files_rust_logs_or_the_flags`,
  `two_meshd_started_from_files_alone_link_and_status_prints_the_link`.
- meshd `tests/two_nodes.rs`:
  `get_status_reports_the_links_the_routes_and_the_counts_of_the_node`.
- Prose, not a gate: that each count of `Status` and `Counters` has a field in
  mesh.proto and a line in `meshd status` (both are non-exhaustive to meshd, so a
  count added below is not missed by the compiler); that a key of the file has the
  name of its field; that no field number of mesh.proto is reused.
