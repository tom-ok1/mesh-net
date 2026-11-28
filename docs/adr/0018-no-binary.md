# 0018: The repository ships no binary

Status: proposed, implemented. Amends ADR 0005 (meshd as a thin binary over the
composition) and ADR 0016 (meshd keeps its name). ADRs 0003 to 0017 name meshd and
its scripts as they were.

## Context

meshd was the first way to run a node (ADR 0003): a process that reads `send`,
`publish`, `subscribe` and `status` from stdin and writes deliveries to stdout. Since
ADR 0005 it has been a console over messaging-node, about 250 lines.

Since then the interface applications program against moved up. They embed
coordination-node (ADR 0011, ADR 0015), and meshd knows nothing above the messaging
layer: it cannot publish an entity or create a task. ADR 0017 left it as the one
product user of messaging-node besides coordination-node.

What used meshd on 2026-11-28:

- `scripts/publish-demo.sh`: three processes in a line on loopback.
- `scripts/discovery-demo.sh`: discovery over `lo0` on a Mac, with a `kill -9`.
- `scripts/netns-demo.sh`: five processes in Linux network namespaces on three
  bridges (ADR 0007, Done 6).
- The "Try it" section of README.md, whose flags no longer matched the binary.

No test, no gate and no other crate used it.

## Decision

- `messaging/meshd` is removed, with its entry in harness/arch.toml.
- The three scripts are removed. `scripts/` held nothing else.
- README.md says how an application starts a node and which tests run whole meshes
  in one process.
- The repository ships libraries: messaging-node for an embedder of the messaging
  layer, coordination-node for an application.

### Considered and not chosen

- **Keeping meshd for the scripts.** A binary that only demonstrations use still has
  to follow every change of messaging-node's interface, as it did in ADR 0017.
- **Turning meshd into a console over coordination-node.** A process that serves
  entities and tasks is the HTTP interface of docs/roadmap.md. It gets its own ADR
  when a second application needs it.

## Consequences

- Nothing in this repository runs nodes as separate processes any more. The tests
  run several nodes in one process: over the in-memory link, and over QUIC on
  loopback.
- Discovery over real interfaces is tested on macOS only
  (`messaging/messaging-link-quinn/tests/beacon.rs` and the `lo0` test of
  `messaging/messaging-node/tests/embed.rs`). CI runs on Linux, where those tests are
  compiled out. The Linux transcript of ADR 0007 came from `netns-demo.sh` and can no
  longer be produced here. Accepted: whoever changes the beacon on Linux writes a
  test for it, or brings a process back.
- The transcripts ADR 0004, ADR 0005, ADR 0007 and ADR 0013 list as evidence were
  produced by the removed scripts. They stay evidence of the revisions they ran on.
- drone-mesh has its own daemon of the same name (ADR 0005) and embeds the
  libraries. It was not looked at for this decision.

## Enforced by

- R-014 (`xtask arch-check`): every workspace member needs an entry in
  harness/arch.toml, and there is none for a binary.
- That no binary comes back without an ADR is prose.
