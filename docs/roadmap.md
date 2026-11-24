# Roadmap

Where the project stands and what comes next. Decisions live in docs/adr/; this file
only orders them. An item moves into an ADR when work on it starts.

## Done

- Phase 0: agent harness (ADR 0001).
- Phase 1: link-state protocol in deterministic simulation (ADR 0003).
- Phase 2: link contract, QUIC links, runtime and meshd; three processes relay A to C
  through B (ADR 0002, ADR 0003).
- Signed flooding to every node, the application contract (`send`, `publish`,
  deliveries) and mesh-node, an embeddable library, so drone-mesh can run on this
  mesh; three meshd in a line flood through the middle one (ADR 0005,
  scripts/flood-demo.sh).

## Next

- ADR 0004 (accepted): predefined nodes on the same L2 segment find each other and
  link automatically, and recover after a restart.
- ADR 0006 (proposed): sequence numbers heal from copies held by peers, so a restart
  with a clock that went backwards or a restored VM is readmitted.
- ADR 0007 (accepted): discover on every interface over IPv6 link-local and link to
  the neighbours heard, first come first served up to 10, so nodes join and leave as
  radio range and interfaces change, and dual-homed nodes relay between segments.
  Replaces the ADR 0004 Chord selection and the IPv4 beacon.
- ADR 0008 (accepted): embedders plug their own link and beacon into mesh-node with
  `start_with`.
- ADR 0009 (accepted): embedders supply raw channels only; mesh-node runs the same
  TLS 1.3 as QUIC over each one (mesh-link-tls), replacing the ADR 0008 link proofs.

## Future (not scheduled, each needs its own ADR)

- **Entity and Task layer.** drone-mesh's meshd (its docs/meshd-api.md) defines
  entities (state, newest source time wins) and tasks (commands with a forward-only
  state machine whose versions only the owner node writes) over HTTP, on top of a
  delivery layer. The plan is to bring that layer into this repository later. AGENTS.md
  keeps Entity/Task out of scope today, so this first needs an ADR that changes the
  scope. Agreed so far (2026-11-21): the owner of an entity is the node that publishes
  it; a task is created by `send` to that node and fails at once if the entity is
  unknown or unreachable; task kinds and their parameters are static types, and an
  agent declares which kinds it accepts in its entity; no task definitions at run time.
- **End-to-end authenticity of Data.** Today a relay can forge `src` (ADR 0003,
  Consequences). Sign Data at the origin so the destination can verify it. Floods
  are already signed (ADR 0005).
- **Choosing neighbours.** ADR 0007 links first come first served up to a limit, so
  the links can partition although radio connects everyone. Prefer neighbours that
  keep the graph connected or have better links, and hold back unstable ones.
- **Gossip-based membership.** Replace the static trust list with membership that
  changes at run time, spread by gossip. This also makes key distribution dynamic
  (admission, revocation), so it subsumes key revocation from the ADR 0003 exclusions.
- **Publish/subscribe dissemination.** Applications publish to and subscribe to
  topics instead of addressing a node. A publish is sent into the mesh as is; a
  subscribe fetches current data from neighbours. ADR 0005 is the first step
  (flooding, no retention); fetching on subscribe and routing by subscription remain.
  Payloads stay opaque bytes; topics are a dissemination concept, not an entity model.

Still excluded by ADR 0003 and not planned yet: NAT traversal, multipath, QoS,
flooding rate limits, hierarchical areas.
