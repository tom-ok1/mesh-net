# Roadmap

Where the project stands and what comes next. Decisions live in docs/adr/; this file
only orders them. An item moves into an ADR when work on it starts.

## Done

- Phase 0: agent harness (ADR 0001).
- Phase 1: link-state protocol in deterministic simulation (ADR 0003).
- Phase 2: link contract, QUIC links, runtime and meshd; three processes relay A to C
  through B (ADR 0002, ADR 0003).

## Next

- ADR 0004 (accepted): predefined nodes on the same L2 segment find each other and
  link automatically, and recover after a restart.

## Future (not scheduled, each needs its own ADR)

- **End-to-end authenticity of Data.** Today a relay can forge `src` (ADR 0003,
  Consequences). Sign Data at the origin so the destination can verify it.
- **Gossip-based membership.** Replace the static trust list with membership that
  changes at run time, spread by gossip. This also makes key distribution dynamic
  (admission, revocation), so it subsumes key revocation from the ADR 0003 exclusions.
- **Publish/subscribe dissemination.** Applications publish to and subscribe to
  topics instead of addressing a node. A publish is sent into the mesh as is; a
  subscribe fetches current data from neighbours. Start with flooding. Payloads stay
  opaque bytes; topics are a dissemination concept, not an entity model.

Still excluded by ADR 0003 and not planned yet: NAT traversal, multipath, QoS,
flooding rate limits, hierarchical areas.
