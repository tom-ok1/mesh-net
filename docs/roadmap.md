# Roadmap

What comes next. What is done is in the commit history; what is true now is
docs/architecture.md, docs/rules.md and the code.

## Next

- A first run of `release.yml`, which makes a draft release a person publishes, and
  of `deploy.yml`, which deploys the package to two systemd devices with
  `deploy/ansible`.
- Member records that meshd takes without a restart. meshd reads them when it
  starts, so a device that joins a site restarts every other device's meshd.
- A container image.

## Future (not scheduled)

- **An HTTP gateway in front of meshd.** meshd serves entities and tasks over gRPC
  on a Unix domain socket; drone-mesh's own daemon serves them over HTTP and SSE
  (its docs/meshd-api.md). Put a gateway in front of the gRPC service when a browser
  needs one.
- **End-to-end authenticity of Data.** Today a relay can forge `src`. Sign Data at
  the origin so the destination can verify it. Floods are already signed.
  Coordination relies on this for the author of a task and for its status.
- **Choosing neighbours.** A node links first come first served up to a limit, so
  the links can partition although radio connects everyone. Prefer neighbours that
  keep the graph connected or have better links, and hold back unstable ones.
- **Gossip-based membership.** Spread member records at run time, fetch the record
  of a number a node does not hold, and revoke or expire records, so that admission
  and key rotation need no new configuration of every node. This subsumes key
  revocation.
- **Publish/subscribe dissemination.** Publishes are routed by subscription today;
  fetching current data on subscribe and recovering a publish lost on the tree
  remain. Payloads stay opaque bytes; topics are a dissemination concept, not an
  entity model.
- **Priorities an application sets.** A link orders three fixed classes; nothing
  lets an application put one topic or task before another, limit a rate or say how
  long a publish is worth sending (D7). A link has eight lanes and messaging-proto
  uses two. Messages and publishes share `ORDERED` with LSAs, so they never arrive
  before the LSAs queued ahead of them, and an LSA waits behind a long message.
  Priorities on the other lanes need that order kept another way.
- **Entities and tasks that outlive a restart.** The stores are in memory (T8).
- **Media.** Each lane of a link is reliable and ordered, and a payload is at most
  65 363 bytes: no object larger than that, and nothing that may be lost, such as video.

Not planned yet: NAT traversal, multipath, flooding rate limits, hierarchical areas.
