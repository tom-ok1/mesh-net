# 0005: Flooding to every node, and the application contract

Status: accepted. ADR 0012 replaces its forwarding rule, its topic and its Flood frame:
a publish goes only to the nodes that subscribe to its topic, along a delivery tree.
Acceptance, the window, the origin expiry and `send` stay as decided here.

## Context

The first application to run on this mesh is drone-mesh (a separate repository). Its
`meshd` serves two HTTP interfaces to local applications (drone-mesh
docs/meshd-api.md): State (entities, last writer wins) and Task (commands with a
forward-only state machine, sent to the node that runs the assignee). Underneath it
runs its own UDP flooding, which it will replace with this mesh.

The work is split in two layers, agreed with the human owner:

- **Messaging** (drone-mesh's meshd): what a message means, which version is newest,
  when to send it again. Entities, tasks, owners, versions, retransmission and
  anti-entropy live here.
- **Delivery** (this repository): which nodes a message reaches and how it is
  relayed. Payloads stay opaque bytes. Entity/Task stay out of scope (AGENTS.md);
  bringing them in later is tracked in docs/roadmap.md.

What the messaging layer needs from delivery:

| Need | Delivery primitive |
|------|--------------------|
| An entity reaches every node, best effort | flood (missing) |
| A task reaches the node that runs its assignee | unicast `send` (exists, ADR 0003) |
| A task's state changes reach the other nodes | flood or `send`; the messaging layer decides |
| Nodes out of direct reach are served through relays | link-state routing (exists), flood forwarding (missing) |
| Order does not matter | versions in the messaging layer |

Today the mesh only delivers to one addressed node. This ADR adds delivery to every
node and fixes the contract an application programs against. It assumes ADR 0004:
predefined nodes link automatically and rejoin after a restart.

Unlike a forged Data frame, which misleads one destination about one message, a
forged flood could stop an origin's floods everywhere: a copy with a very high seq
moves every receiver's duplicate window past the origin's real seqs. Floods are
therefore signed from the start, not left to the end-to-end authenticity item.

## Scope

In:

- Flooding an opaque, signed payload to every reachable node.
- The application contract: `send`, `publish` and deliveries, with their guarantees.
- A library crate that builds a running node, for embedding in another process.

Out (see docs/roadmap.md):

- Retaining data so that a node joining later fetches it; routing by subscription;
  filtering by topic inside the mesh.
- End-to-end acknowledgement or retransmission. Delivery stays best effort; the
  messaging layer sends again.
- Flooding rate limits, priorities, signing Data.
- Entities, tasks, owners, task definitions: messaging, not delivery.

## Decision

### Application contract

| | `send(dst, payload)` | `publish(topic, payload)` |
|---|---|---|
| Reaches | the node `dst` | every node with a path from the origin at that time, except the origin |
| This node itself | delivered locally if `dst` is this node (as today) | never delivered locally |
| Path | shortest path (ADR 0003) | every up adjacency, one link per neighbour |
| Copies per receiving node | at most one | at most one |
| Reliability | hop by hop only | hop by hop only; dropped, not retried, at a full queue |
| Order | not guaranteed | not guaranteed |
| Retention | none | none |
| Source | not authenticated (ADR 0003) | signed by the origin, verified at every hop |
| Fails when | no route at the time of the call | never for reachability; an isolated node's publish reaches nobody |

- A topic is a `u16` chosen by applications. The mesh never interprets it and
  assigns no values.
- A delivery is `Delivery { src, to, payload }` where `to` is `Addressed::Node` (sent
  to this node) or `Addressed::Topic(topic)` (published). Public structs and enums of
  the contract are `#[non_exhaustive]`.
- One payload limit, `MAX_PAYLOAD_LEN`, applies to both primitives (see Wire format).
- `Status` reports how many floods were dropped at full writer queues and how many
  deliveries were dropped because the application did not keep up.

### Wire format

    Flood = origin:NodeId seq:u64 ttl:u8 topic:u16 signature:[u8;64] payload:bytes (rest of frame)

- Kind value Flood = 5 (4 is the ADR 0004 announcement, which is not a link frame).
- Signing bytes = the ASCII tag `mesh-flood-v1` followed by origin, seq, topic and
  payload. `ttl` is not signed: every hop rewrites it, as with the LSA lifetime.
- The Flood header (109 bytes) is longer than the Data header (67 bytes).
  `MAX_PAYLOAD_LEN` becomes `MAX_FRAME_LEN` minus the Flood header, 65426 bytes, for
  both kinds, so an application sees one limit. This lowers the Data payload bound of
  ADR 0003 from 65468 bytes.
- Golden byte strings live in mesh-wire's tests, and decoding rejects the same
  malformations as the other kinds.

### Protocol (mesh-proto)

- **Origination.** Each publish takes the next seq. The first seq is the wall-clock
  time at process start in milliseconds times 1000. The composition reads it once
  with `mesh_runtime::wall_clock_ms` (R-001) and passes the same value to
  `Node::new` and to ADR 0004's `Discovery::new`.
- **Acceptance.** A Flood is dropped if its origin is untrusted or is this node (an
  echo through a cycle), or if its seq was already seen. Otherwise the signature is
  verified strictly, as for LSAs; only a valid Flood is marked seen. A forged copy
  therefore cannot claim a genuine origin and seq, and each node verifies each
  distinct flood once.
- **Duplicate window.** Per trusted origin, a receiver keeps the highest seq accepted
  and which seqs within a window below it were accepted. A higher seq moves the
  window; an unseen seq inside it is accepted; a seq below it is dropped. Paths of
  different length reorder floods, so a highest-seq-only rule would drop distinct
  messages. An origin with nothing accepted for an expiry interval is forgotten.
- **Forwarding.** An accepted Flood is delivered locally and sent with ttl - 1 to
  every neighbour with an up adjacency except the one it arrived from, on one link
  per neighbour (the lowest `LinkId`). As for Data, a Flood arriving with ttl 1 is
  delivered but not forwarded. The first ttl is `default_ttl`, the supported diameter
  (ADR 0003), so a publish reaches nodes up to that many hops away.
- **Droppable frames.** `Output::Transmit` says whether a frame may be dropped.
  Floods may; Hello, LSA and Data may not. A runtime whose writer queue for a link is
  full drops a droppable frame and counts it, and ends the link for any other frame
  (ADR 0002). One slow neighbour then loses floods instead of its link and a round
  of LSA re-origination. This is not a priority scheme: queues stay first in, first
  out.
- Nothing is stored for later. An adjacency coming up does not replay floods (unlike
  the LSDB), and nothing is retransmitted.
- Memory is one window per trusted origin, bounded by the trust list.

The window is 1024 seqs (`FLOOD_WINDOW`) and an origin is forgotten after 60 s with
nothing accepted (`FLOOD_ORIGIN_EXPIRY_MS`). Both are constants, not configuration:
1024 covers far more reordering than paths of different length produce at the
target scale, and 60 s is long against any republish interval.

### Runtime

- `MeshHandle` gains `publish(topic, payload)`. `Deliveries` yields `Delivery` as
  above.
- Dropped flood frames and dropped deliveries are counted and reported in `Status`.

### mesh-node: the embeddable composition

- A new library crate, mesh-node, builds a running node from its configuration (key,
  trust list, QUIC listener, ADR 0004's multicast beacon and discovery, the start
  time, runtime) and returns the handle, the deliveries and the future that runs it.
  The embedder owns the tokio runtime.
- meshd becomes a thin binary over mesh-node (console: `publish <topic> <text>`;
  `deliver` lines show the topic). Another process (drone-mesh) embeds mesh-node, so
  each machine runs one process and the composition is not copied. A separate crate
  avoids a name clash with drone-mesh's own `meshd` crate.
- mesh-node is the only crate that names a concrete link; meshd depends on it.
  R-012, harness/arch.toml and docs/architecture.md change accordingly.
- mesh-node re-exports the contract types (`MeshHandle`, `Deliveries`, `Delivery`,
  `Addressed`, `Topic`, `Status`, `HandleError`). That set is the API embedders
  depend on. Crates are not published; embedders pin a git revision.

### How a messaging layer uses this (informative)

For drone-mesh, as agreed with the human owner:

- An entity is published. Its origin, verified by the flood signature, is the node
  that owns the entity; the entity also declares which task kinds its agent accepts.
- A task is created with `send` to the origin of the assignee's entity. An unknown
  entity or no route fails at once, in the messaging layer's own error codes.
- A task's state changes are published, or sent to the author; the messaging layer
  decides. Its retransmission and anti-entropy run on top of these primitives.

### Order of work

1. mesh-wire: Flood frame, signing bytes, payload limit, golden vectors. Can start
   before ADR 0004 lands; it touches no file ADR 0004 changes.
2. mesh-proto and mesh-sim: window, acceptance, forwarding, droppable frames,
   scenarios. After ADR 0004 lands.
3. mesh-runtime: `publish`, `Delivery`, drop counters, start time.
4. mesh-node and meshd, arch.toml, the command transcript.

### Done when

- mesh-sim: on line, ring, full mesh and the ADR 0004 finger topology at 100
  nodes, over 20 seeds, every publish is delivered exactly once at every node that
  had a path from the origin for the whole run, never at the origin. Publishes of a
  restarted origin are delivered. During a partition the far side misses publishes;
  after healing new publishes reach every node. A Flood with a forged signature or
  an untrusted origin is never delivered or forwarded, and a forged copy sent ahead
  of a genuine one does not stop the genuine one.
- mesh-sim counts flood transmissions apart from the storm budget, which stays as it
  is: each publish causes at most two transmissions per up link (one per direction).
- mesh-wire: golden vector for Flood and its signing bytes; decoding rejects
  truncation, trailing bytes and oversize. A property test feeds duplicated and
  reordered seqs to the window and never sees a second acceptance or a lost distinct
  seq inside the window.
- mesh-runtime: over the in-memory transport, a publish reaches every node; a full
  writer queue drops floods and keeps the link, and the drops appear in `Status`.
- mesh-node: a test that starts a node in-process, publishes and receives.
- A command transcript: three meshd processes with the trust list only; a publish
  at A is delivered at B and at C (C through B), and `send` still works.

## Consequences

- Every publish crosses every up adjacency once: O(links) per publish. drone-mesh
  republishes each entity at 2 Hz, so traffic grows with nodes times links. There is
  no rate limit; a burst now loses floods at the slow neighbour instead of ending
  the link.
- Each node verifies one Ed25519 signature per distinct flood, and each origin signs
  each publish. At 100 nodes publishing at 2 Hz that is about 200 verifications per
  second per node.
- ADR 0003 excluded broadcast dissemination from the MVP. This lifts it for
  flooding only, and lowers the Data payload bound to the shared limit.
- Once an origin is forgotten, a recorded genuine flood replayed by a trusted relay
  is accepted again. The messaging layer's versions make such a stale copy harmless.
- A node with no path at publish time never receives it; applications republish.
- A restarted origin is dropped until the expiry interval passes if its clock went
  backwards, or if the previous process averaged more than 1000 publishes per
  millisecond.
- `send` to this node delivers locally and `publish` does not; the contract states
  both.
- mesh-node's API is consumed by another repository; changing it breaks that
  consumer.

## Enforced by

To be written with the implementation: golden vectors and the window property test
in mesh-wire and mesh-proto, mesh-sim scenarios for the done criterion, R-001 for
the start time, a mesh-runtime test for droppable frames, and arch-check entries for
mesh-node (R-012 moves to it). Sans-IO (R-011, R-016) is unchanged.
