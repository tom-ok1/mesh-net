# Architecture

Crate boundaries. The protocol and MVP scope are decided in docs/adr/0003, the link
contract in docs/adr/0002, the layers in docs/adr/0010, the coordination layer in
docs/adr/0011, the mesh contract and the layer's name in docs/adr/0012, publishing
to subscribers in docs/adr/0013, and how coordination starts and the in-memory link in
docs/adr/0015. Crate names and boundaries are enforced by `harness/arch.toml`.

## Layers

| Layer | What it does | What it knows | Directory |
|-------|--------------|---------------|-----------|
| Application | Uses coordination | Its domain types | other repositories |
| Coordination | Entities and tasks | That an entity has an owner and a version, that a task has a state | `coordination/` |
| Mesh | Links, identity, membership, dissemination | Nodes, links, routes; payloads are opaque | `mesh/` |

The layer of a crate is the directory it lives in. Dependencies point downward only,
and a coordination crate reaches the mesh only through the contract crates mesh-node,
mesh-sim and mesh-types, dev dependencies included, and through mesh-link-memory as a
dev dependency only (R-017, `cargo xtask arch-check`).

## Mesh crates (`mesh/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| mesh-types | The plain values of the mesh contract: `NodeId`, `Topic`, `Pattern`, `Subscriptions`, `MAX_PAYLOAD_LEN`, `Source`. Pure, no encoding (ADR 0012, ADR 0013) | — |
| mesh-wire | Frame encoding/decoding. Pure. | mesh-types |
| mesh-identity | Node keys, signed peer assertions. Pure. | mesh-wire |
| mesh-proto | Protocol state machines. Sans-IO. | mesh-wire, mesh-identity |
| mesh-link | Link contract (traits/types) every transport implements | — |
| mesh-link-tls | TLS 1.3 for links: the config QUIC uses, and `Secured`, which turns any raw channel into an authenticated, encrypted link (ADR 0009) | mesh-link, mesh-identity |
| mesh-link-quinn | QUIC implementation of mesh-link | mesh-link, mesh-link-tls, mesh-wire, mesh-identity |
| mesh-link-memory | In-memory implementation of mesh-link for tests: raw channels and a beacon between nodes of one process, with a range table that can change while they run. No socket, no keys, no seed (ADR 0015) | mesh-link |
| mesh-runtime | Drives mesh-proto over any mesh-link | mesh-proto, mesh-link, mesh-wire, mesh-identity |
| mesh-sim | Deterministic simulator driving mesh-proto directly | mesh-proto, mesh-wire, mesh-identity |
| mesh-node | The composition: builds a running node, picks concrete link(s); embeddable (ADR 0005) | all product crates except mesh-sim |
| meshd | Command-line wrapper over mesh-node | mesh-node |

```
mesh-types ← mesh-wire ← mesh-identity ← mesh-proto ← mesh-runtime ← mesh-node ← meshd
                                              ↑            ↑           ↑
                                           mesh-sim    mesh-link ← mesh-link-tls ← mesh-link-quinn
                                                           ↑
                                                       mesh-link-memory   (tests: through start_with)
```

## Coordination crates (`coordination/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| coordination-proto | Envelopes, their codec, the entity and task stores and the engine; the traits an application's types implement. Sans-IO | mesh-types |
| coordination-sim | Deterministic: one coordination-proto engine per node of a mesh-sim network | coordination-proto, mesh-sim, mesh-types |
| coordination-node | The composition: `start(Config)` builds a mesh node over QUIC and drives the engine over it, and `start_on` does the same on the `MeshParts` of a mesh node the caller built with mesh-node (docs/adr/0015); its `CoordinationHandle` is the interface applications program against, and an application reads entities through its subscriptions (`subscribe`, docs/adr/0013) | coordination-proto, mesh-node; mesh-link-memory in tests |

```
mesh-types ← coordination-proto ← coordination-sim
                                ← coordination-node
mesh-sim   ← coordination-sim
mesh-node  ← coordination-node
mesh-link-memory ⇠ coordination-node   (dev dependency only)
```

An application of the coordination layer depends on coordination-node only and starts
with one call, `coordination_node::start(Config)`; `Config` holds what a node must be
told to join a mesh (key, listen address, trusted nodes, static dials, discovery) and
nothing that tunes one. Whatever else, such as its own link or protocol timing, it
builds with mesh-node and passes to `start_on`. coordination-node re-exports from
mesh-node only the types its own signatures name.

coordination-node reads its own clock and OS randomness in `src/sys.rs`, as mesh-runtime
does in its own; no other coordination file does (R-001, R-002).

## The mesh contract

Applications program against mesh-node's re-exported contract (`MeshHandle`,
`Deliveries`, `Delivery`, `Source`, `Topic`, `Pattern`, `Status`): `send` to one
node (docs/adr/0005), `subscribe` and `unsubscribe` to exact or prefix patterns, and
`publish` on a topic to the nodes that subscribe to it, along a delivery tree every
node computes from its LSDB (docs/adr/0013). They embed mesh-node in their own process.
A delivery's `Source` says how it arrived and how far its node can be trusted: a
send names the sender it claims, a publish its verified origin and topic
(docs/adr/0012). The same values, without any frame, are mesh-types, which is all a
crate above the mesh may name besides mesh-node and mesh-sim.

## <a id="sans-io"></a>Sans-IO

mesh-proto contains state machines only. Everything nondeterministic enters as an input
and leaves as an output:

- inputs: received frames, link up/down events, timer expiries, the current time, random values
- outputs: frames to send, timers to arm, payloads to deliver, links to open/close

This is what makes deterministic simulation (mesh-sim) and model checking possible.
Enforced at three levels: dependencies (R-011, arch-check), std APIs named in pure crates
(R-016, ast-grep), and forbidden calls anywhere outside sanctioned sites (R-001..R-005, clippy).

## <a id="links"></a>Links are swappable

A *link* is a point-to-point connection between two neighbouring nodes. QUIC (quinn)
is the first implementation; others (raw UDP, radio, serial, in-memory) must be addable
without touching mesh-proto or mesh-runtime.

- mesh-link defines the contract and knows no transport (R-012 forbids quinn/rustls/socket2 there).
- mesh-runtime is generic over the contract and may not depend on any concrete link (R-012).
- Only mesh-node (the composition, which meshd wraps) names a concrete link.
- mesh-sim does not use links at all; it models the network below mesh-proto (R-013).
- Finding neighbours (ADR 0004, ADR 0007) follows the same split: mesh-link defines the
  `Beacon` contract (datagrams and interface events per interface), mesh-proto's
  `Discovery` decides whom to dial and enforces the neighbour limit, mesh-runtime wires
  them and executes refusals, and the concrete beacon (IPv6 link-local multicast in
  mesh-link-quinn) is chosen by mesh-node.

An embedder can also supply its own raw channels and beacon through mesh-node's
`start_with` and `start_with_static` (docs/adr/0008, docs/adr/0009). mesh-link-memory
is such a pair, in memory: tests above the link run the real mesh-proto, mesh-runtime
and TLS over it without binding a socket (docs/adr/0015). The channels
carry bytes only; mesh-node secures each one with the same TLS 1.3 as QUIC
(mesh-link-tls), so the embedder never handles keys, and mesh-node still names no
concrete link there.

The contract is decided in docs/adr/0002: a link is one reliable, ordered, message-oriented
channel to one peer, and exists only once that peer is authenticated and trusted.
