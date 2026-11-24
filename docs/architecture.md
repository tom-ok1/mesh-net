# Architecture

Crate boundaries. The protocol and MVP scope are decided in docs/adr/0003, the link
contract in docs/adr/0002. Crate names and boundaries are enforced by `harness/arch.toml`.

## Crates

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| mesh-wire | Frame encoding/decoding. Pure. | — |
| mesh-identity | Node keys, signed peer assertions. Pure. | mesh-wire |
| mesh-proto | Protocol state machines. Sans-IO. | mesh-wire, mesh-identity |
| mesh-link | Link contract (traits/types) every transport implements | — |
| mesh-link-tls | TLS 1.3 for links: the config QUIC uses, and `Secured`, which turns any raw channel into an authenticated, encrypted link (ADR 0009) | mesh-link, mesh-identity |
| mesh-link-quinn | QUIC implementation of mesh-link | mesh-link, mesh-link-tls, mesh-wire, mesh-identity |
| mesh-runtime | Drives mesh-proto over any mesh-link | mesh-proto, mesh-link, mesh-wire, mesh-identity |
| mesh-sim | Deterministic simulator driving mesh-proto directly | mesh-proto, mesh-wire, mesh-identity |
| mesh-node | The composition: builds a running node, picks concrete link(s); embeddable (ADR 0005) | all product crates except mesh-sim |
| meshd | Command-line wrapper over mesh-node | mesh-node |

```
mesh-wire ← mesh-identity ← mesh-proto ← mesh-runtime ← mesh-node ← meshd
                                 ↑            ↑           ↑
                              mesh-sim    mesh-link ← mesh-link-tls ← mesh-link-quinn
```

Applications program against mesh-node's re-exported contract (`MeshHandle`,
`Deliveries`, `Delivery`, `Addressed`, `Topic`, `Status`): `send` to one node and
`publish` to every node (docs/adr/0005). They embed mesh-node in their own process.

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
`start_with` and `start_with_static` (docs/adr/0008, docs/adr/0009). The channels
carry bytes only; mesh-node secures each one with the same TLS 1.3 as QUIC
(mesh-link-tls), so the embedder never handles keys, and mesh-node still names no
concrete link there.

The contract is decided in docs/adr/0002: a link is one reliable, ordered, message-oriented
channel to one peer, and exists only once that peer is authenticated and trusted.
