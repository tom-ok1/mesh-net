# 0008: Embedders supply their own link and beacon

Status: accepted. Its authentication part (the link proof, and links that
authenticate themselves) is superseded by ADR 0009: embedders now supply raw channels
and the mesh secures them.

## Context

ADR 0002 made links swappable: mesh-runtime is generic over the mesh-link contract
and only the composition names a concrete link. ADR 0005 made that composition,
mesh-node, embeddable. But mesh-node's only entry point, `start`, builds QUIC and
the link-local beacon itself, so a process that embeds mesh-node cannot use any
other link without rebuilding the composition (`Node::new`, `Discovery::new`, the
start time and the discovery RNG seed) from mesh-proto and mesh-runtime directly.
Such a copy drifts every time mesh-node changes.

The first embedder that needs this is a drone simulation (drone-mesh). Its nodes
run in separate containers, and a central process models radio range: frames and
beacon datagrams between two nodes are delivered only while they are in range. It
needs the real control plane (Hello, LSA, routing, discovery, relaying) over that
modelled medium, and QUIC on real hardware, with the same application code.

A link that is not QUIC has no TLS. ADR 0002 already requires every link type to
authenticate its peer before reporting it, but mesh-node offers an embedder no way
to prove or check possession of a node key, so each embedder would invent its own
signature scheme over the node's Ed25519 key, without domain separation from the
signatures the protocol already makes.

## Decision

- mesh-node gains `start_with(config, transport, beacon)`, generic over any
  `T: Transport` and `B: Beacon<Addr = T::Addr>`. It builds exactly the node `start`
  builds (same `Node`, `Discovery`, start time and RNG seed), from a `LinkConfig<A>`
  that carries the seed, trust list, neighbour, protocol and runtime settings, and
  dials in the link's own address type. `NoBeacon` gives static links only. It
  returns `StartedWith`, which is `Started` without the QUIC address.
- `start(config)` keeps its signature and behaviour and stays the QUIC default.
- `Runner` no longer names the link: it holds the runtime's future boxed, so nodes
  over any link are driven the same way and `start` and `start_with` share it.
- mesh-identity gains a link proof. `NodeKey::sign_link_proof(peer, transcript)`
  signs `mesh-link-proof-v1 || signer || peer || dialer_nonce || acceptor_nonce`,
  and `TrustedKeys::verify_link_proof(signer, me, transcript, proof)` checks it
  against the trust list. The tag separates it from LSA, announcement and Flood
  signatures; naming both ends stops a proof being reflected back or replayed to
  another peer; the two fresh nonces stop it being reused in a later handshake.
- mesh-node re-exports what an embedder needs to implement a link without
  depending on mesh-link, mesh-identity or mesh-wire itself: the mesh-link traits
  and types (`Transport` and `Beacon` as `LinkTransport` and `LinkBeacon`, so they
  do not clash with the application contract), `NodeKey`, `TrustedKeys`,
  `LinkTranscript`, `Signature` and the verification errors.
- The contract an embedder's link must keep is written on `start_with`:
  1. A link is reported only for a peer that proved it holds the key it is reported
     under and is on the trust list; otherwise `LinkErrorKind::Untrusted`.
  2. Messages up to `MAX_MESSAGE_LEN` arrive in order, unchanged and once, or the
     link fails; any error ends the link. A link that silently stops delivering is
     allowed: the dead interval finds it.
  3. A beacon reports each interface up before any datagram on it, never reports a
     datagram's source, and never waits on a timer (R-002).

## Consequences

- An embedder can run the real control plane over a link mesh-net has never seen,
  in its own crate, and follow mesh-node's composition when it changes.
- R-012 still holds: `start_with` names no concrete link, and mesh-node stays the
  only crate that does (QUIC, in `start`).
- mesh-net cannot check that an embedder's link keeps the contract. A link that
  reports an unauthenticated peer breaks the trust model for the whole mesh; that is
  the embedder's responsibility, as for any code holding a node's seed.
- `Runner` costs one allocation per node.

## Enforced by

- R-012 (harness/arch.toml): mesh-node remains the only crate with a concrete link.
- mesh-node `tests/custom_link.rs`: an in-memory radio link and beacon written
  outside the crate, using only mesh-node's re-exports, relay a send over static
  links, discover neighbours, drop the route when a node leaves range and relink
  when it returns, and refuse a peer outside the trust list.
- mesh-identity `tests/identity.rs`: link proofs verify only for their signer, peer
  and transcript, are refused from untrusted keys, and do not verify as Flood
  signatures.
- The contract items an embedder's link must keep are prose on `start_with`; nothing
  in mesh-net can enforce them on code it does not contain.
