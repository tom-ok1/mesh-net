# 0009: The mesh secures raw links itself

Status: accepted. Supersedes the authentication part of ADR 0008.

## Context

ADR 0008 let an embedder supply its own link through mesh-node's `start_with`. The
link had to authenticate its peer itself (ADR 0002): mesh-identity offered a link
proof, a signature over both node ids and two fresh nonces, and each embedder ran its
own handshake with it.

Review of the first embedder (drone-mesh's simulated radio) showed that this leaves
the mesh's trust model in the embedder's hands, and that the proof alone is not
enough:

- The proof authenticates the handshake, not what follows. A link without
  encryption can be taken over by whoever relays its bytes: it forwards the handshake
  unchanged, then alters or injects messages. Data frames (unicast) are not signed
  end to end, so an injected Data frame is accepted as coming from the authenticated
  neighbour. QUIC is safe only because TLS protects every byte after the handshake.
- Protecting the bytes needs a key exchange bound to the handshake, record
  encryption with sequence numbers, and care with nonces. Asking every embedder to
  build that is asking each to write its own secure channel.
- The embedder passed the node's seed and trust list twice, to its link and to
  mesh-node, and nothing checked they matched.
- In TLS 1.3 and in the link-proof handshake alike, the side that finishes first can
  report a link before the other side has accepted it.

## Decision

- mesh-link gains `RawTransport`: unauthenticated message channels. A raw channel
  knows no keys. It carries messages of at most `MAX_MESSAGE_LEN` bytes in order or
  fails, and fails rather than wait forever on a silent peer until the session is up.
  It need not detect tampering, reordering or loss.
- A new crate, mesh-link-tls, holds the TLS 1.3 configuration every link uses (moved
  from mesh-link-quinn): both ends present their node's Ed25519 key as a raw public key
  (RFC 7250) and accept only a trusted peer. Its `Secured<R: RawTransport>` runs that
  TLS over each raw channel and is a `Transport`: the peer key comes from the TLS
  handshake, and every message after it is encrypted and authenticated, so a channel
  that drops, reorders, alters or injects bytes ends the link. The ALPN differs from
  QUIC's (`mesh-raw/1` against `mesh/1`), so a session of one kind is never accepted as
  the other.
- The acceptor confirms the session with one byte after it has checked the dialer's
  key, and the dialer reports its link only after that byte, as QUIC does with its
  stream preamble. No side reports a link the other has refused.
- Inbound handshakes run concurrently inside `accept`, up to 64, as in
  mesh-link-quinn; the raw channel's own failure bounds how long a stalled one is kept.
- mesh-node's `start_with(config, raw, beacon)` and `start_with_static(config, raw)`
  take a `RawTransport` and wrap it in `Secured` with the seed from `LinkConfig`. The
  seed is given once and never reaches the embedder. `start_with_static` builds the
  node `start` builds with `Discovery::Off` (no neighbour limit on accepted links);
  `start_with` the node with discovery. `start`, `start_with` and `start_with_static`
  share one composition.
- The link proof (`LinkTranscript`, `NodeKey::sign_link_proof`,
  `TrustedKeys::verify_link_proof`) is removed, with mesh-node's re-exports of keys and
  authenticated-link types: an embedder needs none of them.
- Alternatives considered:
  - Keep ADR 0008 and require each embedder to add a key exchange and record
    protection, possibly with a channel-binding value in the link proof. Rejected: it
    leaves the trust model to each embedder and multiplies secure-channel code.
  - Noise (for example the `snow` crate) over the raw channel, binding the Noise
    static key to the Ed25519 node key with a signature. Rejected: a second
    authenticated key exchange next to QUIC's TLS, a new cryptographic dependency, and
    a custom identity binding to review, where TLS 1.3 with raw public keys already
    does all of it and is already reviewed in this workspace.
  - Wrap QUIC itself over the raw channel. Rejected: QUIC needs datagrams and its own
    loss recovery and timers, which a raw message channel neither needs nor offers.

## Consequences

- An embedder implements byte transport only. It cannot weaken authentication, and
  the guarantees ADR 0002 asks of a link hold for every link because mesh-net provides
  them itself.
- QUIC and every raw link authenticate with the same code and the same trust list.
- TLS adds about 22 bytes per record and a 4-byte length per message; a message of
  `MAX_MESSAGE_LEN` spans several raw messages.
- mesh-link-quinn now depends on mesh-link-tls for its TLS configuration.
- A raw channel that silently stops delivering during the handshake is not seen by
  any mesh timer; its own failure must end it. After the handshake the dead interval
  finds it as before.
- A channel that loses messages cannot carry a link: TLS ends the link at the first
  gap. Lossy datagram links need a different session layer and their own ADR.

## Enforced by

- R-012 (harness/arch.toml): mesh-link-tls depends only on mesh-link and
  mesh-identity, and mesh-node stays the only crate that names a concrete link.
- mesh-link-tls `tests/secured.rs`: both ends authenticate and messages of every size
  up to `MAX_MESSAGE_LEN` cross; a dialer outside the acceptor's trust list gets no
  link on either side; an acceptor outside the dialer's trust list is untrusted; bytes
  injected, altered or dropped by the channel end the link; an oversized message is
  refused.
- mesh-node `tests/custom_link.rs`: an in-memory radio written outside the crate, using
  only mesh-node's re-exports and never a key, relays a send over static links,
  discovers neighbours, drops and restores routes with range, and gives no link to a
  peer outside the trust list.
- The raw-channel contract (order or fail, fail on silence) is prose on `RawTransport`;
  breaking it costs liveness, not authenticity.
