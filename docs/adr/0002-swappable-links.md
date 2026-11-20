# 0002: Swappable links, quinn first

Status: accepted

## Context

Nodes talk to neighbours over point-to-point links. QUIC (quinn) gives mutual TLS auth,
stream multiplexing, unreliable datagrams and connection migration. Target environments
(denied, disrupted, intermittent, low-bandwidth) may need other transports later.

## Decision

- quinn is the first link implementation (mesh-link-quinn).
- The link contract lives in mesh-link, which knows no transport.
- mesh-proto never sees links directly; mesh-runtime adapts link events to protocol inputs.
- Only the composition root chooses concrete links.

### Contract shape (decided at the start of Phase 2)

- A link is one **reliable, ordered, message-oriented** channel to one peer.
  Messages are at most `MAX_MESSAGE_LEN` = 65535 bytes, equal to mesh-wire's
  `MAX_FRAME_LEN` (a mesh-runtime test pins the two together, because mesh-link may
  not depend on mesh-wire).
- A link only exists once the peer is **authenticated**: the transport proves the peer
  holds the private key of an Ed25519 public key and that key is trusted. The link
  reports that key as `PeerKey` (32 bytes, the same bytes as the peer's `NodeId`).
- A link splits into a sending half and a receiving half so the runtime can read and
  write concurrently. Any error ends the link; there is no partial recovery.
- A transport accepts inbound links and dials outbound ones to a transport-specific address.
- Unreliable channels, priorities and per-message QoS are out of scope for the MVP.

### Peer authentication binding

- mesh-proto's `link_up` takes the authenticated peer `NodeId`. A Hello whose sender is
  not that peer is dropped, so a neighbour can no longer claim to be someone else
  (closes the gap noted in ADR 0003).
- mesh-link-quinn authenticates with TLS 1.3 using the node's own Ed25519 key, preferring
  raw public keys (RFC 7250) so no X.509 is involved. If the rustls version pinned by
  quinn cannot do that, a self-signed certificate carrying the same key is used and
  only its public key is checked. Either way trust comes solely from the static trust
  list of ADR 0003; there is no CA.

### Runtime concurrency and time

- One task owns the `Node` and is the only place protocol state changes.
- Per-link reader and writer tasks move bytes between the link halves and that task
  through channels. They are spawned only by the runtime supervisor (R-003), which
  is the sole spawn site and turns a task's exit or panic into `link_down`.
- The runtime's clock is tokio's, read in one place and converted to mesh-proto
  `Time`; tests pause and advance it.

## Consequences

- A slow peer only fills its own writer queue; it cannot stall the protocol task.
  The queue is bounded and a full queue ends the link, as ADR 0003 has no flow control.
- Inbound handshakes must not serialize: one host that sends a single packet and goes
  quiet must not delay other peers. mesh-link-quinn runs up to 64 handshakes
  concurrently inside `accept` and bounds each by quinn's 10 s idle timeout. A flood
  of 64 stalled handshakes still delays new inbound links by up to 10 s; outbound
  dials are unaffected.
- Every link type must authenticate its peer before reporting it, so a transport
  without built-in authentication (raw UDP, serial) needs its own handshake.

## Enforced by

R-011, R-012, R-013 (harness/arch.toml); R-003 for the supervisor; the
`MAX_MESSAGE_LEN` test in mesh-runtime; mesh-proto tests for the Hello sender rule.
