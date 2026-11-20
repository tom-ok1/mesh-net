# 0002: Swappable links, quinn first

Status: accepted (boundary); contract shape open

## Context

Nodes talk to neighbours over point-to-point links. QUIC (quinn) gives mutual TLS auth,
stream multiplexing, unreliable datagrams and connection migration. Target environments
(denied, disrupted, intermittent, low-bandwidth) may need other transports later.

## Decision

- quinn is the first link implementation (mesh-link-quinn).
- The link contract lives in mesh-link, which knows no transport.
- mesh-proto never sees links directly; mesh-runtime adapts link events to protocol inputs.
- Only the composition root chooses concrete links.

## Open (decided in the MVP design session)

- Contract shape: stream vs message oriented, reliable vs unreliable channels, priorities, MTU.
- Peer authentication binding between the link (TLS) and mesh-identity.

## Enforced by

R-011, R-012, R-013 (harness/arch.toml).
