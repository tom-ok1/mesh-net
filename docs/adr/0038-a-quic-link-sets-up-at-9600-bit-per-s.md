# 0038: A QUIC link sets up at 9 600 bit/s

Status: proposed. Amends ADR 0003 (a link is kept from the dead interval by any
frame of its peer, not only by a Hello) and records the QUIC link changes of
commit 1fa7629, which had no ADR, besides the decision on the initial round trip.

## Context

On the netns run, `limited-9k6` carries 9 600 bit/s each way (ADR 0023). QUIC
pads every datagram that holds an Initial packet to 1 200 bytes (RFC 9000, 14.1),
and with the 62 bytes a veth adds (Ethernet 14, IPv6 40, UDP 8) one such datagram
is 1.05 s on the wire. The first round trip of a handshake is over 2 s.

Commit 1fa7629 came from the netns run on `limited-9k6` never forming a link: the
dialer reported its link at the end of its own handshake, the acceptor 3.4 s or
more later, and the dialer closed the link as dead at 4 s, before the acceptor's
first Hello. It changed three things at once, and said the ADR would follow once
the netns run showed which were needed. No run has played them one by one since;
this ADR records them as they are.

Then quinn's own timing. Until it has a sample, quinn assumes a round trip of
333 ms, so its first probe timeout (RFC 9002, 6.2) is 333 ms plus four times half
of it, about 1 s, shorter than one padded datagram on the wire. Each end resends
its padded flight before the first answer can arrive, and the resends queue
ahead of what follows. Measured through a UDP relay on 127.0.0.1 that paces each
direction to 9 600 bit/s and counts each datagram 62 bytes longer, two endpoints
configured as messaging-link-quinn configures them, by the initial round trip
they assume:

| Initial round trip | Dialer's link up | Dialer sent | Acceptor sent |
|--------------------|------------------|-------------|---------------|
| 333 ms (quinn's default) | 5.75 s | 12 datagrams, 5.2 KB | 12 datagrams, 5.0 KB |
| 600 ms | 6.3 s | | |
| 800, 1 000 or 1 500 ms | 3.54 s | 8 datagrams, 2.7 KB | 6 datagrams, 1.6 KB |

At 600 ms the first probe timeout, about 1.8 s, still fires before the first answer
at about 2.1 s, and costs more than it did at 333 ms. From 800 ms on nothing is
resent and the time is the air of what the handshake needs.

## Decision

A link of messaging-link-quinn:

- **Assumes a round trip of 1 s until it has measured one** (quinn's
  `initial_rtt`). The first probe timeout is then about 3 s, past the first round
  trip of a handshake at 9 600 bit/s, about 2.1 s, with 0.9 s to spare. 1 s is in
  the middle of the range where nothing was resent: 800 ms leaves its timeout,
  about 2.4 s, 0.3 s past that round trip, and 1 500 ms only delays the resend of
  what was really lost.
- **Is reported by the dialer only once the acceptor has confirmed it**
  (1fa7629). The dialer opens the stream with its preamble byte; the acceptor,
  once it has read and checked it, answers with a confirmation byte and reports
  its link; the dialer reports its link once it has read that byte. In TLS 1.3 the
  client finishes before the server has checked the client's key, so before this
  the dialer reported a link, and started its dead interval, seconds before the
  acceptor had one at 9 600 bit/s, or for one the acceptor refused. It is what
  messaging-link-tls does (ADR 0009, which said QUIC did this already; its
  preamble did not answer). The wire changes, so the ALPN is `mesh/2`, and a node
  of before does not link with one of after.
- **Sends no MTU probes** (1fa7629): it keeps to QUIC's 1 200-byte datagrams. A
  probe is 1 326 bytes, over a second of a 9 600 bit/s link, ahead of the first
  frames, and a link of the mesh carries small frames.

And messaging-proto (1fa7629):

- **Every frame of a link's peer that decodes keeps the link from the dead
  interval**, not only a Hello, since on a slow link a Hello can wait behind other
  frames for longer than the dead interval. A Hello that names another sender does
  not keep it. Only a Hello says whom the peer hears, so only a Hello makes an
  adjacency two-way, as before. ADR 0003 said an adjacency goes down after the
  dead interval without a Hello; it now goes down after the dead interval without
  a frame.

Not taken:

- The initial round trip as a field of `QuinnConfig`, set from the rate of the
  link. A link does not know its rate, and no embedder has asked; 1 s is right for
  the slowest profile and costs a fast link only on a loss before its first sample.
- Smaller handshake flights. The padding is QUIC's, against amplification; the
  certificates are already raw public keys (RFC 7250).

## Consequences

- At 9 600 bit/s a handshake resends nothing it did not lose. The test below,
  before and after the change, both ends until each reports its link: before, 7
  padded datagrams, the dialer 11 datagrams and 5 185 B, the acceptor 11 and
  4 913 B, both up at 5.7 s; after, 3 padded datagrams, the dialer 7 and 2 691 B,
  the acceptor 5 or 6 and about 1 600 B, both up at 3.5 to 3.6 s.
- A first handshake packet really lost is resent after about 3 s instead of
  about 1 s, on every link. Once a link has its first sample of the round trip,
  quinn times it by what it measured, so a fast link is otherwise unaffected.
- This does not meet N2 on `limited-9k6`, whose bound is 5 s. A handshake that
  resends nothing still sends three padded datagrams, the dialer's Initial, the
  acceptor's Initial and the dialer's answer to it, each 1.05 s on the wire, and
  the small ones besides: about 3.4 s of air per link, before discovery and the
  first Hello. Whether N2 is measured from when the links settle is open in
  ADR 0037.
- Which of the three changes of 1fa7629 the netns run needed was not measured one
  by one; they stay because each removes a cause the reasoning above names.
- A peer that sends frames but no Hello keeps its link up and its adjacency at
  whatever the last Hello made it.

## Enforced by

- messaging-node's test `quic_handshake`,
  `a_handshake_at_9600_bit_per_s_resends_no_padded_datagram`: two QUIC transports
  bound as messaging-link-quinn binds them, through a relay on 127.0.0.1 that
  carries each datagram across messaging-link-memory's radio shaped to 9 600 bit/s
  each way, counted 62 bytes longer; at most three datagrams of 1 200 bytes or
  more before both ends report the link. It fails with quinn's default initial
  round trip (7). It runs in real time, about 3.5 s, because the endpoints' sockets
  do not follow paused time; the waiting is the radio's (R-002, ADR 0023), which is
  why it lives in messaging-node and not in messaging-link-quinn.
- messaging-link-quinn's tests `confirm.rs`:
  `the_dialer_has_its_link_only_once_the_acceptor_confirmed_it` and
  `a_dialer_refuses_a_link_whose_confirmation_is_another_byte`.
- messaging-proto's test
  `a_link_that_hears_only_other_frames_than_hello_is_not_dead_until_they_stop`.
- That a link sends no MTU probes nothing checks but the line of configuration.
