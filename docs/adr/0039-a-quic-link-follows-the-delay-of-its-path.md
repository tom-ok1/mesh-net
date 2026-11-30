# 0039: A QUIC link follows the delay of its path

Status: proposed. Amends ADR 0026 (L17: what a QUIC link holds, and "a smaller
figure keeps a frame fresher inside the link"), ADR 0031 (the netns run on
`limited-9k6`: what waits, waits in quinn) and ADR 0019 (L17 reworded). Answers
ADR 0037's open question "the send window at low rates". The wire format does not
change.

## Context

On `limited-9k6` under the nominal load, rows T6 and T2 of the netns run were unmet
(ADR 0037, Consequences): data spent 20 to 35 s inside each link. The runtime's
schedule hands a link a frame only when the link's writer is idle and thins older
publishes (ADR 0026), so the backlog was meant to wait above the link, where the
schedule decides. It waited below it.

**Measured** in the investigation of 2026-11-30, on the netns run and in a
userspace reproduction (two quinn endpoints configured as `bind_with` does, through
a UDP relay that models netem: 9 600 bit/s, each datagram charged its length and
62 bytes, a limit of 256 packets, a backlogged writer with a hop of its task between
frames):

- quinn holds up to its send window (L17, 16 KiB) of unacknowledged stream data,
  first in, first out: at least 13.7 s of air at 9 600 bit/s, below the schedule,
  where neither its priorities nor its thinning reach.
- quinn's congestion controllers (Cubic, the default, and BBR) did not bind: their
  windows grew far above 16 KiB (BBR's to 266 KB), so the send window was the only
  limit. Then each acknowledgement frees one packet's worth of the window and quinn
  sends that much at once: packets fragment and never merge again. On the netns run
  a packet averaged 163 bytes, 65 of them stream data and 98 overhead that netem
  charges (62 of Ethernet, IPv6 and UDP, and QUIC's header and tag). The 16 KiB
  then took 42 KB and 35 s of air, netem's limit of 256 packets overflowed, and the
  goodput of frames fell to about 40% of the rate. `lost_packets` stayed 0: spurious
  retransmission was not the amplifier.
- A fixed congestion window of 2 600 bytes, two full datagrams, kept the relay's
  queue at one packet and every packet full (quinn waits until a full datagram fits
  in the congestion window), with a goodput of 990 to 1 160 bytes a second, and
  left a frame inside the link for the send window over the rate: 2.0, 3.6, 7.3 and
  14.7 s for 2, 4, 8 and 16 KiB.

### The first design, and why its links died

The first design of this ADR had the same controller and let a link hold its
congestion window and one datagram: the datagram beyond the window was there so
that quinn found a full datagram waiting the moment an acknowledgement opened the
window. Its relay carried data one way. The first netns run with it, on top of
ADR 0038's initial round trip, had the netem backlog at 2.2 to 3.4 s of air where it
had been 35 s, dropped nothing and met T2, and every other profile's cells were as
expected; but on `limited-9k6` under the nominal load links closed as `dead`, n0 to
n1 at 33 s and again at 48 s and n3 to n4 at 110 s, and N1, L4, T6 and N2 were
unmet. Before it no link of that cell closed.

**Shown** on 2026-11-30, by a test that loads a link both ways: two nodes started as
an application starts them, over QUIC through a relay that carries each datagram
across the in-memory radio shaped to 9 600 bit/s each way and charges it 62 bytes,
each node publishing four bodies of 200 bytes a second and notifying the other every
2 s (`messaging-node/tests/slow_quic_link.rs`). With the first design both nodes
lost the adjacency 44 s after the link came up, and one of them heard no publish
for 10.1 s. The round trips the controllers measured went from 2.1 to 2.8 s, then
to 6.9 s, and then no acknowledgement came at all; no loss was declared.

**Read from quinn-proto 0.11.19** (`Connection::poll_transmit`): when a packet
number space has stream data to send and the congestion window has no room for a
datagram, quinn skips the space, and the acknowledgements it owes go with it; an
acknowledgement alone is sent only when the space has nothing else to send. So a
link that held data behind its window acknowledged nothing until its window opened,
and its window opened only on its peer's acknowledgements. With both ends loaded and
both windows full at once each waited for the other, until a probe timeout, which
quinn sends past the window. By then the round trip and its variance were seconds,
the probe timeout longer than the runtime's dead interval of 4 s, and the runtime
ended the link. A link loaded one way, as the first relay was, never meets this: its
peer has nothing waiting. Neither does Cubic: its window never binds.

### A message larger than the window

The second design took any message when nothing was in flight, so a message larger
than the window went into quinn whole and waited behind the window, and the
acknowledgements with it. A review on 2026-11-30 found it on a path with ample rate
and a long delay: two nodes 250 ms apart each way, each publishing one body a second
to the other (the test of the first design with the body and path changed). With
bodies of 16 KiB or 32 KiB both nodes lost the adjacency 4.6 s after the link came
up, where the version before this ADR kept it; at the link, with both ends
backlogged with frames of 32 KiB or 64 KiB, a `send` took up to 12 s against 3.5 s
before. Each end held a message behind its window and owed the other its
acknowledgements, as in the first design, until a probe timeout; the acknowledgement
that came then read as a round trip of 1.4 to 1.9 s on a path of 500 ms, which
`QueueDelay` took for a queue, cutting the window to its least with slow start over,
so every message after spanned several round trips, each with acknowledgements held
back.

## Decision

messaging-link-quinn has a congestion controller of its own, `QueueDelay`, which
follows the delay of the path and is configured with no rate; a link takes a
message in pieces, each only when its congestion window lets quinn send all of it
at once, so it never holds stream data the window keeps back; and a link asks its peer to hold an
acknowledgement up to 200 ms, so that it rides on the peer's data. The configured
send window stays the ceiling.

### The congestion window follows the queue

- Each batch of acknowledgements gives one sample: the round trip of the latest
  packet it acknowledges (`now - sent`, which includes the peer's delay in
  acknowledging). The least sample of the connection is the round trip with no
  queue.
- The queue a link accepts, its target, is half the least round trip and at least
  300 ms: the 200 ms a peer may hold an acknowledgement back, and 100 ms for the
  jitter of a busy host. Half the round trip is above the jitter of the profiles, a
  fifth of the one-way delay each way, which adds at most 40% of the least round
  trip.
- While samples stay within the target the window doubles each round trip (slow
  start), until the first sample above it, and then grows by one datagram each
  round trip, as NewReno does. It grows on acknowledgements that quinn did not count
  as limited by the application, or that came while the link's writer was held back
  by the window (below): the writer leaves room in the window by design, which quinn
  counts as limited by the application.
- A sample above the target cuts the window, at most once for each round trip (only
  a packet sent after the last cut can cut again), to what carries the same rate
  with the queue at the target: `window * (least + target) / sample`, and never
  below three datagrams and a quarter, 3 900 bytes: room for two datagrams in flight
  and for the datagram of room quinn asks before it sends.
- A loss alone is not congestion: a queue that grows shows in the round trip before
  it overflows, and the losses of a DDIL link are mostly not of a queue. Persistent
  congestion (RFC 9002, 7.6) starts over from the least window, doubling.
- A link starts with four datagrams, 4 800 bytes.

On 9 600 bit/s a datagram is up to 1.05 s of air, more than the target, so the
window sits at its least. On a fast path, or a long one with ample rate, the samples
stay at the least round trip and the window grows past the send window, which then
binds as before.

### A link takes only what it sends at once (amends ADR 0026, L17)

Each connection gets a transport configuration of its own, whose controllers share a
`Gate` with the link's sender: the window, the bytes in flight as quinn counted them
when acknowledgements last came, the bytes the sender wrote since, with 64 bytes for
each datagram a message takes, the bytes of every datagram sent, and a wake-up on
each change. `send` writes a message in pieces: it waits until the window, on top
of what is in flight and written, has room for a piece with a datagram of room left,
which is what quinn asks before it sends; writes as much of the message as fits; and
waits until quinn has sent as many bytes, so that the next piece is weighed against
a window that holds this one. A piece is at least a datagram's worth, but for the
last of a message, and with nothing in flight a datagram's worth is taken whatever
the window, so a message is never starved; a message larger than the window takes
several round trips. So the connection never holds stream data behind its window,
whatever the size of the message, and never owes an acknowledgement it cannot
send. The pieces are written one after another on the one stream, so the frame
arrives whole and in order. `send` still returns when the link has taken the whole message, so the
runtime still hands a frame over only when the writer is idle; the frames the window
keeps back wait in the schedule above, where ADR 0026 orders, replaces and drops
them.

What this costs is the full datagrams of the first design: quinn sends what is
written at once, so on a slow path a datagram is about one frame, and each carries
its own header and the 62 bytes the path charges. The datagram that acknowledges is
mostly the peer's own data, since the peer holds its acknowledgement up to 200 ms
(quinn's ACK_FREQUENCY, never longer than the round trip): in the test loaded both
ways the datagrams of under 100 bytes, acknowledgements alone, went from 358 of 726
at quinn's default of 25 ms to 145 to 157 of about 570, and the publishes delivered
from 186 to 221 to 224.

The send window stays the configured ceiling (`QuinnConfig::send_window`,
`NodeConfig::link_send_window`), and a link the peer acknowledges nothing on takes
at most `INITIAL_UNACKNOWLEDGED`, 3 600 bytes, or the send window if it is smaller.
The contract of messaging-link does not change: a link holds no more than its
configuration states. L17 now reads: a link holds no more unacknowledged than its
configuration states, and a QUIC link only what its congestion window, which
follows the delay of the path, lets it send at once.

### Measured, after

A test fixture, `messaging-link-quinn/tests/paced_path.rs`, is the reproduction
above as a test: two `QuinnTransport`s through a relay on 127.0.0.1 that models a
netem qdisc on each direction (a rate charging each datagram its length and 62
bytes, a limit of 256 packets, a delay with a uniform jitter, a loss), with the
relay's clock an interval of 1 ms. A backlogged writer sends frames of 379 bytes,
each stamped with the time `send` was called; the queue is the packets of the rate
stage, the one on the air included, and the wait the longest a datagram waited
there for the air. The ignored test `measure` plays each path for 80 s and writes
what it saw from 20 s on to `paced_path.txt` in the target's tmp directory; debug
build, on a container of 4 cores. "Cubic" is quinn's default with the send window
of 16 KiB, as before this ADR; "first" is the first design; "after" is this one.

| Path | | Queue (packets) | Longest wait for the air (s) | Mean datagram (bytes) | Frame in link, mean / worst (s) | Goodput (bytes/s) |
|------|-|-----------------|------------------------------|-----------------------|---------------------------------|-------------------|
| 9 600 bit/s | Cubic | 174 | 27.5 | 211 | 19.4 / 24.5 | 785 |
| | first | 2 | 1.0 | 1 200 | 3.7 / 4.1 | 1 110 |
| | after | 6 | 1.7 | 417 | 2.5 / 2.5 | 957 |
| 64 kbit/s | Cubic | 97 | 3.2 | 209 | 3.2 / 3.2 | 5 157 |
| | first | 2 | 0.1 | 1 200 | 0.5 / 0.6 | 7 417 |
| | after | 9 | 0.5 | 417 | 0.5 / 0.6 | 6 396 |
| unshaped | Cubic | 0 | 0.0 | 418 | 0.0 / 0.1 | 18 700 102 |
| | first | 0 | 0.0 | 418 | 0.0 / 0.0 | 18 855 281 |
| | after | 0 | 0.0 | 418 | 0.0 / 0.0 | 15 912 532 |
| 1 s one way | Cubic | 0 | 0.0 | 364 | 1.0 / 2.2 | 8 189 |
| | first | 0 | 0.0 | 388 | 1.0 / 2.3 | 8 196 |
| | after | 0 | 0.0 | 384 | 1.0 / 2.3 | 8 196 |
| 250 ms one way | Cubic | 0 | 0.0 | 376 | 0.3 / 0.5 | 32 733 |
| | first | 0 | 0.0 | 374 | 0.3 / 0.6 | 32 759 |
| | after | 0 | 0.0 | 381 | 0.3 / 0.6 | 32 657 |
| 100 ms ± 20%, 10% lost | Cubic | 0 | 0.0 | 1 188 | 0.9 / 3.3 | 15 722 |
| | first | 0 | 0.0 | 568 | 0.3 / 1.4 | 22 214 |
| | after | 0 | 0.0 | 561 | 0.3 / 2.0 | 21 888 |

- On 9 600 bit/s the queue below the link is at most 1.7 s of air, a frame spends
  2.5 s in the link, and the goodput is 957 bytes a second, 80% of the rate: above
  Cubic's, which fragmented, and below the first design's full datagrams. On
  64 kbit/s likewise.
- On the delays with ample rate the send window binds as before: 16 KiB a round
  trip, 8 KB/s at 2 s and 32 KB/s at 500 ms. A link takes one or two round trips
  more to reach its send window when it starts, from four datagrams where Cubic
  started from about twelve.
- Unshaped, the goodput falls by about a sixth on 127.0.0.1, where the writer now
  waits for a turn of quinn's driver for each message: the processor, not the path.
- With jitter and losses the goodput rises, since a loss no longer cuts the window;
  the jitter is not read as a queue.

The test loaded both ways, 60 s after the link came up, the three side by side:

| | Adjacency lost | Longest a node heard no publish (s) | Worst publish (s) | Publishes delivered |
|-|----------------|-------------------------------------|-------------------|---------------------|
| Cubic | never | 1.5 | 16.5 | 242 |
| first | from 44 s on | 10.1 | | |
| after, three runs | never | 1.5 | 3.3 to 4.1 | 221 to 224 |

### Measured, with pieces

The review's cases, on its scratch tests, three builds side by side: "base" is the
version before this ADR (Cubic), "whole" the second design, which took a message
whole, and "pieces" this one. Two nodes, each publishing one body a second to the
other for 40 s after the link came up, with no limit of rate:

| One way | Body | | Adjacency lost | Longest silence (s) | Worst publish (s) | Publishes |
|---------|------|-|----------------|---------------------|-------------------|-----------|
| 250 ms | 32 KiB | base | never | 3.55 | 2.54 | 64 |
| | | whole | at 4.6 s | 10.15 | 3.05 | 34 |
| | | pieces | never | 2.79 | 2.29 | 74 |
| 250 ms | 16 KiB | base | never | 3.04 | 2.03 | 76 |
| | | whole | at 4.6 s | 9.38 | 2.28 | 64 |
| | | pieces | never | 2.28 | 1.27 | 76 |
| 250 ms | 4 KiB | base | never | 1.27 | 0.51 | 78 |
| | | whole | never | 4.06 | 4.82 | 64 |
| | | pieces | never | 1.77 | 0.76 | 78 |
| 50 ms | 16 KiB | base | never | 1.52 | 0.51 | 78 |
| | | whole | never | 1.77 | 0.76 | 78 |
| | | pieces | never | 1.52 | 0.51 | 78 |

The link alone, 250 ms each way with no limit of rate, both ends backlogged for
20 s, the longest a `send` took, at either end:

| Frame | base | whole | pieces |
|-------|------|-------|--------|
| 32 KiB, five runs | 1.90 to 2.09 s | 2.45 to 2.70 s | 1.50 to 1.75 s |
| 65 000 bytes, six runs | 2.62 to 3.51 s | 3.15 to 11.96 s | 2.50 to 2.87 s |

The six paths of the relay table moved by 3% at most (unshaped 16 245 998 bytes a
second, 64 kbit/s 6 389, with losses 22 590), and the test loaded both ways at 9 600 bit/s, three runs, kept the
adjacency, heard a publish at least every 1.52 s, a publish took 3.55 s at worst,
and 219 to 225 were delivered.

### Considered and not taken

The first three were measured in the investigation, on the reproduction at 72 s;
the rest on the fixtures.

- **BBR** (quinn's `BbrConfig`). Its window grew to 266 KB on 9 600 bit/s, the send
  window bound, and the fragmentation stayed: no better than Cubic.
- **A smaller send window alone** (2 KiB, with Cubic). The congestion window still
  never binds, so packets stay fragmented; the goodput fell to 193 bytes a second.
- **A fixed congestion window** (2 600 bytes). Best on 9 600 bit/s, but it caps every
  path at two datagrams a round trip: about 10 kbit/s on `disrupted-1s`, whose rate
  is ample.
- **A configured rate per link.** The link would need to be told its rate, which
  changes with the radio and which a link over a network it does not own cannot
  know; a wrong figure either throttles or queues. A delay-based window needs no
  figure.
- **A send window of the congestion window and a datagram, or twice it** (the first
  design). Full datagrams, and links that die when both ends are loaded (Context):
  anything held behind the window holds the acknowledgements back with it.
- **A shorter probe timeout, or a longer dead interval.** quinn offers no setting of
  the probe timeout, and the dead interval is how soon the runtime notices a dead
  peer (N1); both would shorten or hide the stall, not end it.
- **Ending slow start at the first loss.** On 100 ms ± 20% with 10% lost the window
  then grows by a datagram a round trip from four datagrams: 10 596, 15 256 and
  19 213 bytes a second in three runs of the test's 9 s, against 20 107 to 25 852 in
  three runs without. Cutting the window at a loss, as Cubic does, gave 15 722. The
  queue, not a loss, is what this link reacts to.
- **Counting what was written and not yet sent, instead of waiting for it to be
  sent.** Datagrams that carry no data (acknowledgements, and data sent again) cannot
  be told from the writer's own, so the count drifted below what quinn held: the test
  loaded both ways lost the adjacency at 53 s, and the relay at 9 600 bit/s timed the
  connection out. Waiting costs a turn of quinn's driver for each message.
- **Not taking the round trip of an acknowledgement that followed a probe timeout
  as a sample.** It would have spared the window the cut after a stall, not the
  stall; with the pieces no acknowledgement is held back, and the samples after a
  probe timeout are real ones of a path that lost packets.
- **Acknowledgements held 25 ms or 500 ms.** 25 ms, quinn's default, sends about one
  acknowledgement alone for each datagram of data on 9 600 bit/s; 500 ms delivered
  226 publishes against 218 at 200 ms in the test loaded both ways, and adds to every
  round trip the target must allow for.

## Consequences

- On a slow link the backlog waits above the link, where the schedule of ADR 0026
  orders, replaces and drops it: what ADR 0026 assumed L17 gave. A frame handed to a
  link on 9 600 bit/s reaches its peer within about three seconds while the link is
  backlogged, both ways, and a peer keeps hearing frames well within the dead
  interval.
- A packet lost on a slow link is sent again behind a datagram or two, not behind
  16 KiB, which ADR 0037 named as the product's own exposure.
- A slow link carries less than the first design did, about 80% of its rate in
  frames of 379 bytes, since each datagram is about one frame.
- A message larger than the window is sent in pieces over several round trips, its
  acknowledgements flowing meanwhile; on 9 600 bit/s that is a message above about
  2 500 bytes, and L19 still does not promise that such a frame arrives within the
  dead interval.
- A link that starts on a path with ample rate and a long delay carries less in its
  first one or two round trips than before.
- On a path whose bottleneck queue is shorter in time than the target (a shallow
  buffer at a high rate) the queue overflows before the delay shows it, and the link
  does not slow down for the losses: what it sends a round trip stays bounded by the
  send window, as before.
- The least round trip is that of the whole connection. A path whose delay rises for
  good, which a link between two neighbours does not have, reads the rise as a queue
  and keeps the window at its least: on the review's relay, both ends backlogged with
  frames of 379 bytes, a path that went from 20 ms to 500 ms each way delivered 60
  frames in 10 s, against 428 on a path at 500 ms from the start and 428 with Cubic.
  The pieces do not change that. A least round trip that ages would let a lasting
  queue, which a loaded slow link always has, pass for the path; it is not decided
  here.
- quinn may build the controller of a connection again, for a new path; every
  controller of a connection shares its gate, so the sender follows the one in use.
- `netns.rs`'s netem limit (ADR 0031) counts the send window in packets of 64 bytes:
  256 packets. On a rate-limited direction a link now keeps a few datagrams of about
  one frame each in netem's queue, under 2 s of air, and at its start four
  datagrams, so the limit is far above anything the queue holds; the premise of its
  comment, that the queue holds the send window, is no longer what happens. This
  ADR does not change the testbed.
- The in-process run uses messaging-link-memory, whose radio and limit are its own:
  its verdicts do not change. The simulations of a hundred nodes use messaging-sim,
  which has no link: they do not change either.
- `limited-9k6` under the light load reached N2 at 8 496 ms with the first design and
  at 7 498 ms without it, one sample of 1 s apart in one run. In the test loaded both
  ways the link came up at 4.02 s and both nodes listed each other reachable at
  4.27 s with Cubic, the first design and this one alike; nothing here shows the
  start slower.

Open, and not decided here:

- T2. A copy of a Create that spent longer inside links than the margin of O8 can
  still be offered again after the owner forgot the task. This change makes the
  time inside a QUIC link seconds instead of tens of seconds on 9 600 bit/s, and the
  owner chose not to change the protocol now; time inside a link is still not
  counted (N19).
- Jitter that reorders. On the relay, 1 s each way varying by a fifth, as
  `disrupted-1s` is, carried 1 851 to 2 361 bytes a second with Cubic and 2 106 to
  2 234 with this design, against 8 189 without the jitter: the relay, as netem
  does, delays each datagram on its own and so reorders them, which quinn takes for
  losses. Cubic, whose window never binds, carries as little, so the window is not
  what holds it back; how a link should meet reordering is not decided here.
- The target, the least window, the 64 bytes a datagram and the 200 ms are the
  figures this ADR started with, chosen on the relays; the netns run on
  `limited-9k6` has not been played with them.

## Enforced by

- `messaging-node/tests/slow_quic_link.rs`, in real time:
  `a_quic_link_at_9600_bit_per_s_loaded_both_ways_stays_up_and_keeps_publishes_fresh`
  (for 60 s after the link is up: neither node loses the adjacency, each hears a
  publish at least every 2.5 s, no publish takes more than 6 s, 100 are delivered;
  the first design lost the adjacency at 44 s and heard nothing for 10.1 s, and with
  Cubic a publish took up to 16.5 s), and
  `a_quic_link_250_ms_away_carrying_bodies_larger_than_its_window_both_ways_stays_up`
  (a path late by 250 ms each way with no limit of rate, each node publishing one
  body a second of 16 KiB, then of 32 KiB, for 20 s each: neither node loses the
  adjacency, each hears a publish at least every 5 s, 25 are delivered; the second
  design lost the adjacency at 4.6 s with either).
- `messaging-link-quinn/tests/paced_path.rs`, in real time:
  `on_9600_bit_s_a_backlogged_link_keeps_the_queue_below_it_short_and_frames_whole_and_fresh`
  (from 12 s to 22 s: no datagram waits more than 3 s for the air, no frame is more
  than 3.5 s in the link, a datagram is no smaller than a frame on average, 380
  bytes, and the goodput is 900 bytes a second; Cubic fails it),
  `on_an_unshaped_path_a_backlogged_link_is_not_throttled` (1 MB/s at least),
  `on_a_path_late_by_a_second_a_backlogged_link_carries_its_send_window_each_round_trip`
  (6 000 bytes a second from 8 s to 14 s) and
  `on_a_path_with_jitter_and_losses_a_backlogged_link_keeps_carrying` (10 000 bytes a
  second on 100 ms ± 20% with 10% lost; 15 000, the figure of the first design, was
  missed with 12 639 in a run beside the other tests of the workspace). The ignored `measure`
  gives the table above.
- `messaging-link-quinn/tests/send_window.rs` (L17):
  `a_new_link_whose_peer_acknowledges_nothing_holds_its_initial_congestion_window_less_a_datagram`
  (3 600 bytes, at the default send window and at 64 KiB) and
  `a_link_whose_peer_acknowledges_nothing_holds_no_more_than_a_send_window_below_that`
  (2 and 4 KiB). The peer's endpoint now reads datagrams on a runtime of its own that
  is shut down once the link is up, and the link's own connection is driven
  throughout, since `send` returns once quinn has sent the message.
- Nothing checks the controller on a real link but the netns run.
