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

## Decision

messaging-link-quinn has a congestion controller of its own, `QueueDelay`, which
follows the delay of the path and is configured with no rate, and a link holds
unacknowledged no more than its congestion window and one datagram, with the
configured send window as the ceiling.

### The congestion window follows the queue

- Each batch of acknowledgements gives one sample: the round trip of the latest
  packet it acknowledges (`now - sent`, which includes the peer's delay in
  acknowledging). The least sample of the connection is the round trip with no
  queue.
- The queue a link accepts, its target, is half the least round trip and at least
  100 ms. 100 ms is above the 25 ms a peer may hold an acknowledgement back and the
  jitter of a busy host; half the round trip is above the jitter of the profiles,
  a fifth of the one-way delay each way, which adds at most 40% of the least round
  trip.
- While samples stay within the target the window doubles each round trip (slow
  start), until the first sample above it, and then grows by one datagram each
  round trip, as NewReno does. It grows only on acknowledgements that were not
  limited by the application.
- A sample above the target cuts the window, at most once for each round trip (only
  a packet sent after the last cut can cut again), to what carries the same rate
  with the queue at the target: `window * (least + target) / sample`, and never
  below two full datagrams and a quarter, 2 700 bytes, so that quinn still sends
  full datagrams.
- A loss alone is not congestion: a queue that grows shows in the round trip before
  it overflows, and the losses of a DDIL link are mostly not of a queue. Persistent
  congestion (RFC 9002, 7.6) starts over from the least window, doubling.
- A link starts with four datagrams, 4 800 bytes.

On 9 600 bit/s a full datagram is 1.05 s of air, more than any target, so the window
sits at its least: one datagram on the air and one waiting. On a fast path, or a
long one with ample rate, the samples stay at the least round trip and the window
grows past the send window, which then binds as before.

### What a link holds follows the window (amends ADR 0026, L17)

Before each write to its stream the link's sender sets quinn's send window to its
congestion window and one datagram, and never above `QuinnConfig::send_window`.
`send` returns when the link has taken the whole message, as before, so the runtime
still hands a frame over only when the writer is idle; what changes is how much the
link takes while its peer has not acknowledged. The one datagram beyond the
congestion window is what quinn needs to send a full datagram the moment an
acknowledgement opens the window. On 9 600 bit/s a link holds about 3 900 bytes, and
a frame spends about 3.7 s in it instead of 20 to 35; on a fast path the window
grows and the link holds its send window.

The send window stays the configured ceiling (`QuinnConfig::send_window`,
`NodeConfig::link_send_window`), and a link the peer acknowledges nothing on holds
`INITIAL_UNACKNOWLEDGED`, 6 000 bytes, or the send window if it is smaller. The
contract of messaging-link does not change: a link holds no more than its
configuration states. L17 now reads: a link holds no more unacknowledged than its
configuration states, and a QUIC link no more than its congestion window and one
datagram, which follows the delay of the path.

### Measured, after

A test fixture, `messaging-link-quinn/tests/paced_path.rs`, is the reproduction
above as a test: two `QuinnTransport`s through a relay on 127.0.0.1 that models a
netem qdisc on each direction (a rate charging each datagram its length and 62
bytes, a limit of 256 packets, a delay with a uniform jitter, a loss), with the
relay's clock an interval of 1 ms. A backlogged writer sends frames of 379 bytes,
each stamped with the time `send` was called; the queue is the packets of the rate
stage, the one on the air included. The ignored test `measure` plays each path for
80 s and writes what it saw from 20 s on to `paced_path.txt` in the target's tmp
directory; debug build, on a container of 4 cores:

| Path | Queue (packets) | Mean datagram (bytes) | Frame in link, mean / worst (s) | Goodput (bytes/s) |
|------|-----------------|-----------------------|---------------------------------|-------------------|
| 9 600 bit/s, before | 171 | 222 | 19.1 / 24.1 | 797 |
| 9 600 bit/s, after | 2 | 1 200 | 3.7 / 4.1 | 1 110 |
| 64 kbit/s, before | 98 | 207 | 3.2 / 3.3 | 5 138 |
| 64 kbit/s, after | 2 | 1 200 | 0.5 / 0.6 | 7 417 |
| unshaped, before | 0 | 419 | 0.0 / 0.0 | 19 635 861 |
| unshaped, after | 0 | 419 | 0.0 / 0.0 | 20 581 028 |
| 1 s one way, before | 0 | 383 | 1.0 / 2.2 | 8 189 |
| 1 s one way, after | 0 | 385 | 1.0 / 2.4 | 8 196 |
| 250 ms one way, before | 0 | 375 | 0.3 / 0.5 | 32 663 |
| 250 ms one way, after | 0 | 374 | 0.3 / 0.5 | 32 765 |
| 100 ms ± 20%, 10% lost, before | 0 | 1 196 | 0.9 / 2.5 | 15 447 |
| 100 ms ± 20%, 10% lost, after | 0 | 577 | 0.3 / 2.0 | 21 237 |

- On both rates the queue below the link is one packet on the air and one waiting,
  every packet is full, and the goodput rises: 1 110 bytes a second is 93% of
  9 600 bit/s, the rest the 62 bytes and QUIC's own per datagram.
- On the delays with ample rate the send window binds before and after: 16 KiB a
  round trip, 8 KB/s at 2 s and 32 KB/s at 500 ms. Nothing is throttled; a link
  takes one or two round trips more to reach its send window when it starts, from
  four datagrams where Cubic started from about twelve.
- With jitter and losses the goodput rises, since a loss no longer cuts the
  window; the jitter is not read as a queue.

### Considered and not taken

The first three were measured in the investigation, on the reproduction at 72 s;
the rest on the fixture.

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
- **The send window as a multiple of the congestion window** (twice it, or the
  window and two datagrams). The same goodput on every path, and a frame longer in
  the link on 9 600 bit/s: 5.3 and 4.9 s on average against 3.8 s, in runs of 40 s.
- **Ending slow start at the first loss.** On 100 ms ± 20% with 10% lost the window
  then grows by a datagram a round trip from four datagrams: 10 596, 15 256 and
  19 213 bytes a second in three runs of the test's 9 s, against 20 107 to 25 852 in
  three runs without. Cutting the
  window at a loss, as Cubic does, gave the 15 447 of the table. The queue, not a
  loss, is what this link reacts to.

## Consequences

- On a slow link the backlog waits above the link, where the schedule of ADR 0026
  orders, replaces and drops it: what ADR 0026 assumed L17 gave. A frame handed to a
  link on 9 600 bit/s reaches its peer within about four seconds while the link is
  backlogged.
- A packet lost on a slow link is sent again behind one or two packets, not behind
  16 KiB, which ADR 0037 named as the product's own exposure.
- A link that starts on a path with ample rate and a long delay carries less in its
  first one or two round trips than before.
- On a path whose bottleneck queue is shorter in time than the target (a shallow
  buffer at a high rate) the queue overflows before the delay shows it, and the link
  does not slow down for the losses: what it sends a round trip stays bounded by the
  send window, as before.
- The least round trip is that of the whole connection. A path whose delay rises for
  good, which a link between two neighbours does not have, would read the rise as a
  queue and keep the window at its least.
- The congestion controller is one per connection and runs inside quinn; nothing
  reads it but the link's own sender, through `Connection::stats`.
- `netns.rs`'s netem limit (ADR 0031) counts the send window in packets of 64 bytes:
  256 packets. On a rate-limited direction a link now keeps about two full packets
  in netem's queue and at its start four datagrams, so the limit is far above
  anything the queue holds; the premise of its comment, that the queue holds the
  send window, is no longer what happens. This ADR does not change the testbed.
- The in-process run uses messaging-link-memory, whose radio and limit are its own:
  its verdicts do not change. The simulations of a hundred nodes use messaging-sim,
  which has no link: they do not change either.

Open, and not decided here:

- T2. A copy of a Create that spent longer inside links than the margin of O8 can
  still be offered again after the owner forgot the task. This change makes the
  time inside a QUIC link seconds instead of tens of seconds on 9 600 bit/s, and the
  owner chose not to change the protocol now; time inside a link is still not
  counted (N19).
- The target and the least window are the figures this ADR started with, chosen on
  the relay; the netns run on `limited-9k6` has not been played with them.

## Enforced by

- `messaging-link-quinn/tests/paced_path.rs`, in real time:
  `on_9600_bit_s_a_backlogged_link_keeps_the_queue_below_it_to_a_few_packets_and_frames_fresh`
  (from 12 s to 22 s: the queue at most three packets, a frame at most 7 s in the
  link, a datagram 1 000 bytes on average, a goodput of 900 bytes a second; before
  this change it failed with 51 packets in the queue and a frame up to 15.6 s in the
  link),
  `on_an_unshaped_path_a_backlogged_link_is_not_throttled` (1 MB/s at least),
  `on_a_path_late_by_a_second_a_backlogged_link_carries_its_send_window_each_round_trip`
  (6 000 bytes a second from 8 s to 14 s) and
  `on_a_path_with_jitter_and_losses_a_backlogged_link_is_not_held_to_its_least_window`
  (15 000 bytes a second on 100 ms ± 20% with 10% lost; before this change it
  failed with 14 617). The unshaped and late paths passed before and pass after:
  they guard against throttling. The ignored `measure` gives
  the table above.
- `messaging-link-quinn/tests/send_window.rs` (L17):
  `a_new_link_whose_peer_acknowledges_nothing_holds_its_initial_congestion_window_and_a_datagram`
  (6 000 bytes, at the default send window and at 64 KiB) and
  `a_link_whose_peer_acknowledges_nothing_holds_no_more_than_a_send_window_below_that`
  (2 and 4 KiB).
- Nothing checks the controller on a real link but the netns run.
