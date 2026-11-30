# 0037: The links of the netns run have no neighbour discovery

Status: proposed. Amends ADR 0023 (the netns links are veth pairs between
namespaces: their ends now have MACs of the harness's own and a permanent neighbour
entry for each other) and ADR 0031 (the netns run on `limited-9k6`: what waits
behind the netem queue).

## Context

ADR 0031 put `limited-9k6` into the netns run with a netem limit that holds QUIC's
send window of 16 KiB in the smallest packets, so that netem drops nothing and what
waits, waits in quinn, and left it to the run to show whether a Hello waiting
behind up to 16 KiB, 14 s, matters. The run showed something else first.

On CI run 46389602788, the cell `nominal` on `limited-9k6` (seed 1) had N1, T6,
L4, N2 and E5 unmet, and links closed as `dead`. Its link-layer record (ADR 0036)
showed:

- 42 changes of a neighbour entry to FAILED, from 28 s on, on every interface of
  every node, and the neighbour table's `res_failed +42`; besides them 22 PROBEs;
- netem dropped no packet on any interface;
- backlogs of up to 16 293 bytes, 13.5 s at the rate: about the send window;
- ICMPv6 destination unreachables, as many sent as received in each namespace:
  138 on n1, 18 to 93 on the others;
- on `clear`, no entry failed: the monitor showed the routine probes of a
  neighbour that only UDP reaches, each answered, and no backlog.

Linux's neighbour unreachability detection (RFC 4861, 7.3) confirms a neighbour by
traffic that proves it is reachable, which UDP does not give, so a neighbour that
QUIC reaches goes STALE, DELAY and PROBE in turn, and in PROBE the kernel sends
unicast solicitations, three a second apart. On `limited-9k6` a solicitation waits
behind the seconds of netem queue of its direction, and the advertisement behind
those of the other. When none comes back in time the entry fails, the kernel drops
the packets queued on it, and QUIC's one stream waits for longer than the dead
interval of 4 s: the link closes `dead`.

The same cell reproduces off CI, in a privileged container (`rust:1-bookworm`,
iproute2 6.1) on Docker Desktop's Linux 7.0.14 on a Mac, on `e4b405d`: 37 changes to
FAILED and `res_failed +37`, 22 PROBEs, no drop by netem, backlogs of up to
20 844 bytes (17.3 s at the rate), 12 links closed as `dead`, and N1, T6, L4 and E5
unmet (N2 not exercised).

## Decision

The links of the netns run have no neighbour discovery: each end of a link holds a
permanent neighbour entry for the other.

The netns run models a radio link between two nodes, and a point-to-point link has
no addresses to resolve: what one end sends, the other receives. ADR 0023 made each
link a veth pair because that is what Linux gives for a link between two
namespaces; a veth is Ethernet, and Ethernet needs IPv6 neighbour discovery. That
need is an artefact of the testbed, not of the radio, and the in-process run's radio
has nothing like it. So the testbed pins the entries, and the netns run measures the
mesh rather than Linux's neighbour discovery behind a deep queue.

- Each end of a veth pair gets a MAC of the harness's own when the pair is made:
  node `i`'s end of its link to `k` is `02:00:` and the low two bytes of `i` and of
  `k` (`02:00:00:00:00:01` for n0's end to n1), locally administered and unicast, so
  the ends of a link differ and so do the ends of a node.
- Each namespace makes an interface identifier from the MAC
  (`net.ipv6.conf.default.addr_gen_mode=0`, the kernel's default, set so that
  nothing a host passes to a new namespace changes it). The link-local address of
  an end, the only address on it, which its beacons announce and its peer dials
  (ADR 0007), is then `fe80::` and the modified EUI-64 of its MAC (RFC 4291,
  appendix A), which the harness derives before the address exists:
  `fe80::ff:fe00:1` for n0's end to n1. No global or ULA address is configured on
  a link, and no router advertises one.
- Each end holds a permanent entry for the other end's address and MAC,
  `ip -n <namespace> -6 neigh replace <address> lladdr <MAC> dev ddil<peer> nud
  permanent`, made before the end is set up, when the testbed is made and every
  time the link comes back into range: setting an interface down flushes its
  neighbour entries, permanent ones included. A permanent entry is never probed and
  never fails. `replace`, not `add`, so an entry the kernel made meanwhile is
  overwritten instead of failing the call.
- Before a cell starts the harness waits for exactly the derived address on each
  end (`ip -6 addr show ... to <address>/128`), so a kernel that made another
  address fails the cell at setup, "no IPv6 link-local address within 10 s",
  instead of playing it with entries for an address nobody uses.

What does not change: multicast (the beacons to `ff02::114`, router solicitations,
MLD reports) maps to a multicast MAC with no resolution, as before; the netem
shapes, stalls and losses act on a qdisc on the sender's end; lost beacons are an
nftables rule on the receiver's input by interface and port; out of range is the
link set down, and in range the link set up, now with its entries first; a
restarted node is a new process in the same namespace, whose interfaces keep their
entries.

Not taken:

- Reading the MACs and addresses back after the pairs are made (`ip -j link show`,
  `ip -j -6 addr show`). It works, but it puts the mapping in parsing at run time,
  on Linux alone, in the harness's setup and again at every return of range. MACs
  the harness assigns put it in pure functions tested on any system, and the wait
  for the derived address checks the one thing the kernel decides.
- `arp off` on the ends. With it Linux resolves every unicast neighbour to the
  interface's own MAC; the peer's end receives a frame addressed to another MAC,
  marks it as for another host, and IPv6 drops it. Checked in the container above:
  with `arp off` on both ends a ping across the link lost 3 of 3, the receiving end
  counted 3 drops as `otherhost`, and setting the flag flushed the permanent
  entries. One MAC on both ends would make it carry, and give both ends one
  link-local address.
- Tuning neighbour discovery (`ucast_solicit`, `retrans_time_ms`,
  `base_reachable_time_ms`, `delay_first_probe_time`). It still runs behind the
  queue; it only moves the depth of queue at which an entry fails.
- A link with no link layer (an IP tunnel, netkit). It has no MAC, so Linux makes
  no EUI-64 link-local address for discovery, and netkit is not in the iproute2 of
  the runners.

Open, for the owner, and not decided here:

- The send window at low rates. QUIC's send window (L17, 16 KiB) is 13.7 s of air
  at 9 600 bit/s, and a Hello, or a packet sent again, waits behind what is ahead
  of it, in quinn or in netem (Consequences). Whether the window follows the rate,
  or a link gets lanes (L19), is a question of the product.
- From when N2 and E5 are measured on the netns run. Both count from the start of
  a run, and on `limited-9k6` under the nominal load the links come up behind the
  load's first backlog: in the container, before and after this change, E5 was above
  its bound of 11 s for the first versions of the run. This ADR changes neither the
  measures nor their bounds.

## Consequences

- The netns run no longer exercises IPv6 neighbour discovery. Its link-layer record
  lists a PERMANENT entry per end at the start and no PROBE, INCOMPLETE or FAILED;
  one of those is now a finding of the testbed. Leaving a range and coming back
  shows the entries deleted and made again.
- In the container, the same cell after this change: every entry PERMANENT from
  the start, no change of an entry, and no link closed but at the end of the cell
  (`stopped`). N1 and L4 were met; T2, T6, N2 and E5 were not. N2 (11 498 ms, of
  5 000) and E5 (14 525 ms, of 11 000) measure from the start, the question left
  open above. With the links up through the cell, the netem queue of the busiest
  direction, n1 to n0, grew through it, past the send window from about 40 s on,
  to 256 packets and 42 228 bytes, 35.1 s at the rate, at 113 s, where netem
  dropped 21 packets at its limit and n1 counted as many `Udp6SndbufErrors`: what
  ADR 0031 expected the limit never to do. The end of a task after 80 s did not
  cross that queue before the cell ended (T6), and a task was handed again at
  110 s (T2). That is the send window at low rates, left open above, and nothing
  here addresses it.
- `light` on `limited-9k6`, below what the link carries, gave the same verdicts in
  the container before and after: every row met but N2, 10 499 ms from the start.
  Before, its neighbours went through 50 PROBEs, each answered; after, through
  nothing. The `clear` control after the change: every verdict as expected, and
  the same in process (V2). `nominal` on `intermittent-5-30`, whose links leave
  range and come back four times: at each link down the monitor showed the
  permanent entries deleted, at each return made again, no other change of an
  entry, and every verdict as expected and the same in process.
- On the profiles with stalls or losses, a stall or a lost solicitation can no
  longer fail an entry either; their verdicts may move, which the next run of CI
  shows.
- A deployment on a real link that is Ethernet to Linux and slow with deep queues,
  a radio bridged as Ethernet, would meet the failure the testbed no longer has.
  And the product's own exposure remains: on a 9 600 bit/s link a lost packet is
  sent again only after up to 16 KiB ahead of it, longer than the dead interval.
  Nothing here checks either.
- The ends of a link and of a node have distinct MACs while a run has fewer than
  65 537 nodes; the run plays five.

## Enforced by

- The harness's tests (coordination-node's example `ddil_netns`):
  `setup_makes_a_namespace_per_node_and_a_veth_pair_per_link` (the commands, with
  the MACs, the entries and `addr_gen_mode`),
  `both_ends_of_every_link_of_a_line_hold_a_permanent_entry_for_the_other` (on five
  nodes, each end's entry names the address and MAC its peer's end is made with,
  before the end is up),
  `back_in_range_both_ends_hold_the_entry_for_the_other_again_before_they_are_up`,
  `out_of_range_sets_both_ends_down` (and the listing of the derived address) and
  `the_link_local_address_of_a_mac_is_its_modified_eui_64` (RFC 2464's example and
  the addresses Linux 7.0 made from the harness's MACs).
- At run time, the wait for the derived address at setup. That the entries stay
  permanent through a cell nothing checks but the link-layer record, whose digest
  lists any change to PROBE, INCOMPLETE or FAILED.
