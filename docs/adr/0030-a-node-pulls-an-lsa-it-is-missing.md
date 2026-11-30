# 0030: A node pulls an LSA it is missing

Status: proposed, implemented. The owner decided on 2026-11-30 that the receiver
pulls. Amends ADR 0021 (the frame version becomes 4; the Consequences sentence on
how long a restarted node is not heard on its channels), ADR 0026 (S1 and S14: the
control class holds a new frame) and ADR 0019 (a new row, N20). Adds four
diagnostics and four counts in the pattern of ADR 0024.

## Context

Each start of a node is a random run, signed into its LSA, and a node learns the run
of another only from an LSA it stores (ADR 0021, Runs). A message stamped with a run
other than the one kept for its sender is old: a notification is dropped and
counted (`messages_old_run`), a response ends its request with no payload, a
request is handed over (M12).

ADR 0021 accepted, in its Consequences, that a restarted node is heard on its
channels only once its new LSA has arrived, and that if the flood of that LSA is
lost this lasts until the next refresh, up to `lsa_refresh_ms` (30 s). ADR 0023
found the same in its runs ("What the runs found beyond the rows"). The restarted
node itself is not the problem: when an adjacency becomes two-way its neighbour
sends it the whole LSDB. The gap is at a node F that missed the flood. F drops
every notification of the new run, though the first of them already tells it that
it holds the wrong LSA.

`messaging-sim/tests/requests.rs` plays this on a line 0-1-2: node 2 restarts while
the link 0-1 is silent, then sends node 0 one notification on a channel every 20 ms.
On commit b459b9d, over seeds 0 to 19, node 0 reported the restart 28 987 to
29 027 ms after the first notification and dropped 1 450 or 1 451 of them as old.

## Decision

The node that receives a message of a run it does not hold asks for the sender's
LSA at once, on the link the message arrived on.

### The frame (messaging-wire)

The frame version becomes 4. A version 3 frame is rejected, Hellos and
announcements included, so old and new nodes do not link (as in ADR 0021).

    LsaRequest (kind 6) = origin:NodeId(32) held_seq:u64 held_run:u64 ttl:u8

- `held_seq` is the seq of the LSA of `origin` the asking node holds, 0 if none.
  LSA seqs start at 1.
- `held_run` is the run of that LSA, 0 if none. It means nothing when `held_seq`
  is 0.
- The frame is fixed length; a short one is `Truncated`, a longer one
  `TrailingBytes`. It is not signed: what a node does with it is send an LSA it
  holds, which is signed, or send the request on.

### The rules (messaging-proto)

- P1. A Data frame for this node, from a trusted sender, stamped with a run other
  than the one kept for the sender, or from a sender no LSA was ever stored of,
  makes this node ask for the sender's LSA on the link the frame arrived on,
  whatever the class of the frame. A frame this node sent itself asks for nothing.
  The request carries `held_seq`, `held_run` and `ttl` = `default_ttl`. The frame is then
  handled as before: P1 changes nothing of M11 to M14.
- P2. A node places at most one request per origin on a link per
  `hello_interval_ms`, and none while one for that origin still waits for the link.
  A burst of messages of the new run makes one request.
- P3. On a request that arrives on link L for the LSA of `origin`:
  - `origin` outside the trust list and not this node: dropped (`Untrusted`).
  - this node holds an LSA of `origin` (its own included) with a seq above
    `held_seq`, of another run than `held_run` (any run if `held_seq` is 0), and
    with lifetime left: that LSA is placed on L, as an LSA of the LSDB is
    on a new adjacency. The asking node stores it by the ordinary rules of
    `on_lsa`, learns the run, emits `Restarted`, and floods it on.
  - `origin` is this node, and its LSA is not one to answer with: dropped
    (`NotNewer`). Either the asking node holds an LSA of this run already (the
    request came from a message delayed past a restart), or it holds a copy from
    an earlier run with a higher seq; that copy reaches this node by flooding and
    ADR 0006 makes it jump.
  - otherwise the request is placed, with `ttl - 1`, on the link of this node's
    route toward `origin`, under P2 for that link (`Pending` if P2 refuses it).
    No route: dropped (`NoRoute`); `ttl` of at most 1: dropped (`NoTtl`).
  A relay that sent the request on stores the answer when it comes, since it is
  newer than what it held, and floods it to every other link, the asking one
  included. Nothing is kept of who asked.

  A relay that holds a later LSA of the run the asking node holds sends the request
  on and does not also place that LSA on L. The asking node would store it and
  still drop the new run's messages; the answer from further on is newer than it
  (the restarted node jumped above every copy it learned of, ADR 0006) and reaches
  the asking node through the relay's flood, so the extra LSA would change nothing
  the asking node is waiting for. Ordinary flooding is what keeps it current.
- P4. The request is a control frame (ADR 0026, S1): it waits in one place per
  origin, after the Hello and before the LSAs of its link. It is 51 bytes, and a
  restarted node's LSA cannot cross before it anyway. A request still waiting
  when its link ends is one of the frames S14 counts.
- P5. What arrived before the answer is handled as M12 says and is not taken up
  again: a notification stays dropped, as a notification is sent once (ADR 0019,
  N13); a request was handed over all the same; a response ended its request with
  no payload, which ADR 0021 already accepts. Holding the messages of a run not
  held until the LSA arrives would hold unauthenticated payloads for a time no
  rule bounds.

### Counts and diagnostics

Four counts in `Counters`, each grown only with a `Diagnostic` of its own (ADR 0024),
emitted by messaging-runtime at DEBUG in the span of the link:

| Count | Diagnostic |
|-------|------------|
| `lsa_requests_sent` | `LsaRequested { origin, held_seq, link }` |
| `lsa_requests_answered` | `LsaRequestAnswered { origin, held_seq, seq, link }` |
| `lsa_requests_forwarded` | `LsaRequestForwarded { origin, held_seq, from, to }` |
| `lsa_requests_dropped` | `LsaRequestDropped { origin, held_seq, link, reason }`, `reason` one of `Untrusted`, `NoRoute`, `NoTtl`, `NotNewer`, `Pending` |

A malformed request is `Malformed`, as any frame that does not decode.

### Row of ADR 0019

| ID | Promise | Kind | |
|----|---------|------|-|
| N20 | A node that receives a message stamped with a run of its sender it does not hold asks for the sender's LSA at once, and hears the new run after the round trip to the nearest node that holds the LSA, not at the next refresh. The messages that arrived before are dropped and counted (N18) | bound | new | in-process |

### Sentences this ADR replaces or limits

- ADR 0021, Wire format: "The frame version becomes 3." It becomes 4.
- ADR 0021, Consequences: "If the flood of that LSA is lost, that is until the
  next refresh, up to `lsa_refresh_ms` (30 s)." Replaced: until the answer to the
  first request comes back, one round trip to the nearest node that holds the LSA.
  "A restarted node is heard on its channels only once its new LSA has arrived"
  still holds.
- ADR 0021, Runs: "A stamp teaches nothing." Still true: a stamp makes the node ask,
  and only the LSA that answers teaches the run.
- ADR 0026, S1: "control (Hello, LSA)". Control is Hello, LSA request, LSA.

### Considered and not chosen

- **The restarted node pushes.** It cannot know who missed its flood, and pushing
  its LSA end to end to every node it sends to would send one copy per message
  until something acknowledged it.
- **Acknowledged flooding** (OSPF's LSAck and retransmission list). It mends every
  lost LSA, not only the ones a message needs, and costs an acknowledgement per
  LSA per link on every link, always. It may still be worth having on lossy links;
  it is a larger decision.
- **A shorter refresh.** It shortens the window for every node at the cost of a
  flood per node per interval, and still leaves a window.
- **Learning the run from the stamp.** ADR 0021 tried it and gave it up: a run is
  random and orders nothing.
- **Holding the old-run messages until the LSA arrives.** P5.
- **The request as a Data frame addressed to the origin.** The nearest node that
  holds the LSA is usually a neighbour, and a Data frame would cross the whole path
  to the origin and back.

## Built

Measured on the line of the Context, seeds 0 to 19, after the change:

| Case | Test | First notification to `Restarted` | Dropped as old |
|------|------|------|------|
| The neighbour holds the LSA | `a_restarted_node_is_heard_on_its_channels_right_after_its_first_message_pulls_its_lsa` | 8 to 31 ms (before: 28 987 to 29 027 ms) | 1 (before: 1 450 or 1 451) |
| The neighbour missed it too, the next node holds it (line 0-1-2-3) | `a_relay_that_missed_the_lsa_too_sends_the_request_on_toward_the_restarted_node` | 25 to 67 ms | 1 or 2 |
| The neighbour holds a later LSA of the old run than node 0 (seeds 0 to 9) | `a_relay_holding_a_later_lsa_of_the_old_run_sends_the_request_on` | 41 to 54 ms (first draft: about 1 041 to 1 054 ms) | 2 (first draft: 52) |
| 50 notifications every 20 ms | `a_burst_of_messages_of_a_run_not_held_makes_one_request` | 8 to 31 ms | the first 50; one request |

Each makes exactly one request at node 0. The simulated links take 1 to 10 ms.

An adversarial review of the first draft found the fourth row. That draft had no
`held_run` and answered with any LSA of a higher seq. On a line 0-1-2-3 where
node 0 had missed one refresh of node 3's first run and node 3 then restarted
behind node 1, node 1 answered with its later LSA of the old run. Node 0 learned no
run, P2 held back its next request for a Hello interval, and only that second
request was sent on to node 2: about one second and 52 notifications lost, with
two requests. `held_run` makes node 1 send the first request on.

`after_a_partition_merges_every_node_follows_the_live_run` passes unchanged: node 3
still reports the restart twice. The first report comes from an LSA of the earlier
run with a higher seq, which node 3 stores by the ordinary rules; a pull cannot
prevent it, and the second report is the live LSA, which node 2 originates when it
jumps (ADR 0006). The double report of ADR 0021's Consequences stays.

## Consequences

- All nodes of a mesh change together: the frame version moves to 4.
- A message delayed past a restart of its sender, whose node holds the live LSA,
  also makes a request: a run cannot be told newer or older (ADR 0021). Nobody holds
  a newer LSA, the request travels to the origin and is dropped there as
  `NotNewer`. That costs one request per origin per link per Hello interval on the
  path, and nothing else.
- A trusted neighbour can ask for any LSA as often as P2 lets it; the answer is an
  LSA a new adjacency is sent anyway. A request is not signed, so a trusted relay
  can make one up; forging by a trusted node is outside the fault model (ADR 0019).
- A request whose answer is lost is not sent again by itself: the next message of
  the run not held, a Hello interval later, asks again.
- The first message, or the first burst, of the new run is still dropped (P5). An
  application that must not lose it sends it as a request.

## Enforced by

- messaging-wire: `an_lsa_request_matches_the_adr_layout`,
  `an_lsa_request_cut_short_or_with_a_trailing_byte_is_rejected`,
  `a_version_3_frame_is_rejected_every_kind_included`,
  `a_version_3_announce_is_rejected`, and the round-trip and mutation property
  tests, which generate the new frame.
- messaging-proto (`tests/channel.rs`): P1
  (`a_message_of_a_run_other_than_the_lsa_s_asks_its_link_for_the_sender_s_lsa`,
  `a_message_of_the_run_held_asks_for_nothing`,
  `a_message_of_a_sender_no_lsa_was_held_of_asks_with_seq_0`), P2
  (`a_burst_makes_one_request_per_origin_and_link_per_hello_interval`), P3
  (`a_node_that_holds_a_newer_lsa_answers_on_the_link_the_request_came_on`,
  `a_node_without_a_newer_lsa_sends_the_request_on_toward_its_origin_once`,
  `a_node_that_holds_a_newer_lsa_of_the_run_held_sends_the_request_on`,
  `a_node_whose_lsa_of_the_origin_has_no_lifetime_left_sends_the_request_on`,
  `the_origin_answers_with_its_own_lsa_and_drops_a_request_for_a_seq_it_has_not_passed`,
  `a_request_for_an_untrusted_or_unknown_node_or_with_no_ttl_left_is_dropped`,
  `a_malformed_lsa_request_is_counted_as_malformed_and_answered_by_nothing`), P4
  (`a_request_waits_before_the_lsas_of_its_link`,
  `a_request_still_waiting_when_its_link_ends_is_counted_unsent`).
- messaging-sim: the four tests of Built, and `check_diagnostics`, which every
  simulated run ends with, for the pairing of counts and diagnostics.
