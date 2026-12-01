# 0042: A Hello names no node

Status: proposed. Amends ADR 0003 (the Hello frame and how an adjacency becomes
two-way) and ADR 0038 (the sentence on a Hello that names another sender). The
frame version becomes 5.

## Context

A Hello carried its sender's `NodeId` and the `NodeId` of the node its sender last
heard on the link (ADR 0003): 35 bytes before the peer is heard and 67 after, 93 on
a link with its length prefix and TLS record. Every link sends one a second
whatever its rate.

The frames a node hands its links were counted in the in-process run on
`limited-9k6`, five nodes in a line, seed 1, as a share of what the eight
directions carry (1 200 bytes a second each):

| | Hello | LSA | Publish | Data |
|-|-------|-----|---------|------|
| light, from 10 s | 7.8% | 1.3% | 7.7% | 1.0% |
| nominal, from 10 s | 7.8% | 1.2% | 60.7% | 9.4% |
| the first 3 s, light | 12.0% | 24.5% | | |

Once the routes have settled the Hello is the largest cost of the protocol itself,
six times the LSAs, and its share grows as the rate falls: 93 bytes a second are
31% of a link of 2 400 bit/s and 62% of one of 1 200.

Neither identity says anything the receiver does not hold. A link has one peer at
each end, and the link layer has proven that the peer holds its key before the
link is reported (ADR 0002, ADR 0009). The receiver used `sender` only to compare
it with that peer and drop the Hello when they differed, and `heard` only to
compare it with itself.

## Decision

A Hello is its frame header and one byte:

    Hello = heard:u8 (0|1)

`heard` is 1 once the sender has received a Hello of its peer on this link. Three
bytes, 29 on a link.

- The sender of a Hello is the authenticated peer of the link it arrives on.
- An adjacency is two-way when the peer's Hello says 1.
- A node sends 1 from the first Hello it received on the link, as it named its
  peer from then before.
- Any other value of the byte does not decode (`InvalidHeardFlag`), as before.
- Every frame of a link's peer that decodes keeps the link from the dead interval,
  a Hello among them. ADR 0038 excepted "a Hello that names another sender"; there
  is no such Hello now.
- The frame version is 5, of the announcement too, which shares it. A node of
  before does not link with one of after, as at each earlier change of the version.

Not taken:

- **A short number for a node in place of its `NodeId`, in the LSA and the other
  frames too.** A number is a place in the trust list, which every node holds alike
  today. Membership that changes at run time (docs/roadmap.md) would let two nodes
  hold different lists for a time, and one number would then name two nodes. It
  needs its own decision. The Hello needs no number at all.
- **A longer Hello interval on a slow link.** A link does not know its rate
  (ADR 0038), and the dead interval follows the interval.
- **No Hello while other frames flow.** Other frames already keep a link from the
  dead interval (ADR 0038), but only a Hello says the peer still hears this node.

## Consequences

- A Hello on a link is 29 bytes where it was 93: 2.4% of a link of 9 600 bit/s
  where it was 7.8%, 19% of one of 1 200 where it was 62%. These are figured from
  the sizes; the sizes are tested.
- Measured, the in-process run on `limited-9k6` with its rate replaced, three
  seeds, the worst of them, before and after, in ms. The measures move in steps of
  1 s (the sampling).

  | Rate, bit/s | N2 light | N2 nominal | N2 `partition-30s` | E5 light | E5 nominal |
  |-------------|----------|------------|--------------------|----------|------------|
  | 9 600 | 2 501 → 2 501 | 3 501 → 3 501 | 2 492 → 2 492 | 11 765 → 11 743 | 4 167 → 3 928 |
  | 4 800 | 5 501 → 4 501 | 7 501 → 5 501 | 6 492 → 5 492 | 13 360 → 13 147 | 10 480 → 10 157 |
  | 2 400 | 11 501 → 9 501 | 11 501 → 12 501 | 12 492 → 12 492 | 18 491 → 16 331 | 34 923 → 23 959 |
  | 1 200 | 22 501 → 19 501 | 22 501 → 19 501 | 21 492 → 17 492 | 49 961 → 34 447 | 101 184 → 62 792 |

  One cell is slower by a step, N2 under the nominal load at 2 400 bit/s. Why was
  not looked into. The rates below 9 600 are no profile of the matrix and nothing
  keeps these figures.
- The time the routes take to settle is still that of the LSAs: in the first
  1.3 s at 9 600 bit/s the busiest direction carried 1 428 bytes of LSAs and 247 of
  Hellos, and 588 of the 1 428 were LSAs that listed no neighbour, made when the
  node started and replaced 130 ms later. This ADR does not change that.
- A Hello that arrives on a link is believed to be its peer's. Authentication is
  the link's alone, as it is for every Data frame. The test
  `hello_from_someone_other_than_the_authenticated_peer_is_ignored` is gone with
  the field it tested.
- A node that hears a Hello meant for another link of the same peer cannot tell.
  Every link to one peer is one adjacency (L12), and each link has its own channel,
  so no frame crosses from one to another.
- A trace of a link no longer shows node ids in its Hellos.

## Enforced by

- messaging-wire's `codec` tests: `hello_matches_the_adr_layout`,
  `a_hello_is_three_bytes_and_names_no_node`,
  `a_version_4_frame_is_rejected_the_hello_that_named_its_nodes_included`,
  `invalid_heard_flag_is_rejected`.
- messaging-proto's `node` tests:
  `a_hello_makes_adjacent_the_authenticated_peer_of_the_link_it_came_on_and_no_other`
  and `a_node_says_it_heard_its_peer_only_once_a_hello_of_the_peer_came`; its
  `schedule` test `a_hello_says_what_was_heard_when_it_was_taken`.
- The type: `Hello` has no field that holds a `NodeId`.
