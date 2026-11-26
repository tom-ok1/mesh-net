# 0013: Publishes go only to subscribers, along a tree computed from the LSDB

Status: proposed. Builds on ADR 0012 (mesh-types, `Source`, the coordination
layer). Replaces the forwarding rule, the topic and the Flood frame of ADR 0005,
changes the LSA of ADR 0003, and changes how ADR 0011 publishes and reads
entities.

## Context

ADR 0005 floods every publish to every node. A node that accepts a flood sends it
to every neighbour except the one it came from, so one publish costs
`2 * links - (nodes - 1)` transmissions: 901 on 100 nodes with 10 neighbours each
(ADR 0007), where 99 would reach everyone. Every node receives each publish once
per neighbour and drops all copies but the first. drone-mesh republishes each
entity at 2 Hz, and every node receives and stores every entity whether or not
anything on it reads it.

Every node already holds the whole topology: the LSDB (ADR 0003). A relay can
therefore work out, without any new exchange, on which links a publish from a
given origin is needed.

Decided with the human owner on 2026-11-25:

- Flooding every publish stops.
- An entity goes only to the nodes that subscribe to it.
- A subscription names one entity or a prefix (`drone**`).
- Delivery uses the LSDB, and subscriptions spread the way LSAs do.
- Branches without a subscriber are pruned, and no node or link carries the same
  publish twice.
- Every subscriber is reached over a shortest path; among those, links are shared
  (2026-11-26).

Three things in the code stand in the way:

1. A topic is a `u16` (ADR 0005). A number has no prefix.
2. All entities share topic 1 (ADR 0011), so a relay cannot tell one entity from
   another without reading the payload, which the mesh layer never does
   (ADR 0010, rule 3).
3. A coordination engine reads every delivery and keeps every entity.

## Decision

### Topics and patterns

- A topic is 1 to 64 bytes chosen by the publisher. The mesh compares topics byte
  by byte and gives them no other meaning. `Topic` stops being a `u16`.
- A pattern is `exact(bytes)`, 1 to 64 bytes, which matches the topic equal to it,
  or `prefix(bytes)`, 0 to 64 bytes, which matches every topic that starts with it,
  that topic included. The empty prefix matches every topic.
- There are no separators and no wildcard inside a pattern. In text (the meshd
  console, an HTTP adapter) a pattern that ends in `**` is a prefix and any other is
  exact: `drone**`, `drone-a`. A single `*` is left without meaning.
- A node holds at most 64 patterns (`MAX_SUBSCRIPTIONS`). `subscribe` past that
  fails with `TooManySubscriptions`. The limit counts the patterns held, not the
  ones advertised, so removing a prefix that covered others can never push the
  advertised set over it.
- What a node advertises is its held set with every pattern removed that a held
  prefix covers, in ascending order. `Subscriptions` in mesh-types can only be built
  in that form, as `NeighborList` can (ADR 0003), so two nodes with the same
  subscriptions sign the same bytes.

### Subscriptions travel in the LSA

A node's LSA lists its subscriptions next to its neighbours. Nothing else carries
them.

- A change of the advertised set is a reason to originate, exactly as a change of
  the neighbour set is, and the hold-down coalesces it the same way (ADR 0003,
  ADR 0004).
- Everything an LSA already has applies unchanged: the signature, the seq, ageing,
  the refresh, sending the whole LSDB when an adjacency comes up, and the jump
  after a restart (same seq with different content).
- A node is known with its neighbours and its subscriptions, or not at all. There
  is no state in which a node's links are known and its subscriptions are not, so
  no rule is needed for it.
- A subscription change that leaves the neighbour list as it was does not change
  routes.

A separate signed record for subscriptions was considered. It would keep LSAs
small and spare the LSDB an update when only subscriptions change, at the price of
a second copy of every LSA rule and of the state above. At 64 patterns and about a
hundred nodes the size does not matter.

### The delivery tree

Every subscriber is reached over a shortest path, and among shortest paths the
ones that share links are preferred. All nodes compute the same tree from the
same LSDB, origin and topic.

- **Graph.** The nodes of the LSDB, with an edge between two nodes whose LSAs list
  each other. This is the graph routing uses. A node's level is its distance in
  hops from the origin.
- **Subscribers of a topic.** The nodes, other than the origin, whose LSA carries a
  pattern that matches the topic.
- **Needed nodes.** At first the subscribers. Levels are handled from the farthest
  to level 1. In each level every needed node gets one parent, and each parent
  chosen becomes a needed node of the level above. A candidate is a neighbour one
  level closer to the origin.
  1. A needed node with a candidate that is itself a subscriber takes the one with
     the lowest `NodeId`. That candidate receives the publish anyway, so the link
     to it is the only cost.
  2. Until every needed node of the level has a parent: the candidate adjacent to
     the most needed nodes still without a parent, the lowest `NodeId` among
     equals, becomes the parent of all of them.
- **Delivery tree** of an origin and a topic: the origin, the needed nodes, and
  the link from each needed node to its parent. At level 1 the parent is the
  origin.

With an origin S, neighbours A and B (A below B), C adjacent to both, D adjacent
to B, and E adjacent to C:

| Subscribers | Delivery tree | Transmissions |
|-------------|---------------|---------------|
| C, D | S→B, B→C, B→D | 3 |
| A, C | S→A, A→C | 2 |
| E | S→A, A→C, C→E | 3 |

A fixed tree per origin, with each parent the lowest `NodeId` and the branches
without a subscriber cut off, was the first draft. It sends the first row over
S→A, A→C, S→B, B→D: four transmissions, with A relaying for nothing.

### Protocol (mesh-proto)

- **Origination.** `publish(topic, payload)` computes the delivery tree from this node
  for the topic. If it is empty, nothing is signed or sent. Otherwise the publish
  takes the next seq, is signed, and is sent to this node's children in that
  tree.
- **Acceptance.** As ADR 0005: the origin is trusted and is not this node, the seq
  is new in the origin's window, the signature verifies; only then is the seq
  marked seen. A publish is accepted from any neighbour, not only from the parent,
  so nodes whose LSDBs differ for a moment still pass it on.
- **Delivery.** An accepted publish is delivered locally if one of this node's held
  patterns matches its topic. A publish is never delivered at its origin.
- **Forwarding.** An accepted publish with ttl above 1 is sent with ttl - 1 to this
  node's children in the delivery tree of its origin and topic, except the neighbour
  it arrived from, on the lowest link to each. A child without an up adjacency is
  skipped.
- Frames stay droppable at a full writer queue, nothing is retained, and the window
  and the origin expiry are unchanged (ADR 0005).

One publish therefore crosses each link of its delivery tree once and no other link,
however many subscribers lie behind it.

### Wire format

    frame        = version:u8 (=2) kind:u8 body
    Lsa          = lifetime_ms:u32 origin:NodeId seq:u64 count:u16 neighbor:NodeId*count
                   subs:u8 pattern*subs signature:[u8;64]
    pattern      = kind:u8 (0 exact | 1 prefix) len:u8 bytes*len
    Publish      = origin:NodeId seq:u64 ttl:u8 topic_len:u8 topic:bytes*topic_len
                   signature:[u8;64] payload:bytes (rest of frame)

- The frame version becomes 2. A version 1 frame is rejected, Hello included, so
  old and new nodes form no adjacency. Announcements (ADR 0004) share the frame
  version, so they become version 2 as well and an old node is not even dialled.
- Publish takes kind 5 from Flood, which no longer exists.
- LSA signing bytes: the tag `mesh-lsa-v2`, then origin, seq, count, neighbours,
  subs and patterns as encoded. Publish signing bytes: the tag `mesh-publish-v1`,
  then origin, seq, topic_len, topic and payload. `ttl` and `lifetime_ms` stay
  unsigned.
- Decoding rejects a pattern list that is not strictly ascending by bytes and then
  kind, that holds a pattern covered by a prefix in the list, or that has more than
  64 entries; an exact pattern or a topic of length 0; and any length above 64.
- The largest LSA grows from 32880 to 37105 bytes. The Publish header is at most
  172 bytes, so `MAX_PAYLOAD_LEN` becomes 65363 bytes for `send` and `publish`.
- Golden byte strings in mesh-wire's tests change with this section.

### The mesh contract (mesh-node)

| | `publish(topic, payload)` |
|---|---|
| Reaches | every node that subscribes to the topic, has a path from the origin, and whose subscription the nodes on that path have learned; never the origin |
| Path | the delivery tree of the origin and topic; a shortest path to every subscriber |
| Copies per receiving node | at most one |
| Reliability, order, retention, source | as ADR 0005 |
| Fails when | never; a publish nobody subscribes to is sent to nobody |

- `MeshHandle` gains `subscribe(pattern)` and `unsubscribe(pattern)`. The held set
  is a set: subscribing twice holds one pattern, and whoever shares a handle counts
  its own users.
- `Deliveries` yields a publish only while a held pattern matches its topic. It
  matches when the application reads, against the set held then, so a publish
  already queued when `unsubscribe` returns is skipped. `Source::Published`
  (ADR 0012) carries the topic bytes.
- `send` is unchanged.
- `Status` gains the number of patterns held and the number of publishes that had
  no subscriber.
- meshd's console gains `subscribe <pattern>` and `unsubscribe <pattern>`.

### Coordination (changes to ADR 0011)

- An entity is published on the topic that is its id. Topic 1 is no longer used.
- The entity envelope loses its id field. A receiver takes the id from the
  delivery's topic, as it takes the owner from the delivery's origin, so no
  envelope can name another id than the one it was routed by. A delivery whose
  topic is not UTF-8 is dropped and counted, and so is a delivery for an id no open
  subscription covers (`unsubscribed`). The engine takes both from
  `Source::Published` in its one entry, `receive` (ADR 0012).
- The coordination format version stays 1. The mesh frame version already keeps old
  and new nodes apart, and an old entity, which names its id, is rejected by the
  new decoder.
- Reading is subscribing. `CoordinationHandle::subscribe` takes a pattern over
  entity ids, returns the records it covers and a `Subscription` that streams
  their changes, and holds a mesh subscription for as long as it is open; the
  engine counts the
  subscriptions per pattern and tells the mesh when the first opens and the last
  closes. Reading without a subscription returns the records this node holds: the
  ones it publishes and the ones its open subscriptions cover. The task watch
  (`watch_tasks`) keeps its name because it subscribes to nothing: it reports the
  tasks this node already holds.
- When the last subscription that covers a record closes, the record is forgotten
  at once, unless this node publishes it. In coordination-node a dropped
  `Subscription` is closed before any later call of the same caller is served, and
  a subscription whose call was cancelled before its reply is closed as if it had
  been dropped.
- Creating a task needs a record of the assignee (ADR 0011), so the author must
  subscribe to the assignee's id; without that the creation fails with
  `UnknownAssignee`. The owner needs no subscription: it holds what it publishes.
- A publisher learns that another node publishes the same id only if it
  subscribes to that id. `OwnedElsewhere` is returned in that case only.
  Subscribers receive both publishes and settle on the lower `NodeId` as before.
- The typed entry, `entities::<E>(pattern)`, reads by kind among the records a
  pattern covers; `entities_raw` returns every record held. A subscription
  by kind does not exist: a kind is in the envelope, which relays do not read.

### Considered and not chosen

- **Publishers advertise topics and subscribers join towards them.** It suits few
  publishers and no shared view of the topology. Here every node publishes its own
  entities, so there is as much to advertise as there is to subscribe to, relays
  would hold state per origin and topic that needs refreshing, and the reverse
  paths break whenever radio links change. The LSDB already tracks those changes.
- **A gossip overlay per topic.** It is built for networks whose members choose
  their peers and know no topology. Links here are physical, at most 10, and known
  to everyone.
- **A Steiner tree**, approximated (Takahashi and Matsuyama; Kou, Markowsky and
  Berman). It minimises the links of the tree and not the distance to a
  subscriber: a node next to the origin may be served over several hops. The tree
  above keeps every shortest distance and gives up the savings that need a
  detour. With up to 10 neighbours per node there are usually several parents at
  the same distance to choose from.
- **The origin lists the destinations in the frame** and each relay splits the
  list by next hop. Relays then compute nothing and only the origin's view
  counts, but each destination costs 32 bytes in every publish: about 3 KiB when
  a hundred nodes subscribe, more than most entities.
- **Keeping flooding and filtering at the receiver.** It saves storage and nothing
  on the air.

### Not decided here

- Recovering a publish lost on the tree, for example by sending digests on links
  outside the tree and pulling what is missing.
- Giving a new subscriber the current value: it learns an entity at the next
  publish (docs/roadmap.md, fetch on subscribe).
- Putting several publishes into one frame; rate limits; priorities.
- Link costs other than hops.
- Who may subscribe to what. Every trusted node may subscribe to everything.

### Order of work

1. mesh-types: `Topic` as bytes, `Pattern`, `Subscriptions`, their limits and the
   payload limit, with `Source::Published` carrying the topic. mesh-wire: the LSA
   and Publish layouts, version 2, the assertion on the payload limit, golden
   vectors.
2. mesh-proto: the held set and its origination, the tree, origination and
   forwarding of publishes, with property tests.
3. mesh-sim: publish transmissions counted per publish; the scenarios below.
4. mesh-runtime, mesh-node, meshd: `subscribe`, `unsubscribe`, `Status`, the
   console.
5. coordination-proto, coordination-sim, coordination-node: the topic of an
   entity, the envelope, subscriptions with patterns, forgetting.
6. The status lines of ADR 0003, 0005 and 0011 name this ADR; docs/architecture.md
   and docs/roadmap.md follow; drone-mesh pins the new revision.

### Done when

- mesh-proto, property tests over random connected graphs: for every origin and
  every set of subscribers, every node computes the same delivery tree; it
  contains every subscriber, each at its shortest distance from the origin; every
  leaf is a subscriber; and the nodes that forward and the links they use are
  exactly that tree. The three rows of the table above give 3, 2 and 3
  transmissions.
- mesh-sim, on a line, a ring and a 100-node mesh with at most 10 neighbours, over
  20 seeds, once LSDBs have converged:
  - a publish is delivered exactly once at every subscriber of its topic and at no
    other node, never at the origin;
  - the transmissions of one publish equal the links of its delivery tree: none with
    no subscriber, the hop distance with one, `nodes - 1` when every node
    subscribes;
  - `exact(drone-a)` receives `drone-a` only; `prefix(drone)` receives `drone` and
    `drone-a`, and neither `dron` nor `car-a`; the empty prefix receives all;
  - a node that subscribes receives the publishes made after its LSA has spread,
    and one that unsubscribes stops receiving and its branch stops carrying;
  - a subscriber that restarts receives again after it subscribes again, and the
    copy of its old LSA does not keep its old subscriptions alive;
  - after a partition heals, publishes reach the subscribers on the far side; on
    100 nodes the heal adds a static link across the cut, because each side fills
    its 10 neighbour slots while cut (ADR 0007);
  - a publish with a forged signature is neither delivered nor forwarded.
- mesh-wire: golden vectors for the LSA and Publish; decoding rejects each
  malformation listed under Wire format; a version 1 frame is rejected.
- mesh-runtime and mesh-node: over the in-memory transport, a publish reaches a
  subscriber through a relay that does not subscribe, and the relay's application
  sees no delivery.
- coordination-sim, same topologies: a node holds exactly the entities its
  subscriptions cover and the ones it publishes; a task is created for an entity
  the author subscribes to and fails with `UnknownAssignee` for any other; the
  scenarios of ADR 0011 pass with every reader subscribed.
- A command transcript: three meshd in a line; the far node subscribes with
  `drone**`; a publish of `drone-a` is delivered there and not at the middle node,
  and a publish of `car-a` leaves the origin on no link. Outstanding: it has not
  been produced, because meshd binds `[::]` and the container this was built in
  has no IPv6. `scripts/publish-demo.sh` produces it.

## Consequences

- One publish costs the links of its delivery tree instead of
  `2 * links - (nodes - 1)`: at most `nodes - 1`, and nothing when nobody
  subscribes. Only the nodes on the tree verify its signature.
- The redundancy of flooding is gone. A frame dropped at a full writer queue, a
  relay that fails, or a trusted relay that withholds, loses the publish for
  every subscriber behind it; under flooding another path delivered it. The
  application's republish covers a single loss, as before. Recovery on the tree
  needs its own decision.
- While LSDBs differ after a topology or subscription change, nodes compute
  different trees. A publish may then miss a subscriber, or reach a node twice
  and be dropped by the window. It cannot loop, because a node forwards a seq
  once. The interval is bounded by the hold-down plus the time an LSA takes to
  cross the network.
- A new subscription takes effect after its LSA has reached the relays, up to one
  hold-down (1 s) later than the call, and the reader then waits for the next
  publish of each entity.
- Subscribing and unsubscribing each cost one LSA across every link, at most one
  per hold-down per node. Subscriptions are meant to change rarely next to
  publishes.
- Every node learns what every other node subscribes to, and relays see topics,
  which are entity ids, in the clear. Payloads were readable by every trusted
  node already.
- A node that reads many entities one by one runs out of patterns at 64 and has
  to use a prefix. Ids that share readers should share a prefix; choosing ids is
  now part of designing an application.
- A relay matches each publish against the patterns of every node in the LSDB,
  at most 64 each, and the result can be kept per topic until the LSDB changes.
- A node that publishes an id another node also publishes is no longer told
  unless it subscribes to that id.
- An application cannot create a task for an entity it does not subscribe to.
- The tree is not the smallest one. No subscriber is served over a detour, so a
  saving that needs one is not taken, and the choice within a level is greedy: a
  parent that gathers the most nodes of one level can cost a link more in the
  levels above. Against the first draft, on 300,000 random layered graphs of up
  to 21 nodes, it used fewer links on about a quarter, the same on the rest, and
  one link more on one.
- A tree belongs to an origin and a set of subscribers, not to an origin alone.
  A node keeps the trees it computed until the LSDB changes; topics with the same
  subscribers share one.
- The tree counts hops, as routing does, and is bounded by `default_ttl`.
- The wire format changes for the mesh and for coordination. All nodes of a mesh
  change together.
- mesh-types', mesh-node's and coordination-node's APIs change (`Topic` as bytes,
  `Pattern`, `subscribe` in both); drone-mesh changes with them.

## Enforced by

- Types in mesh-types (`mesh/mesh-types/src/topic.rs`), re-exported by mesh-wire:
  `Topic`, `Pattern` and `Subscriptions` cannot hold a value outside their bounds
  or a set that is not canonical, and decoding builds nothing else. mesh-wire
  `tests/codec.rs`:
  `topics_and_patterns_cannot_be_built_out_of_bounds`,
  `subscriptions_are_canonical_and_match_what_their_patterns_match`,
  `patterns_match_as_the_adr_says`.
- Wire format, mesh-wire `tests/codec.rs`: golden vectors
  `lsa_matches_the_adr_layout`,
  `lsa_signing_bytes_match_the_adr`, `publish_matches_the_adr_layout`,
  `publish_signing_bytes_match_the_adr`, `publish_signature_does_not_cover_ttl`; each
  malformation `lsa_patterns_out_of_order_are_rejected`,
  `duplicate_lsa_patterns_are_rejected`,
  `lsa_pattern_covered_by_a_prefix_in_the_list_is_rejected`,
  `lsa_with_more_than_64_patterns_is_rejected_before_reading_them`,
  `lsa_with_an_empty_exact_pattern_is_rejected`,
  `lsa_pattern_longer_than_64_bytes_is_rejected`,
  `lsa_pattern_of_unknown_kind_is_rejected`, `publish_with_an_empty_topic_is_rejected`,
  `publish_with_a_topic_longer_than_64_bytes_is_rejected`; version 1
  `a_version_1_frame_is_rejected_hello_included`; sizes
  `largest_lsa_fits_in_a_frame_and_round_trips` (37105 bytes),
  `largest_payload_fills_a_publish_frame_with_the_longest_topic_exactly`,
  `limits_match_the_adr`; mesh-wire's compile-time assertion that
  `MAX_PAYLOAD_LEN` (65363) fills a Publish frame with the longest topic.
  mesh-identity `tests/identity.rs`:
  `lsa_with_changed_subscriptions_is_rejected` and the `publish_*` signature tests.
- The tree, mesh-proto `tests/tree.rs`: the three rows of the table
  `row_1_subscribers_c_and_d_take_three_transmissions_through_b`,
  `row_2_subscribers_a_and_c_take_two_transmissions_through_a`,
  `row_3_subscriber_e_takes_three_transmissions_through_the_lower_id`, and
  `no_subscriber_takes_no_transmission`; over random connected graphs
  `the_tree_reaches_every_subscriber_at_its_shortest_distance_and_every_leaf_subscribes`
  and `nodes_forward_a_publish_along_exactly_the_tree_they_all_compute`.
- The protocol, mesh-proto `tests/publish.rs`: origination
  (`publish_without_a_known_subscriber_signs_and_sends_nothing_and_takes_no_seq`,
  `publish_goes_once_to_each_subscribing_neighbour_droppable_and_is_not_delivered_here`),
  acceptance from any neighbour and forwarding
  (`a_publish_from_a_neighbour_that_is_not_the_parent_is_accepted_and_not_sent_back`,
  `a_relay_forwards_to_its_children_only_and_delivers_nothing_without_a_pattern`,
  `a_child_on_parallel_links_gets_one_copy_on_the_lowest`,
  `a_child_without_an_up_adjacency_is_skipped`), delivery
  (`an_accepted_publish_is_delivered_only_where_a_held_pattern_matches_its_topic`),
  the held set
  (`subscribing_advertises_the_canonical_held_set_coalesced_by_the_hold_down`,
  `the_limit_counts_held_patterns_and_subscribing_twice_holds_one`), and ADR 0005's
  acceptance and window on Publish frames.
- mesh-sim `tests/publish.rs`, 20 seeds each, after convergence:
  `line_and_ring_deliver_to_exactly_the_subscribers_over_the_tree` and
  `hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers_0` to `_9`
  (exactly once at every subscriber and nowhere else, never at the origin; the same
  tree at every node; transmissions equal the tree's links: 0, the hop distance,
  `nodes - 1`; the patterns; subscribing, unsubscribing, a restarted subscriber; a
  forged publish),
  `after_a_partition_heals_publishes_reach_the_far_side_on_line_and_ring`
  and the partition in the 100-node tests, healed with a static link across the
  cut, `publishes_of_a_restarted_origin_reach_its_subscribers`.
- mesh-runtime `tests/memory.rs` and mesh-node `tests/custom_link.rs`:
  `a_publish_reaches_a_subscriber_through_a_relay_that_does_not_subscribe`;
  mesh-runtime `the_65th_pattern_is_refused`,
  `full_writer_queue_drops_publishes_and_keeps_the_link`,
  `a_queued_publish_is_not_yielded_once_no_held_pattern_matches_it`; mesh-node
  `tests/embed.rs` over QUIC.
- Coordination: coordination-proto `tests/engine.rs`
  (`an_entity_is_published_on_its_id_and_its_envelope_names_no_id`,
  `subscriptions_are_counted_per_pattern_and_drive_the_mesh`,
  `the_65th_subscribed_pattern_is_refused`,
  `a_delivery_no_subscription_covers_or_whose_topic_is_not_utf8_is_dropped_and_counted`,
  `closing_the_last_subscription_that_covers_a_record_forgets_it_unless_this_node_publishes_it`,
  `a_task_needs_a_record_of_its_assignee_from_a_subscription`,
  `a_publisher_learns_of_another_owner_only_while_it_subscribes_to_the_id`) and the
  codec golden vector, with ADR 0012's
  `an_entity_is_applied_only_from_a_publish_and_a_task_only_from_a_send` run on
  the entity's own topic; coordination-sim `tests/scenarios.rs`
  (`a_node_holds_exactly_what_it_subscribes_to_and_publishes_on_line_and_ring`,
  `a_task_needs_a_subscription_to_its_assignee_on_line_and_ring`,
  `a_100_node_mesh_holds_what_it_subscribes_to_and_tasks_need_a_subscription_0` to
  `_3`, and the ADR 0011 scenarios with every reader subscribed); coordination-node
  `tests/three_nodes.rs` (`a_task_through_a_relay_is_followed_to_done`, which also
  drops the subscription and gets `UnknownAssignee` on the next call,
  `a_dropped_subscription_is_closed_before_the_next_call_of_its_caller`,
  `a_subscribe_call_cancelled_before_its_reply_leaves_nothing_subscribed`).
- The transcript: outstanding. `scripts/publish-demo.sh` produces it (three meshd
  in a line, the far node subscribes with `drone**`) on a host with IPv6.
- Sans-IO (R-011, R-016) and the layers (R-017) are unchanged. The mesh matches a
  topic, which is a header the publisher fills in, and still reads no payload;
  as in ADR 0010 that part of rule 3 stays with review.
- Nothing enforces that applications choose ids with useful prefixes. Accepted.
