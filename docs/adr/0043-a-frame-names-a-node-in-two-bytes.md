# 0043: A frame names a node in two bytes

Status: proposed. Amends ADR 0003 (how a frame writes a node; the wire format gains
a second form of the LSA, Data and LsaRequest frames), ADR 0013 (of the Publish
frame), ADR 0042 (a Hello gains the digest of its sender's names) and ADR 0012,
ADR 0015 and ADR 0027 (the configuration of a node gains names). The frame version
stays 5: ADR 0042 made it 5 on the same branch and no node of version 5 without
this exists.

## Context

A `NodeId` is the 32 bytes of a node's Ed25519 public key (ADR 0003). It does two
things: it names the node, in routes, addresses and neighbour lists, and it is the
key a signature is checked with. Every frame paid 32 bytes for each node it named:
an LSA for its origin and for each neighbour, a Data frame for its source and its
destination, a Publish and an LsaRequest for their origin.

Counted in the in-process run on `limited-9k6` (five nodes in a line, seed 1,
frames as they are on a link):

- an LSA was 205 bytes on average once the routes had settled, and the LSAs were a
  quarter of what the eight directions carried in the first 3 s;
- a publish of a 200-byte body was 379 bytes, 60% of the link under the nominal
  load;
- a task message was about 240 bytes.

ADR 0003 considered a hash in place of the key and found it "would shorten nothing
that matters at this scale". At 9 600 bit/s and below it does.

The owner asked whether the name and the key can be told apart, and chose names
given by configuration, as the trust list is today, on the condition that the same
form can later be handed out by whatever replaces the static list.

## Decision

A node may be given a short name, a `NodeName` of two bytes. A name is given by
configuration, means nothing without the list that gives it, and stands for one
node; a node has one name. The list is `Names` (messaging-wire), held with the
trust list (`TrustedKeys::named`).

**A `NodeId` stays the key.** The API, the routes, the LSDB and what a signature
covers are unchanged: an LSA and a Publish are signed over the 32-byte ids, as
before, and a receiver turns names back into ids before it checks a signature. A
name is only how a frame writes a node on a link.

**A frame has two forms.** The kind byte with its high bit set (`0x80`) says the
frame writes each of its nodes as a name; without it, as its 32 bytes, as before.

    Lsa        = lifetime_ms:u32 origin:Node seq:u64 run:u64 count:u16 neighbor:Node*count
                 subscriptions signature:[u8;64]
    Data       = src:Node dst:Node ttl:u8 class channel payload
    Publish    = origin:Node seq:u64 ttl:u8 topic signature:[u8;64] payload
    LsaRequest = origin:Node held_seq:u64 held_run:u64 ttl:u8
    Node       = NodeId (32 bytes) | NodeName (u16), by the kind byte

A frame is written with names only when every node of it has one; a frame with a
node that has none is written in full. Neighbours stay in ascending order of their
ids in both forms. A name the reader does not hold does not decode (`UnknownName`),
and the frame is counted malformed.

**A Hello says which names its sender holds.**

    Hello = flags:u8 [names:u32 if flags & 2]
    flags = heard (1) | holds names (2)

`names` is `Names::digest`: 32 bits of a hash over the pairs in order of name, the
same for the same set whatever order it was built in. A node that holds no names
sends none, and its Hello is three bytes as in ADR 0042.

**Names are used on a link only while both ends hold the same.** A node writes
frames with names on a link, and accepts them there, only when the digest of the
peer's last Hello on that link is its own. A node's first frame on a link is its
Hello and a link keeps its order, so a node knows what its peer holds before any
frame that could carry a name. Where the digests differ, or one end has no names,
both write in full and the link works as before.

**Configuration.** `Config::names` of coordination-node, `NodeConfig::names` and
`LinkConfig::names` of messaging-node, and `--name <number>=<node id>` of meshd,
which may be repeated, each take the whole list, the node's own name in it. They
are empty by default.

Not taken:

- **A node's place in the trust list as its name.** No configuration at all, but a
  list that gains a node moves every place after it, and two nodes whose lists
  differ for a time read one number as two nodes. An explicit name does not move.
- **`NodeId` itself a short number, the key looked up from it everywhere.** It
  reaches model, the gRPC contract and every application for nothing more on a
  link than this gives. It can follow; the wire would not change again.
- **A truncated hash of the key.** Needs no list, but four to eight bytes, and the
  shorter it is the easier a key that collides is to find.
- **Names without the digest.** Two nodes given different lists by mistake would
  read one name as two nodes. An LSA or a Publish would then fail its signature,
  but a Data frame is not signed (ADR 0012) and would be sent toward the wrong
  node.
- **An escape for one node in a frame of names.** Every frame would grow by the
  escape in the worst case and `MAX_PAYLOAD_LEN` with it. A frame is all names or
  all ids.
- **Names in the announcement and in the coordination layer's messages.** An
  announcement is heard by nodes it has no link with, so nothing is agreed. A task
  message names its author and owner in the payload, which the messaging layer
  does not read (ADR 0010); 64 bytes a task message stay.
- **Dropping the signature of an LSA or a Publish.** 64 bytes of each. It is what
  keeps a relay from forging them (ADR 0005) and is a different decision.

## Consequences

- With names, on a link (frame, length prefix and TLS record), as the run below
  counted them: an LSA is 127 bytes on average where it was 205, a publish of 200
  bytes 349 where it was 379, a task message about 181 where it was about 240. An
  LsaRequest is 47 where it was 77. A Hello is 33 bytes, four more than without
  names.
- Measured in the in-process run, which now gives every node a name, on
  `limited-9k6`, seed 1, as a share of what the eight directions carry, before
  ADR 0042 and after this ADR:

  | | Hello | LSA | Publish | Data | All |
  |-|-------|-----|---------|------|-----|
  | light, from 10 s | 7.8% → 2.8% | 1.3% → 0.8% | 7.7% → 7.1% | 1.0% → 0.7% | 17.7% → 11.4% |
  | the first 3 s, light | 12.0% → 4.6% | 24.5% → 17.0% | | | 36.5% → 21.5% |
  | nominal, from 10 s | 7.8% → 2.8% | 1.2% → 0.7% | 60.7% → 62.6% | 9.4% → 7.0% | 79.0% → 73.1% |

  Under the nominal load, which is above what the link carries, the room went to
  publishes: 1 882 crossed a link in the run where 1 681 had.
- The same run with its rate replaced, three seeds, the worst of them, before
  ADR 0042 and after this ADR, in ms; the measures move in steps of 1 s:

  | Rate, bit/s | N2 light | N2 nominal | N2 `partition-30s` | E5 nominal | V1 `partition-30s` |
  |-------------|----------|------------|--------------------|------------|--------------------|
  | 9 600 | 2 501 → 2 501 | 3 501 → 2 501 | 2 492 → 1 492 | 4 167 → 3 753 | 8 124 → 4 912 |
  | 4 800 | 5 501 → 4 501 | 7 501 → 4 501 | 6 492 → 5 492 | 10 480 → 8 442 | 18 368 → 15 238 |
  | 2 400 | 11 501 → 7 501 | 11 501 → 10 501 | 12 492 → 9 492 | 34 923 → 20 174 | 52 116 → 30 101 |
  | 1 200 | 22 501 → 17 501 | 22 501 → 17 501 | 21 492 → 18 492 | 101 184 → 60 441 | 60 356 → 65 784 |

  The rates below 9 600 are no profile of the matrix and nothing keeps these
  figures. The netns run, over QUIC, has not been played with names.
- Every node must be given the whole list, its own name in it. A node given a list
  that differs from its neighbour's by one pair writes in full on that link, and
  nothing reports it but the size of its frames. A wrong list costs bytes and never
  a frame.
- Two lists that differ and share a digest, once in four thousand million pairs of
  lists, would let a name be read as another node. A signed frame would then be
  refused; a Data frame would go astray.
- Membership that changes at run time (docs/roadmap.md) can hand out the same
  pairs. A name must then never be given to a second node, and one place must give
  them, since two halves of a partition could otherwise give one name twice.
  While two nodes hold different lists they write in full on their link.
- `Frame::encode` and `Frame::decode` keep their meaning, every node in full;
  `encode_named` and `decode_named` take the names. `Data::encoded_len` and
  `Publish::encoded_len` are the length in full, which is what a link's schedule
  counts against its limits: with names a link holds a little less than its limit
  in bytes.
- messaging-sim reads the frames of its links in full, so a simulation whose nodes
  were given names would not see their LSAs and Data frames where it looks at
  them. None gives names.

## Enforced by

- messaging-wire's `names` tests: the layout of each frame with names
  (`a_named_lsa_matches_the_adr_layout_and_is_thirty_bytes_shorter_a_node` and the
  three beside it), the Hello
  (`a_hello_says_which_names_its_sender_holds_in_four_bytes_more`),
  `a_frame_with_a_node_that_has_no_name_is_written_in_full`,
  `a_name_the_reader_does_not_hold_is_refused`,
  `named_neighbors_must_ascend_by_the_nodes_they_stand_for`,
  `a_name_stands_for_one_node_and_a_node_has_one_name`,
  `the_digest_is_of_the_set_of_names_whatever_their_order`, and the property
  `a_frame_round_trips_through_names_and_is_never_longer`.
- messaging-proto's `names` tests:
  `two_nodes_that_hold_the_same_names_write_their_lsas_with_them`,
  `a_named_lsa_of_one_neighbor_is_sixty_bytes_shorter`,
  `nodes_whose_names_differ_stay_linked_and_write_every_node_in_full`,
  `a_node_with_names_and_one_without_write_every_node_in_full`,
  `a_named_frame_on_a_link_whose_names_differ_is_malformed`,
  `nodes_that_hold_no_names_write_every_node_in_full` and
  `before_the_peers_hello_a_node_writes_in_full_and_says_which_names_it_holds`.
- meshd's `cli` test
  `run_takes_a_name_for_each_node_and_refuses_one_that_is_not_a_number_and_an_id`.
- Both DDIL runs give every node a name, so `cargo xtask ddil` and
  `cargo xtask ddil-netns` judge every row of ADR 0019 on frames with names.
- Nothing checks that every node of a deployment was given the same list.
