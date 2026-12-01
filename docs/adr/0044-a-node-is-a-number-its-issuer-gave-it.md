# 0044: A node is a number its issuer gave it

Status: proposed. Supersedes ADR 0043. Amends ADR 0003 (what a `NodeId` is, the
trust list, the wire format and the usable-key rule), ADR 0042 (the frame version),
ADR 0005 and ADR 0013 (the bytes an LSA, a Publish and an announcement sign),
ADR 0004 (the announcement), ADR 0011 and ADR 0021 (the coordination layer's
format), ADR 0012 and ADR 0015 (what a node is configured with) and ADR 0027 (the
gRPC contract and meshd).

## Context

A `NodeId` was the 32 bytes of a node's Ed25519 public key (ADR 0003), and admission
was a static list of trusted keys. The id did two things: it named the node in
routes, addresses, neighbour lists and the coordination layer's messages, and it was
the key a signature is checked with. Every frame paid 32 bytes for each node it
named. ADR 0043 let a frame write a node as a two-byte name on a link whose two ends
held the same names, said so with a digest in the Hello, and kept the key as the id
everywhere else: two forms of four frame kinds, a per-link switch, and a list of
names beside the trust list that every node had to hold alike.

The owner decided to tell the two apart everywhere instead: an id is a number that
someone assigns, and the key only proves that a node owns its number. Assigning
numbers needs one place that never gives a number twice, and a way for every node
to check an assignment without asking that place.

## Decision

**A `NodeId` is an assigned number, a `u16`, in every layer**: model, the wire,
routing, the coordination layer's messages, the gRPC contract and meshd.
`model::NodeId` wraps the number (`from_raw`, `as_raw`, `LEN = 2`, written
big-endian), is displayed as the decimal number, and is ordered as the number; that
order is the tie-break wherever the code breaks a tie by node (routing, the lower id
dials, the lower owner of an entity wins). `NodeName` is gone.

**A mesh has an id**, `MeshId`, 16 opaque bytes (messaging-wire). It never travels
in a frame. Every signature covers it, so what one mesh signed is refused in another.

**A member record binds a number to a key**, signed by the mesh's issuer, an
Ed25519 key that is not a node's:

    MemberRecord = version:u8 (=1) mesh:[u8;16] node:u16 public_key:[u8;32]
                   revision:u64 signature:[u8;64]

123 bytes. The issuer signs the tag `mesh-member-v1` followed by the 59 bytes before
the signature. Its text form, for configuration and the command line, is those 123
bytes in hex; lowercase is written, either case is read. A record of another version
does not decode. messaging-wire holds the encoding; messaging-identity signs
(`Issuer`) and verifies, as it does for LSAs.

**`Membership` replaces `TrustedKeys` and ADR 0043's `Names`** (messaging-identity).
It is built from the issuer's public key, the mesh id and records, and refuses, with
an error that names the node and the revision of the record:

- an issuer key or a record key that is not usable (ADR 0003: the canonical encoding
  of a prime-order point);
- a record of another mesh, or one the issuer did not sign;
- two records of one node at one revision with different keys;
- one key held under two nodes.

For one node it holds the record of the highest revision. Every record is checked,
a record a higher one replaces included, and a bad one refuses the whole membership:
two records of one node at one revision with different keys refuse it wherever they
stand among the others. The order of the records changes neither what is held nor
the error: the records are taken in the order of node, revision and key, and the
error is that of the first record refused in that order. Two copies of one record
are one. The key check is made among the held records only, so
a key that a higher revision took from one node may be another node's. `Membership`
answers the key of an id, the id of a key and whether an id is a member, and verifies
LSAs, Publishes and announcements as `TrustedKeys` did, with the memo of valid
signatures the 100-node simulations rely on (ADR 0025). `VerifyErrorKind::UntrustedOrigin`
now means that no record holds the origin.

**Signatures cover numbers and the mesh.** An LSA signs `mesh-lsa-v4`, a Publish
`mesh-publish-v2`, an announcement `mesh-announce-v2`, each followed by the mesh id
and then the fields as before, each node written as its two bytes. A `NodeKey` is
built from a seed and a `Membership` (`NodeKey::new`): its id is the number of the
record that holds its public key and its mesh the membership's. A node whose key no
record holds cannot be built (`NotAMemberError`), and messaging-node refuses to start
it before it binds a socket.

**One form on the wire again.** Every frame writes a node as two bytes; the names,
`encode_named` and `decode_named`, the `0x80` kind flag, `UnknownName` and the digest
in the Hello are gone. The frame version is 6, the announcement's with it.

    Hello      = heard:u8 (0|1)
    Lsa        = lifetime_ms:u32 origin:u16 seq:u64 run:u64 count:u16 neighbor:u16*count
                 subscriptions signature:[u8;64]
    Data       = src:u16 dst:u16 ttl:u8 class channel payload
    Publish    = origin:u16 seq:u64 ttl:u8 topic signature:[u8;64] payload
    LsaRequest = origin:u16 held_seq:u64 held_run:u64 ttl:u8
    Announce   = origin:u16 seq:u64 addrs signature:[u8;64]

`MAX_PAYLOAD_LEN` is 65 393, what a Publish with the longest topic leaves of a frame;
the longest Data header is 57 bytes. messaging-wire checks both at compile time.

**A number the receiver holds no record of is a number.** A frame that names one
decodes. An LSA or a Publish whose origin no record holds cannot be verified and is
dropped as one of an untrusted origin was. An LSA of a member that lists a neighbour
no record holds is verified and held; that neighbour is routed as an untrusted
neighbour was: it has no LSA of its own, so no edge to it is two-way and no route
leads to it. A Data frame from or to such a number is dropped where a Data frame of
an untrusted node was (`messages_untrusted`, or unroutable). Nothing compares the
records two nodes hold, and no link is refused because they differ.

**Links.** The link layer still authenticates the peer's Ed25519 key with TLS 1.3 raw
public keys and still reports a 32-byte `PeerKey`; messaging-link knows nothing of
numbers. The TLS verifiers of messaging-link-tls accept a key only if a record of the
node's membership holds it. messaging-runtime turns the peer's key into its number by
looking the key up in the membership; a key no record holds, which only a transport
that does not check it can bring, closes the link at once as refused (`untrusted`),
and a static address that brought it is dialed again after the delay of a link that
never became adjacent. A link dialed toward a discovered peer is taken only if the
peer's key is the one its record holds. Discovery, who dials and the other rules
decided by the order of ids follow the numbers.

**Configuration.** messaging-node's `NodeConfig` and `LinkConfig` and
coordination-node's `Config` take the node's seed, the mesh id, the issuer's public
key and the member records, the node's own among them; `trust` and `names` are gone.
`node_id(seed)` is replaced by `public_key(seed)`, re-exported by coordination-node
with `Issuer`, `MemberRecord`, `MeshId`, `HexError` and `RecordTextError`.

**Issuing.** messaging-identity's `Issuer` (from a seed) signs a record, and refuses a
key that is not usable. meshd gains two commands and loses one:

- `meshd public-key --seed-file <path>` prints the hex public key of a seed, a node's
  or an issuer's. It replaces `meshd node-id`.
- `meshd issue --issuer-seed-file <path> --mesh <32 hex digits> --node <0..65535>
  --key <64 hex digits> --ledger <path> [--revision <n>] [--rotate]` prints one
  record in hex and appends it to the ledger, which it creates if absent when it
  issues a record; a refused issue leaves no ledger behind. The ledger
  is a file of records, one a line, as `--members-file` reads them; only its records
  of the same mesh count, and a line that is not a record stops the command. The
  revision is 1 by default. It refuses, with `--rotate` or without:
  - a key the ledger shows under another node;
  - the revision 18446744073709551615 (`u64::MAX`), above which no revision could
    rotate the node;
  - for a node and revision the ledger shows, a key other than the one it holds there.

  Without `--rotate`, a node the ledger shows is issued only a record the ledger
  holds, again; anything else is refused, and the message says to give `--rotate`
  and a revision above the ledger's highest for the node. With `--rotate` the
  revision must be above the ledger's highest for that node, and it is not raised
  for the caller. The record is written as one line in one write, on a line of its
  own when the ledger's last line has no newline, and synced to disk before it is
  printed, so a record is never handed out that the ledger does not hold. One process
  issues at a time: the ledger does not guard against two `meshd issue` at once,
  which can give one number to two keys and mix their lines.
- `meshd run` takes `--mesh`, `--issuer`, and the records as `--member <record>` and
  `--members-file <path>`, each repeatable; a members file holds one record a line
  and blank lines. `--trust` and `--name` are gone.

**The coordination layer** writes author and owner as two bytes; its format is
version 4. Nothing it derives (task ids, entity ownership) took bytes of a key.

**The gRPC contract** (mesh.proto) gives every node id as a `uint32` holding the
number, in the fields that held 32 bytes, at the same field numbers. meshd reads no
node id from a request; every node id of the contract is in a reply.

**Tests and harnesses** build memberships by issuing records with a test issuer, with
a small helper in each test target that needs one (`tests/members/` or
`tests/common/`; no crate is added and no product crate gains test-only code).
messaging-sim deals the numbers `1..=n` to its nodes in an order drawn from its seed,
as the order of its nodes' keys was before, and both DDIL runs number node `i` as
`i + 1`. The
netns node process takes every node's record with `--members`, in place of
`--nodes`; the mesh and its issuer are those of the shared player module. A DDIL
transcript writes a node in `mark-start` as its two bytes in hex, so that the
checkers' order of ids is the order of the numbers.

Not taken:

- **An id derived from the key** (ZeroTier, Yggdrasil). Nothing to assign and no
  conflict possible, but the id changes with the key, and a hash short enough to
  matter is four to five bytes and easier to collide the shorter it is.
- **Names on the wire only, ids staying keys** (ADR 0043). Two forms of four frame
  kinds and a switch per link, a digest in every Hello, and 32-byte ids everywhere
  else: in the API, the coordination layer's messages, the signatures.
- **A control plane that assigns ids online.** It needs a server a node can reach
  when it joins, which a DDIL mesh cannot promise.
- **Refusing a link on a differing membership digest.** It cuts existing links
  whenever one node is configured ahead of another, and it is unnecessary once the
  issuer guarantees one key per number.
- **A lock on the ledger.** Issuing is an operator's act done in one place, so two
  `meshd issue` on one ledger at once are not a case to guard against.

Left for later: distributing records over the mesh, fetching the record of a number
a node does not hold, revocation, expiry, more than one issuer, and key rotation
beyond "a higher revision replaces a lower one when both are configured".

## Consequences

- A node cannot join a mesh without a record from its issuer, and it links to, and
  takes what is signed by, only the nodes whose records it holds.
- An id means something only inside its mesh. Two meshes number their nodes alike,
  and what one signs is refused in the other.
- Rules decided by the order of ids, such as who dials, which next hop wins a tie and
  which owner of one entity id wins, now follow the numbers the issuer assigned rather
  than an order no one chose. In the DDIL runs the lower index is the lower id.
- Where the order of the numbers follows the order nodes start and announce in, the
  first come, first served neighbour limit of ADR 0007 can split one segment into
  cliques. messaging-sim's hundred nodes on one segment, numbered `i + 1` in the
  order of their indices, linked as nine cliques of eleven and one node alone, and
  `hundred_nodes_with_ten_neighbours_deliver_to_exactly_the_subscribers` failed
  after its partition healed; numbered in an order drawn from the seed they link as
  one component, as with keys. An issuer that numbers nodes in the order they are
  deployed may meet this; choosing neighbours (docs/roadmap.md) is left open.
- A number must never be issued to a second node. Only the ledger of `meshd issue`
  keeps that: an issuer that signs without it, or with a lost or forked ledger, can
  give one number two keys, and nodes given different records then read one number as
  two nodes. So can two `meshd issue` on one ledger at once, which the ledger does
  not guard against. A record of the same revision with another key is refused where
  both are configured; nothing else notices.
- A node that holds an older revision of a member's record drops what that member
  signs with its new key, and refuses its links, until it is given the new record.
- Sizes, header and fields only (a link adds its length prefix and TLS record):

  | | Before (ADR 0042) | Now |
  |-|-------------------|-----|
  | Hello | 3 | 3 |
  | LSA, n neighbours, patterns of p bytes in all | 121 + 32n + 2·patterns + p | 91 + 2n + 2·patterns + p |
  | Data header | 69 to 117 | 9 to 57 |
  | Publish header, topic of t bytes | 108 + t | 78 + t |
  | LsaRequest | 51 | 21 |
  | Announcement, addresses of a bytes in all | 107 + addresses + a | 77 + addresses + a |
  | A task message's coordination envelope, assignee of e bytes | 91 + e | 31 + e |

  The largest LSA, 1 024 neighbours and 64 patterns of 64 bytes, is 6 363 bytes where
  it was 37 113. A member record is 123 bytes, configuration only.
- `MAX_PAYLOAD_LEN` grows from 65 363 to 65 393 bytes.
- A node of frame version 5 does not link with one of version 6, nor does a
  coordination layer of format 3 read one of format 4, as at each earlier change.
- meshd's command line changes (`public-key`, `issue`, `run --mesh --issuer --member
  --members-file`), and a gRPC client generated from the old contract reads node ids
  as bytes; clients are generated again.
- The traces name a node by its number, as its `Display` does.
- How long the routes take to settle and the DDIL measures were not measured again
  for this ADR; the verdicts of `cargo xtask ddil` are expected unchanged
  (`harness/ddil-expectations.txt`).

## Enforced by

- The type: `NodeId` holds a `u16`, `NodeKey::new` takes a `Membership`, and
  `Membership::new` is the only way to one.
- messaging-wire's `member` tests (`a_member_record_matches_the_adr_layout_in_123_bytes`,
  `a_member_record_signs_its_tag_and_every_field_before_the_signature`,
  `a_member_record_of_another_version_is_rejected`,
  `the_text_of_a_member_record_is_its_encoding_in_hex`, `a_mesh_id_is_32_hex_digits`,
  `every_member_record_round_trips_in_bytes_and_in_text`); its `codec` tests of the
  layouts (`lsa_matches_the_adr_layout`, `lsa_signing_bytes_match_the_adr`,
  `publish_signing_bytes_match_the_adr`, `an_lsa_request_matches_the_adr_layout` and
  the rest), `a_version_5_frame_is_rejected_the_lsa_that_wrote_its_nodes_in_32_bytes_included`,
  `signing_bytes_differ_between_meshes`, `limits_match_the_adr`; its `announce` tests
  `announce_matches_the_adr_layout`, `signing_bytes_are_the_tag_the_mesh_and_the_body`
  and `a_version_5_announce_is_rejected`; and its compile-time assertions.
- messaging-identity's `identity` tests: `a_membership_holds_the_record_of_the_highest_revision_of_a_node`,
  `a_record_of_another_mesh_is_refused_and_named`,
  `a_record_another_issuer_signed_is_refused_and_named`,
  `a_record_changed_in_any_bit_is_refused`,
  `two_records_of_one_node_and_revision_with_different_keys_are_refused`,
  `two_records_of_one_node_and_revision_with_different_keys_are_refused_in_every_order`,
  `a_valid_record_set_in_any_order_is_the_same_membership`,
  `the_order_of_the_records_never_changes_the_membership_or_the_error`,
  `one_key_held_under_two_nodes_is_refused`,
  `a_key_a_higher_revision_took_from_a_node_may_be_another_nodes`,
  `weak_and_invalid_keys_cannot_be_members`, `an_issuer_signs_only_a_usable_key`,
  `an_issuer_that_is_not_a_usable_key_is_refused`,
  `a_node_key_without_a_record_cannot_be_built`,
  `a_signature_of_one_mesh_is_refused_in_another`.
- messaging-link-tls's `a_dialer_whose_key_the_acceptor_holds_no_record_of_gets_no_link_on_either_side`;
  messaging-runtime's `a_link_from_a_key_without_a_record_is_refused`;
  messaging-node's `a_peer_whose_key_has_no_record_gets_no_link`,
  `a_node_whose_key_no_record_holds_is_not_started` and
  `a_record_another_issuer_signed_is_refused_and_named`.
- messaging-proto's `node` tests:
  `a_data_frame_from_a_node_without_a_record_decodes_and_is_counted_untrusted`,
  `an_lsa_whose_origin_has_no_record_is_dropped_and_not_flooded`,
  `an_lsa_of_a_member_listing_a_node_without_a_record_is_held_and_that_node_is_not_routed`.
- coordination-proto's `codec` goldens and
  `a_version_3_message_that_wrote_its_nodes_in_32_bytes_is_rejected`.
- meshd's `cli` tests: `issue_signs_the_record_of_a_node_the_ledger_does_not_show`,
  `issue_refuses_a_node_the_ledger_shows_with_another_key_unless_rotating`,
  `a_rotation_needs_a_revision_above_the_ledgers_for_the_node`,
  `issue_refuses_a_second_key_for_a_revision_of_a_node_the_ledger_holds_even_after_a_rotation`,
  `without_rotate_a_node_the_ledger_shows_is_issued_only_a_record_the_ledger_holds`,
  `issue_refuses_the_highest_revision_as_it_leaves_no_revision_to_rotate_to`,
  `issue_refuses_a_key_the_ledger_shows_under_another_node_even_when_rotating`,
  `issue_refuses_a_ledger_with_a_line_that_is_not_a_record_and_a_key_that_is_not_usable`,
  `run_takes_every_flag_and_repeats_members_and_dial`, and the binary's
  `issue_prints_a_record_appends_it_to_the_ledger_and_refuses_a_second_key_for_a_node`,
  `issue_appends_its_record_on_a_line_of_its_own_after_a_last_line_without_a_newline`,
  `an_issue_the_ledger_refuses_creates_no_ledger_that_did_not_exist`
  and `public_key_prints_the_hex_public_key_of_the_seed_in_the_file`.
- Both DDIL runs and the simulators run every node from issued records.
- Nothing checks that a deployment's issuer kept one ledger, that one `meshd issue`
  ran at a time, or that every node was given the latest records.
