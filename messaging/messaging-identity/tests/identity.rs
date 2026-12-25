use ed25519_dalek::{Signer, SigningKey};
use messaging_identity::{
    Issuer, Membership, MembershipError, NodeKey, VerifyErrorKind, public_key,
};
use messaging_wire::{
    AddrList, Announce, AnnounceBody, AttachmentId, AttachmentStatement, AttachmentTable,
    CapacityError, Cost, Frame, Lsa, MemberRecord, MeshId, NodeId, Pattern, Payload, Publish,
    PublishBody, Signature, StatedLink, Subscriptions, Topic,
};
use proptest::prelude::*;

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

const MESH: MeshId = MeshId::from_bytes([0x4d; 16]);
const ISSUER_SEED: [u8; 32] = [0xee; 32];

fn hex32(s: &str) -> TestResult<[u8; 32]> {
    let mut out = [0u8; 32];
    for (i, b) in out.iter_mut().enumerate() {
        let pair = s.get(2 * i..2 * i + 2).ok_or("hex too short")?;
        *b = u8::from_str_radix(pair, 16)?;
    }
    Ok(out)
}

fn id(seed: u8) -> NodeId {
    NodeId::from_raw(u16::from(seed))
}

fn record(seed: u8) -> TestResult<MemberRecord> {
    Ok(Issuer::from_seed(ISSUER_SEED).issue(MESH, id(seed), public_key([seed; 32]), 1)?)
}

/// A table of one attachment on which the node has a link to the same one of each of `peers`.
fn linked_to(peers: impl IntoIterator<Item = NodeId>) -> Result<AttachmentTable, CapacityError> {
    let links = peers
        .into_iter()
        .map(|peer| ((peer, AttachmentId::ONLY), Cost::DEFAULT));
    stating(AttachmentStatement {
        links: links.collect(),
        ..AttachmentStatement::default()
    })
}

fn stating(statement: AttachmentStatement) -> Result<AttachmentTable, CapacityError> {
    AttachmentTable::new([(AttachmentId::ONLY, statement)].into())
}

/// The members whose seeds are `[s; 32]` for each `s` of `seeds`, node `s` each.
fn members(seeds: &[u8]) -> TestResult<Membership> {
    let records = seeds
        .iter()
        .map(|&s| record(s))
        .collect::<TestResult<Vec<_>>>()?;
    Ok(Membership::new(
        Issuer::from_seed(ISSUER_SEED).public_key(),
        MESH,
        records,
    )?)
}

fn key(seed: u8) -> TestResult<NodeKey> {
    Ok(NodeKey::new([seed; 32], &members(&[seed])?)?)
}

/// A record signed by the issuer whatever its key, as a faulty issuer would sign it.
fn signed_record(node: NodeId, public_key: [u8; 32], revision: u64) -> MemberRecord {
    let mut record = MemberRecord {
        mesh: MESH,
        node,
        public_key,
        revision,
        signature: Signature::from_bytes([0; 64]),
    };
    let signature = SigningKey::from_bytes(&ISSUER_SEED).sign(&record.signing_bytes());
    record.signature = Signature::from_bytes(signature.to_bytes());
    record
}

fn signed(seed: u8, seq: u64, neighbors: &[NodeId]) -> TestResult<(NodeKey, Membership, Lsa)> {
    let key = key(seed)?;
    let trusted = members(&[seed])?;
    let lsa = key
        .sign_lsa(
            seq,
            7,
            linked_to(neighbors.iter().copied())?,
            Subscriptions::default(),
            30_000,
        )
        .into_lsa();
    Ok((key, trusted, lsa))
}

#[test]
fn public_key_matches_rfc8032_test_vector_1() {
    assert_eq!(
        public_key(
            hex32("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60").unwrap()
        ),
        hex32("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a").unwrap()
    );
}

#[test]
fn a_node_key_takes_the_number_and_the_mesh_of_the_record_that_holds_its_key() {
    let key = NodeKey::new([3; 32], &members(&[1, 3]).unwrap()).unwrap();
    assert_eq!(key.node_id(), id(3));
    assert_eq!(key.mesh(), MESH);
    assert_eq!(key.public_key(), public_key([3; 32]));
}

#[test]
fn a_node_key_without_a_record_cannot_be_built() {
    let err = NodeKey::new([2; 32], &members(&[1, 3]).unwrap()).unwrap_err();
    assert_eq!(err.public_key(), public_key([2; 32]));
    assert!(err.to_string().contains("no member record"));
}

#[test]
fn a_membership_answers_the_key_of_an_id_and_the_id_of_a_key() {
    let members = members(&[1, 2]).unwrap();
    assert_eq!(members.mesh(), MESH);
    assert_eq!(
        members.issuer(),
        Issuer::from_seed(ISSUER_SEED).public_key()
    );
    assert_eq!(members.key_of(id(2)), Some(public_key([2; 32])));
    assert_eq!(members.node_of(&public_key([1; 32])), Some(id(1)));
    assert_eq!(members.key_of(id(3)), None);
    assert_eq!(members.node_of(&public_key([3; 32])), None);
    assert!(members.contains(&id(1)));
    assert!(!members.contains(&id(3)));
    assert_eq!(members.ids().copied().collect::<Vec<_>>(), [id(1), id(2)]);
    assert_eq!(
        members.public_keys().collect::<Vec<_>>(),
        [public_key([1; 32]), public_key([2; 32])]
    );
}

#[test]
fn a_membership_holds_the_record_of_the_highest_revision_of_a_node() {
    let issuer = Issuer::from_seed(ISSUER_SEED);
    let old = issuer.issue(MESH, id(1), public_key([1; 32]), 1).unwrap();
    let new = issuer.issue(MESH, id(1), public_key([9; 32]), 2).unwrap();
    for records in [[old, new], [new, old]] {
        let members = Membership::new(issuer.public_key(), MESH, records).unwrap();
        assert_eq!(members.key_of(id(1)), Some(public_key([9; 32])));
        assert_eq!(members.record(id(1)), Some(&new));
        assert_eq!(members.node_of(&public_key([1; 32])), None);
    }
}

#[test]
fn the_same_record_given_twice_is_held_once() {
    let members = Membership::new(
        Issuer::from_seed(ISSUER_SEED).public_key(),
        MESH,
        [record(1).unwrap(), record(1).unwrap()],
    )
    .unwrap();
    assert_eq!(members.ids().count(), 1);
}

#[test]
fn a_record_of_another_mesh_is_refused_and_named() {
    let issuer = Issuer::from_seed(ISSUER_SEED);
    let other = MeshId::from_bytes([0x4e; 16]);
    let elsewhere = issuer.issue(other, id(2), public_key([2; 32]), 5).unwrap();
    let err =
        Membership::new(issuer.public_key(), MESH, [record(1).unwrap(), elsewhere]).unwrap_err();
    assert_eq!(
        err,
        MembershipError::OtherMesh {
            node: id(2),
            revision: 5,
            mesh: other
        }
    );
    assert!(err.to_string().contains("node 2 revision 5"));
}

#[test]
fn a_record_another_issuer_signed_is_refused_and_named() {
    let stranger = Issuer::from_seed([0xdd; 32]);
    let forged = stranger.issue(MESH, id(2), public_key([2; 32]), 1).unwrap();
    let err = Membership::new(
        Issuer::from_seed(ISSUER_SEED).public_key(),
        MESH,
        [record(1).unwrap(), forged],
    )
    .unwrap_err();
    assert_eq!(
        err,
        MembershipError::BadSignature {
            node: id(2),
            revision: 1
        }
    );
    assert!(err.to_string().contains("node 2 revision 1"));
}

proptest! {
    #[test]
    fn a_record_changed_in_any_bit_is_refused(bit in 0usize..(8 * MemberRecord::LEN)) {
        let mut bytes = record(1).unwrap().encode();
        bytes[bit / 8] ^= 1 << (bit % 8);
        if let Ok(changed) = MemberRecord::decode(&bytes) {
            let result = Membership::new(
                Issuer::from_seed(ISSUER_SEED).public_key(),
                MESH,
                [changed],
            );
            prop_assert!(result.is_err());
        }
    }
}

#[test]
fn two_records_of_one_node_and_revision_with_different_keys_are_refused() {
    let issuer = Issuer::from_seed(ISSUER_SEED);
    let first = issuer.issue(MESH, id(1), public_key([1; 32]), 3).unwrap();
    let second = issuer.issue(MESH, id(1), public_key([2; 32]), 3).unwrap();
    let err = Membership::new(issuer.public_key(), MESH, [first, second]).unwrap_err();
    assert_eq!(
        err,
        MembershipError::ConflictingRecords {
            node: id(1),
            revision: 3
        }
    );
}

#[test]
fn two_records_of_one_node_and_revision_with_different_keys_are_refused_in_every_order() {
    let issuer = Issuer::from_seed(ISSUER_SEED);
    let first = issuer.issue(MESH, id(1), public_key([1; 32]), 1).unwrap();
    let second = issuer.issue(MESH, id(1), public_key([2; 32]), 1).unwrap();
    let higher = issuer.issue(MESH, id(1), public_key([3; 32]), 2).unwrap();
    for records in [
        [first, second, higher],
        [first, higher, second],
        [second, first, higher],
        [second, higher, first],
        [higher, first, second],
        [higher, second, first],
    ] {
        let revisions = records.map(|r| r.revision);
        assert_eq!(
            Membership::new(issuer.public_key(), MESH, records).unwrap_err(),
            MembershipError::ConflictingRecords {
                node: id(1),
                revision: 1
            },
            "revisions in the order {revisions:?}"
        );
    }
}

/// What a membership holds, or the error that refused it.
fn outcome(records: &[MemberRecord]) -> Result<Vec<MemberRecord>, MembershipError> {
    let members = Membership::new(
        Issuer::from_seed(ISSUER_SEED).public_key(),
        MESH,
        records.iter().copied(),
    )?;
    Ok(members
        .ids()
        .filter_map(|&node| members.record(node).copied())
        .collect())
}

/// Records of nodes 1 to 6, at revisions 1 to 4, each (node, revision) with a key of
/// its own, in some order, and the same records in another.
fn a_valid_record_set_in_two_orders()
-> impl Strategy<Value = (Vec<MemberRecord>, Vec<MemberRecord>)> {
    prop::collection::vec((1u8..=6, 1u8..=4), 0..12).prop_flat_map(|picks| {
        let records: Vec<MemberRecord> = picks
            .into_iter()
            .map(|(node, revision)| {
                signed_record(
                    id(node),
                    public_key([node * 10 + revision; 32]),
                    u64::from(revision),
                )
            })
            .collect();
        (Just(records.clone()), Just(records).prop_shuffle())
    })
}

/// Records of nodes 1 to 4, at revisions 1 to 3, with keys from five seeds, so that
/// some sets conflict or give one key to two nodes, in some order and in another.
fn any_record_set_in_two_orders() -> impl Strategy<Value = (Vec<MemberRecord>, Vec<MemberRecord>)> {
    prop::collection::vec((1u8..=4, 1u64..=3, 1u8..=5), 0..8).prop_flat_map(|picks| {
        let records: Vec<MemberRecord> = picks
            .into_iter()
            .map(|(node, revision, seed)| signed_record(id(node), public_key([seed; 32]), revision))
            .collect();
        (Just(records.clone()), Just(records).prop_shuffle())
    })
}

proptest! {
    #[test]
    fn a_valid_record_set_in_any_order_is_the_same_membership(
        (records, shuffled) in a_valid_record_set_in_two_orders()
    ) {
        let held = outcome(&records);
        prop_assert!(held.is_ok(), "{held:?}");
        prop_assert_eq!(held, outcome(&shuffled));
    }

    #[test]
    fn the_order_of_the_records_never_changes_the_membership_or_the_error(
        (records, shuffled) in any_record_set_in_two_orders()
    ) {
        prop_assert_eq!(outcome(&records), outcome(&shuffled));
    }
}

#[test]
fn one_key_held_under_two_nodes_is_refused() {
    let issuer = Issuer::from_seed(ISSUER_SEED);
    let twice = issuer.issue(MESH, id(7), public_key([1; 32]), 1).unwrap();
    let err = Membership::new(issuer.public_key(), MESH, [record(1).unwrap(), twice]).unwrap_err();
    assert_eq!(
        err,
        MembershipError::KeyOfTwoNodes {
            first: id(1),
            second: id(7)
        }
    );
    assert!(err.to_string().contains("nodes 1 and 7"));
}

#[test]
fn a_key_a_higher_revision_took_from_a_node_may_be_another_nodes() {
    let issuer = Issuer::from_seed(ISSUER_SEED);
    let moved = issuer.issue(MESH, id(1), public_key([5; 32]), 2).unwrap();
    let taken = issuer.issue(MESH, id(2), public_key([1; 32]), 1).unwrap();
    let members = Membership::new(
        issuer.public_key(),
        MESH,
        [record(1).unwrap(), moved, taken],
    )
    .unwrap();
    assert_eq!(members.node_of(&public_key([1; 32])), Some(id(2)));
    assert_eq!(members.node_of(&public_key([5; 32])), Some(id(1)));
}

#[test]
fn an_issuer_signs_only_a_usable_key() {
    let issuer = Issuer::from_seed(ISSUER_SEED);
    let mut identity_point = [0u8; 32];
    identity_point[0] = 1;
    assert_eq!(
        issuer
            .issue(MESH, id(1), identity_point, 1)
            .unwrap_err()
            .key(),
        identity_point
    );
    assert!(issuer.issue(MESH, id(1), public_key([1; 32]), 1).is_ok());
}

#[test]
fn an_issuer_that_is_not_a_usable_key_is_refused() {
    let err = Membership::new([0; 32], MESH, []).unwrap_err();
    assert!(matches!(err, MembershipError::InvalidIssuer(_)));
}

#[test]
fn a_signature_of_one_mesh_is_refused_in_another() -> TestResult<()> {
    let issuer = Issuer::from_seed(ISSUER_SEED);
    let other_mesh = MeshId::from_bytes([0x4e; 16]);
    let there = Membership::new(
        issuer.public_key(),
        other_mesh,
        [issuer.issue(other_mesh, id(1), public_key([1; 32]), 1)?],
    )?;
    let here = members(&[1]).unwrap();
    let signer = NodeKey::new([1; 32], &there)?;
    let lsa = signer
        .sign_lsa(
            1,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            1_000,
        )
        .into_lsa();
    let publish = signer
        .sign_publish(1, Topic::new(b"t".to_vec())?, Payload::default(), 8)
        .into_publish();
    let announce = signer.sign_announce(1, AddrList::default()).into_announce();
    assert!(there.verify(lsa.clone()).is_ok());
    assert_eq!(
        here.verify(lsa).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    assert_eq!(
        here.verify_publish(publish).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    assert_eq!(
        here.verify_announce(announce).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    Ok(())
}

#[test]
fn signed_lsa_verifies_after_a_wire_round_trip() {
    let neighbor = id(2);
    let (key, trusted, lsa) = signed(1, 7, &[neighbor]).unwrap();
    let Frame::Lsa(received) = Frame::decode(&Frame::Lsa(lsa).encode()).unwrap() else {
        unreachable!()
    };
    let verified = trusted.verify(received).unwrap();
    assert_eq!(verified.body().origin, key.node_id());
    assert_eq!(verified.body().seq, 7);
    let statement = verified.body().attachments.get(AttachmentId::ONLY);
    let links: Vec<_> = statement.unwrap().links().collect();
    assert_eq!(
        links,
        [StatedLink {
            peer: neighbor,
            peer_attachment: AttachmentId::ONLY,
            cost: Cost::DEFAULT,
        }]
    );
}

#[test]
fn changing_the_lifetime_keeps_the_signature_valid() {
    let (_, trusted, mut lsa) = signed(1, 1, &[]).unwrap();
    lsa.lifetime_ms = 1;
    assert!(trusted.verify(lsa).is_ok());
}

#[test]
fn changed_seq_is_rejected() {
    let (_, trusted, mut lsa) = signed(1, 1, &[]).unwrap();
    lsa.body.seq = 2;
    assert_eq!(
        trusted.verify(lsa).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
}

#[test]
fn changed_run_is_rejected() {
    let (_, trusted, mut lsa) = signed(1, 1, &[]).unwrap();
    assert_eq!(lsa.body.run, 7);
    lsa.body.run = 8;
    assert_eq!(
        trusted.verify(lsa).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
}

#[test]
fn changed_neighbors_are_rejected() {
    let extra = id(3);
    let (_, trusted, mut lsa) = signed(1, 1, &[]).unwrap();
    lsa.body.attachments = linked_to([extra]).unwrap();
    assert_eq!(
        trusted.verify(lsa).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
}

#[test]
fn lsa_claiming_another_trusted_origin_is_rejected() {
    let trusted = members(&[1, 9]).unwrap();
    let mallory = NodeKey::new([9; 32], &trusted).unwrap();
    let alice = NodeKey::new([1; 32], &trusted).unwrap();
    let mut forged = mallory
        .sign_lsa(
            1,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            1_000,
        )
        .into_lsa();
    forged.body.origin = alice.node_id();
    let err = trusted.verify(forged).unwrap_err();
    assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    assert_eq!(err.origin(), alice.node_id());
}

#[test]
fn untrusted_origin_is_rejected_even_with_a_valid_signature() {
    let (_, _, lsa) = signed(1, 1, &[]).unwrap();
    let other = members(&[2]).unwrap();
    assert_eq!(
        other.verify(lsa).unwrap_err().kind(),
        VerifyErrorKind::UntrustedOrigin
    );
}

#[test]
fn malleated_signature_is_rejected() {
    let group_order_le: [u8; 32] =
        hex32("edd3f55c1a631258d69cf7a2def9de1400000000000000000000000000000010").unwrap();
    let (_, trusted, mut lsa) = signed(1, 1, &[]).unwrap();
    let mut sig = *lsa.signature.as_bytes();
    let mut carry = 0u16;
    for (s, l) in sig[32..].iter_mut().zip(group_order_le) {
        let sum = u16::from(*s) + u16::from(l) + carry;
        *s = u8::try_from(sum & 0xff).unwrap();
        carry = sum >> 8;
    }
    assert_eq!(carry, 0);
    lsa.signature = messaging_wire::Signature::from_bytes(sig);
    assert_eq!(
        trusted.verify(lsa).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
}

#[test]
fn weak_and_invalid_keys_cannot_be_members() {
    let identity_point = {
        let mut b = [0u8; 32];
        b[0] = 1;
        b
    };
    let not_on_curve =
        hex32("0200000000000000000000000000000000000000000000000000000000000000").unwrap();
    for key in [identity_point, not_on_curve] {
        let err = Membership::new(
            Issuer::from_seed(ISSUER_SEED).public_key(),
            MESH,
            [signed_record(id(4), key, 2)],
        )
        .unwrap_err();
        assert_eq!(
            err,
            MembershipError::InvalidKey {
                node: id(4),
                revision: 2
            }
        );
        assert!(matches!(
            Membership::new(key, MESH, []).unwrap_err(),
            MembershipError::InvalidIssuer(_)
        ));
    }
}

#[test]
fn debug_output_does_not_contain_the_secret() {
    let seed = hex32("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60").unwrap();
    let issuer = Issuer::from_seed(ISSUER_SEED);
    let record = issuer.issue(MESH, id(5), public_key(seed), 1).unwrap();
    let members = Membership::new(issuer.public_key(), MESH, [record]).unwrap();
    let printed = format!("{:?}", NodeKey::new(seed, &members).unwrap());
    assert!(!printed.contains("9d61b1"));
    assert!(printed.contains("NodeId(5)"));
    assert!(!format!("{:?}", Issuer::from_seed(seed)).contains("9d61b1"));
}

proptest! {
    #[test]
    fn any_bit_flip_in_signed_bytes_or_signature_is_rejected(
        seq in any::<u64>(),
        bit in 0usize..(8 * (2 + 8 + 8 + 64)),
    ) {
        let (_, trusted, mut lsa) = signed(1, seq, &[]).unwrap();
        let (field, index) = (bit / 8, bit % 8);
        if field < 2 {
            let mut origin = lsa.body.origin.to_be_bytes();
            origin[field] ^= 1 << index;
            lsa.body.origin = NodeId::from_be_bytes(origin);
        } else if field < 10 {
            lsa.body.seq ^= 1 << (8 * (field - 2) + index);
        } else if field < 18 {
            lsa.body.run ^= 1 << (8 * (field - 10) + index);
        } else {
            let mut sig = *lsa.signature.as_bytes();
            sig[field - 18] ^= 1 << index;
            lsa.signature = messaging_wire::Signature::from_bytes(sig);
        }
        prop_assert!(trusted.verify(lsa).is_err());
    }
}

#[test]
fn every_member_of_a_membership_of_several_verifies() {
    let trusted = members(&[1, 2, 3]).unwrap();
    let keys: Vec<NodeKey> = (1..=3)
        .map(|s| NodeKey::new([s; 32], &trusted).unwrap())
        .collect();
    assert_eq!(trusted.ids().count(), 3);
    for key in &keys {
        let lsa = key
            .sign_lsa(
                1,
                0,
                AttachmentTable::default(),
                Subscriptions::default(),
                1_000,
            )
            .into_lsa();
        assert!(trusted.verify(lsa).is_ok(), "{:?} rejected", key.node_id());
    }
}

#[test]
fn signature_with_small_order_r_is_rejected() {
    use curve25519_dalek::scalar::{Scalar, clamp_integer};
    use sha2::{Digest, Sha512};

    let seed = [1u8; 32];
    let key = key(1).unwrap();
    let trusted = members(&[1]).unwrap();
    let mut lsa = key
        .sign_lsa(
            5,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            1_000,
        )
        .into_lsa();

    let expanded = Sha512::digest(seed);
    let a = Scalar::from_bytes_mod_order(clamp_integer(expanded[..32].try_into().unwrap()));
    let mut identity_r = [0u8; 32];
    identity_r[0] = 1;
    let mut h = Sha512::new();
    h.update(identity_r);
    h.update(key.public_key());
    h.update(lsa.body.signing_bytes(&MESH));
    let k = Scalar::from_bytes_mod_order_wide(&h.finalize().into());

    let mut sig = [0u8; 64];
    sig[..32].copy_from_slice(&identity_r);
    sig[32..].copy_from_slice((k * a).as_bytes());
    lsa.signature = messaging_wire::Signature::from_bytes(sig);
    assert_eq!(
        trusted.verify(lsa).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
}

#[test]
fn non_canonical_key_encoding_cannot_be_a_member() {
    let mut p_plus_3 = [0xffu8; 32];
    p_plus_3[0] = 0xf0;
    p_plus_3[31] = 0x7f;
    assert!(
        Membership::new(
            Issuer::from_seed(ISSUER_SEED).public_key(),
            MESH,
            [signed_record(id(1), p_plus_3, 1)],
        )
        .is_err()
    );
}

#[test]
fn key_with_a_torsion_component_cannot_be_a_member() {
    use curve25519_dalek::constants::EIGHT_TORSION;
    use curve25519_dalek::edwards::CompressedEdwardsY;

    let honest = public_key([1; 32]);
    let point = CompressedEdwardsY(honest).decompress().unwrap();
    let mixed = (point + EIGHT_TORSION[1]).compress().to_bytes();
    let issuer = Issuer::from_seed(ISSUER_SEED).public_key();
    assert!(Membership::new(issuer, MESH, [signed_record(id(1), honest, 1)]).is_ok());
    assert!(Membership::new(issuer, MESH, [signed_record(id(1), mixed, 1)]).is_err());
}

fn announced(seed: u8, seq: u64, addrs: &[&[u8]]) -> TestResult<(Membership, Announce)> {
    let key = key(seed)?;
    let trusted = members(&[seed])?;
    let addrs = AddrList::new(addrs.iter().map(|a| a.to_vec()))?;
    Ok((trusted, key.sign_announce(seq, addrs).into_announce()))
}

#[test]
fn signed_announce_verifies_after_a_wire_round_trip() -> TestResult<()> {
    let (trusted, announce) = announced(1, 7, &[b"a", b"bb"])?;
    let decoded = Announce::decode(&announce.encode())?;
    assert_eq!(trusted.verify_announce(decoded)?.as_announce(), &announce);
    Ok(())
}

#[test]
fn announce_with_changed_addresses_or_seq_is_rejected() -> TestResult<()> {
    let (trusted, announce) = announced(1, 7, &[b"real"])?;
    let mut moved = announce.clone();
    moved.body.addrs = AddrList::new([b"attacker".to_vec()])?;
    assert_eq!(
        trusted.verify_announce(moved).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    let mut bumped = announce;
    bumped.body.seq = 8;
    assert_eq!(
        trusted.verify_announce(bumped).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    Ok(())
}

#[test]
fn announce_from_an_untrusted_key_is_rejected() -> TestResult<()> {
    let (_, announce) = announced(1, 7, &[])?;
    let other = members(&[2]).unwrap();
    assert_eq!(
        other.verify_announce(announce).unwrap_err().kind(),
        VerifyErrorKind::UntrustedOrigin
    );
    Ok(())
}

#[test]
fn an_lsa_signature_is_not_valid_for_an_announce_with_the_same_bytes() -> TestResult<()> {
    let key = key(1)?;
    let trusted = members(&[1])?;
    let lsa = key
        .sign_lsa(
            7,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            1_000,
        )
        .into_lsa();
    let forged = Announce {
        body: AnnounceBody {
            origin: key.node_id(),
            seq: 7,
            addrs: AddrList::default(),
        },
        signature: lsa.signature,
    };
    assert_eq!(
        trusted.verify_announce(forged).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    Ok(())
}

fn published(seed: u8, seq: u64, payload: &[u8]) -> TestResult<(Membership, Publish)> {
    let key = key(seed)?;
    let trusted = members(&[seed])?;
    let payload = Payload::new(payload.to_vec())?;
    let publish = key.sign_publish(seq, Topic::new(b"three".to_vec())?, payload, 8);
    Ok((trusted, publish.into_publish()))
}

#[test]
fn signed_publish_verifies_after_a_wire_round_trip() -> TestResult<()> {
    let (trusted, publish) = published(1, 7, b"state")?;
    let Frame::Publish(decoded) = Frame::decode(&Frame::Publish(publish.clone()).encode())? else {
        return Err("not a publish".into());
    };
    assert_eq!(trusted.verify_publish(decoded)?.into_publish(), publish);
    Ok(())
}

#[test]
fn changing_the_publish_ttl_keeps_the_signature_valid() -> TestResult<()> {
    let (trusted, mut publish) = published(1, 7, b"state")?;
    publish.ttl = 0;
    assert_eq!(trusted.verify_publish(publish)?.ttl(), 0);
    Ok(())
}

#[test]
fn publish_with_changed_seq_topic_or_payload_is_rejected() -> TestResult<()> {
    let (trusted, publish) = published(1, 7, b"state")?;
    let mut bumped = publish.clone();
    bumped.body.seq = u64::MAX / 2;
    let mut moved = publish.clone();
    moved.body.topic = Topic::new(b"four".to_vec())?;
    let mut rewritten = publish;
    rewritten.body.payload = Payload::new(b"other".to_vec())?;
    for forged in [bumped, moved, rewritten] {
        assert_eq!(
            trusted.verify_publish(forged).unwrap_err().kind(),
            VerifyErrorKind::BadSignature
        );
    }
    Ok(())
}

#[test]
fn publish_claiming_another_trusted_origin_is_rejected() -> TestResult<()> {
    let (_, mut publish) = published(1, 7, b"state")?;
    let victim = id(2);
    let trusted = members(&[1, 2]).unwrap();
    publish.body.origin = victim;
    assert_eq!(
        trusted.verify_publish(publish).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    Ok(())
}

#[test]
fn publish_from_an_untrusted_key_is_rejected() -> TestResult<()> {
    let (_, publish) = published(1, 7, b"")?;
    let other = members(&[2]).unwrap();
    assert_eq!(
        other.verify_publish(publish).unwrap_err().kind(),
        VerifyErrorKind::UntrustedOrigin
    );
    Ok(())
}

#[test]
fn an_lsa_signature_is_not_valid_for_a_publish() -> TestResult<()> {
    let key = key(1).unwrap();
    let trusted = members(&[1]).unwrap();
    let lsa = key
        .sign_lsa(
            7,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            1_000,
        )
        .into_lsa();
    let forged = Publish {
        ttl: 8,
        body: PublishBody {
            origin: key.node_id(),
            seq: 7,
            topic: Topic::new(b"zero".to_vec())?,
            payload: Payload::default(),
        },
        signature: lsa.signature,
    };
    assert_eq!(
        trusted.verify_publish(forged).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    Ok(())
}

#[test]
fn lsa_with_changed_subscriptions_is_rejected() -> TestResult<()> {
    let key = key(1).unwrap();
    let trusted = members(&[1]).unwrap();
    let subs = Subscriptions::new([Pattern::prefix(b"drone".to_vec())?])?;
    let mut lsa = key
        .sign_lsa(3, 0, AttachmentTable::default(), subs, 1_000)
        .into_lsa();
    assert!(trusted.verify(lsa.clone()).is_ok());
    lsa.body.subscriptions = Subscriptions::new([Pattern::prefix(Vec::new())?])?;
    assert_eq!(
        trusted.verify(lsa).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    Ok(())
}

#[test]
fn a_remembered_signature_does_not_vouch_for_other_bytes_another_origin_or_another_kind()
-> TestResult<()> {
    let trusted = members(&[1, 2]).unwrap().remembering_valid_signatures();
    let key = NodeKey::new([1; 32], &trusted)?;
    let other = NodeKey::new([2; 32], &trusted)?;
    let clone = trusted.clone();
    let lsa = key
        .sign_lsa(
            7,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            1_000,
        )
        .into_lsa();
    assert!(trusted.verify(lsa.clone()).is_ok());
    assert!(clone.verify(lsa.clone()).is_ok());

    let mut changed = lsa.clone();
    changed.body.seq = 8;
    assert_eq!(
        clone.verify(changed).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    let mut reattributed = lsa.clone();
    reattributed.body.origin = other.node_id();
    assert_eq!(
        clone.verify(reattributed).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    let as_publish = Publish {
        ttl: 8,
        body: PublishBody {
            origin: key.node_id(),
            seq: 7,
            topic: Topic::new(b"zero".to_vec())?,
            payload: Payload::default(),
        },
        signature: lsa.signature,
    };
    assert_eq!(
        clone.verify_publish(as_publish).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
    assert!(clone.verify(lsa).is_ok());
    Ok(())
}

#[test]
fn a_signature_that_failed_is_not_remembered_as_valid() -> TestResult<()> {
    let key = key(1)?;
    let trusted = members(&[1])?.remembering_valid_signatures();
    let mut lsa = key
        .sign_lsa(
            7,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            1_000,
        )
        .into_lsa();
    lsa.body.seq = 8;
    for _ in 0..2 {
        assert_eq!(
            trusted.clone().verify(lsa.clone()).unwrap_err().kind(),
            VerifyErrorKind::BadSignature
        );
    }
    Ok(())
}

proptest! {
    #[test]
    fn remembering_never_changes_an_answer(
        seqs in proptest::collection::vec((0u64..6, 0u64..6, any::<bool>()), 1..40),
    ) {
        let key = key(1).unwrap();
        let plain = members(&[1]).unwrap();
        let remembering = plain.clone().remembering_valid_signatures();
        for (signed_seq, claimed_seq, through_a_clone) in seqs {
            let mut lsa = key
                .sign_lsa(signed_seq, 0, AttachmentTable::default(), Subscriptions::default(), 1_000)
                .into_lsa();
            lsa.body.seq = claimed_seq;
            let expected = plain.verify(lsa.clone()).map_err(|e| e.kind());
            let got = if through_a_clone {
                remembering.clone().verify(lsa)
            } else {
                remembering.verify(lsa)
            };
            prop_assert_eq!(got.map_err(|e| e.kind()), expected);
        }
    }
}

#[test]
fn the_far_end_and_the_cost_of_a_link_are_part_of_the_signed_statement() {
    let (_, trusted, lsa) = signed(1, 1, &[id(2)]).unwrap();
    let there = (id(2), AttachmentId::ONLY);
    let elsewhere = (id(2), AttachmentId::from_raw(1));
    for (end, cost) in [(there, Cost::new(50).unwrap()), (elsewhere, Cost::DEFAULT)] {
        let mut forged = lsa.clone();
        forged.body.attachments = stating(AttachmentStatement {
            links: [(end, cost)].into(),
            ..AttachmentStatement::default()
        })
        .unwrap();
        assert_eq!(
            trusted.verify(forged).unwrap_err().kind(),
            VerifyErrorKind::BadSignature
        );
    }
}

#[test]
fn the_number_and_the_addresses_of_an_attachment_are_part_of_the_signed_statement() {
    let (_, trusted, lsa) = signed(1, 1, &[id(2)]).unwrap();
    let statement = lsa.body.attachments.get(AttachmentId::ONLY).unwrap();
    let elsewhere = AttachmentStatement {
        addrs: AddrList::new([b"elsewhere".to_vec()]).unwrap(),
        ..statement.clone()
    };
    for (number, statement) in [
        (AttachmentId::ONLY, elsewhere),
        (AttachmentId::from_raw(1), statement.clone()),
    ] {
        let mut forged = lsa.clone();
        forged.body.attachments = AttachmentTable::new([(number, statement)].into()).unwrap();
        assert_eq!(
            trusted.verify(forged).unwrap_err().kind(),
            VerifyErrorKind::BadSignature
        );
    }
}
