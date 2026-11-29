use messaging_identity::{NodeKey, TrustedKeys, VerifyErrorKind};
use messaging_wire::{
    AddrList, Announce, AnnounceBody, Frame, Lsa, NeighborList, NodeId, Pattern, Payload, Publish,
    PublishBody, Subscriptions, Topic,
};
use proptest::prelude::*;

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

fn hex32(s: &str) -> TestResult<[u8; 32]> {
    let mut out = [0u8; 32];
    for (i, b) in out.iter_mut().enumerate() {
        let pair = s.get(2 * i..2 * i + 2).ok_or("hex too short")?;
        *b = u8::from_str_radix(pair, 16)?;
    }
    Ok(out)
}

fn signed(seed: u8, seq: u64, neighbors: &[NodeId]) -> TestResult<(NodeKey, TrustedKeys, Lsa)> {
    let key = NodeKey::from_seed([seed; 32]);
    let trusted = TrustedKeys::new([key.node_id()])?;
    let lsa = key
        .sign_lsa(
            seq,
            7,
            NeighborList::new(neighbors.iter().copied())?,
            Subscriptions::default(),
            30_000,
        )
        .into_lsa();
    Ok((key, trusted, lsa))
}

#[test]
fn node_id_matches_rfc8032_test_vector_1() {
    let key = NodeKey::from_seed(
        hex32("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60").unwrap(),
    );
    assert_eq!(
        key.node_id(),
        NodeId::from_bytes(
            hex32("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a").unwrap()
        )
    );
}

#[test]
fn signed_lsa_verifies_after_a_wire_round_trip() {
    let neighbor = NodeKey::from_seed([2; 32]).node_id();
    let (key, trusted, lsa) = signed(1, 7, &[neighbor]).unwrap();
    let Frame::Lsa(received) = Frame::decode(&Frame::Lsa(lsa).encode()).unwrap() else {
        unreachable!()
    };
    let verified = trusted.verify(received).unwrap();
    assert_eq!(verified.body().origin, key.node_id());
    assert_eq!(verified.body().seq, 7);
    assert!(verified.body().neighbors.contains(&neighbor));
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
    let extra = NodeKey::from_seed([3; 32]).node_id();
    let (_, trusted, mut lsa) = signed(1, 1, &[]).unwrap();
    lsa.body.neighbors = NeighborList::new([extra]).unwrap();
    assert_eq!(
        trusted.verify(lsa).unwrap_err().kind(),
        VerifyErrorKind::BadSignature
    );
}

#[test]
fn lsa_claiming_another_trusted_origin_is_rejected() {
    let mallory = NodeKey::from_seed([9; 32]);
    let (alice, _, _) = signed(1, 1, &[]).unwrap();
    let trusted = TrustedKeys::new([alice.node_id(), mallory.node_id()]).unwrap();
    let mut forged = mallory
        .sign_lsa(
            1,
            0,
            NeighborList::default(),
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
    let other = TrustedKeys::new([NodeKey::from_seed([2; 32]).node_id()]).unwrap();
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
fn weak_and_invalid_keys_cannot_be_trusted() {
    let identity_point = {
        let mut b = [0u8; 32];
        b[0] = 1;
        NodeId::from_bytes(b)
    };
    assert!(TrustedKeys::new([identity_point]).is_err());
    let not_on_curve = NodeId::from_bytes(
        hex32("0200000000000000000000000000000000000000000000000000000000000000").unwrap(),
    );
    assert!(TrustedKeys::new([not_on_curve]).is_err());
}

#[test]
fn debug_output_does_not_contain_the_secret() {
    let seed = hex32("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60").unwrap();
    let printed = format!("{:?}", NodeKey::from_seed(seed));
    assert!(!printed.contains("9d61b1"));
    assert!(printed.contains("d75a98"));
}

proptest! {
    #[test]
    fn any_bit_flip_in_signed_bytes_or_signature_is_rejected(
        seq in any::<u64>(),
        bit in 0usize..(8 * (32 + 8 + 8 + 64)),
    ) {
        let (_, trusted, mut lsa) = signed(1, seq, &[]).unwrap();
        let (field, index) = (bit / 8, bit % 8);
        if field < 32 {
            let mut origin = *lsa.body.origin.as_bytes();
            origin[field] ^= 1 << index;
            lsa.body.origin = NodeId::from_bytes(origin);
        } else if field < 40 {
            lsa.body.seq ^= 1 << (8 * (field - 32) + index);
        } else if field < 48 {
            lsa.body.run ^= 1 << (8 * (field - 40) + index);
        } else {
            let mut sig = *lsa.signature.as_bytes();
            sig[field - 48] ^= 1 << index;
            lsa.signature = messaging_wire::Signature::from_bytes(sig);
        }
        prop_assert!(trusted.verify(lsa).is_err());
    }
}

#[test]
fn every_key_in_a_multi_key_trust_list_verifies() {
    let keys: Vec<NodeKey> = (1..=3).map(|s| NodeKey::from_seed([s; 32])).collect();
    let trusted = TrustedKeys::new(keys.iter().map(NodeKey::node_id)).unwrap();
    assert_eq!(trusted.ids().count(), 3);
    for key in &keys {
        let lsa = key
            .sign_lsa(
                1,
                0,
                NeighborList::default(),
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
    let key = NodeKey::from_seed(seed);
    let trusted = TrustedKeys::new([key.node_id()]).unwrap();
    let mut lsa = key
        .sign_lsa(
            5,
            0,
            NeighborList::default(),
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
    h.update(key.node_id().as_bytes());
    h.update(lsa.body.signing_bytes());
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
fn non_canonical_key_encoding_cannot_be_trusted() {
    let mut p_plus_3 = [0xffu8; 32];
    p_plus_3[0] = 0xf0;
    p_plus_3[31] = 0x7f;
    assert!(TrustedKeys::new([NodeId::from_bytes(p_plus_3)]).is_err());
}

#[test]
fn key_with_a_torsion_component_cannot_be_trusted() {
    use curve25519_dalek::constants::EIGHT_TORSION;
    use curve25519_dalek::edwards::CompressedEdwardsY;

    let honest = NodeKey::from_seed([1; 32]).node_id();
    let point = CompressedEdwardsY(*honest.as_bytes()).decompress().unwrap();
    let mixed = NodeId::from_bytes((point + EIGHT_TORSION[1]).compress().to_bytes());
    assert!(TrustedKeys::new([honest]).is_ok());
    assert!(TrustedKeys::new([mixed]).is_err());
}

fn announced(seed: u8, seq: u64, addrs: &[&[u8]]) -> TestResult<(TrustedKeys, Announce)> {
    let key = NodeKey::from_seed([seed; 32]);
    let trusted = TrustedKeys::new([key.node_id()])?;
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
    let other = TrustedKeys::new([NodeKey::from_seed([2; 32]).node_id()])?;
    assert_eq!(
        other.verify_announce(announce).unwrap_err().kind(),
        VerifyErrorKind::UntrustedOrigin
    );
    Ok(())
}

#[test]
fn an_lsa_signature_is_not_valid_for_an_announce_with_the_same_bytes() -> TestResult<()> {
    let key = NodeKey::from_seed([1; 32]);
    let trusted = TrustedKeys::new([key.node_id()])?;
    let lsa = key
        .sign_lsa(
            7,
            0,
            NeighborList::default(),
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

fn published(seed: u8, seq: u64, payload: &[u8]) -> TestResult<(TrustedKeys, Publish)> {
    let key = NodeKey::from_seed([seed; 32]);
    let trusted = TrustedKeys::new([key.node_id()])?;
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
    assert_eq!(trusted.verify_publish(decoded)?.as_publish(), &publish);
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
    let victim = NodeKey::from_seed([2; 32]).node_id();
    let trusted = TrustedKeys::new([NodeKey::from_seed([1; 32]).node_id(), victim])?;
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
    let other = TrustedKeys::new([NodeKey::from_seed([2; 32]).node_id()])?;
    assert_eq!(
        other.verify_publish(publish).unwrap_err().kind(),
        VerifyErrorKind::UntrustedOrigin
    );
    Ok(())
}

#[test]
fn an_lsa_signature_is_not_valid_for_a_publish() -> TestResult<()> {
    let key = NodeKey::from_seed([1; 32]);
    let trusted = TrustedKeys::new([key.node_id()])?;
    let lsa = key
        .sign_lsa(
            7,
            0,
            NeighborList::default(),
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
    let key = NodeKey::from_seed([1; 32]);
    let trusted = TrustedKeys::new([key.node_id()])?;
    let subs = Subscriptions::new([Pattern::prefix(b"drone".to_vec())?])?;
    let mut lsa = key
        .sign_lsa(3, 0, NeighborList::default(), subs, 1_000)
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
    let key = NodeKey::from_seed([1; 32]);
    let other = NodeKey::from_seed([2; 32]);
    let trusted =
        TrustedKeys::new([key.node_id(), other.node_id()])?.remembering_valid_signatures();
    let clone = trusted.clone();
    let lsa = key
        .sign_lsa(
            7,
            0,
            NeighborList::default(),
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
    let key = NodeKey::from_seed([1; 32]);
    let trusted = TrustedKeys::new([key.node_id()])?.remembering_valid_signatures();
    let mut lsa = key
        .sign_lsa(
            7,
            0,
            NeighborList::default(),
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
        let key = NodeKey::from_seed([1; 32]);
        let plain = TrustedKeys::new([key.node_id()]).unwrap();
        let remembering = plain.clone().remembering_valid_signatures();
        for (signed_seq, claimed_seq, through_a_clone) in seqs {
            let mut lsa = key
                .sign_lsa(signed_seq, 0, NeighborList::default(), Subscriptions::default(), 1_000)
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
