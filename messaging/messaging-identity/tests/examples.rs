use messaging_identity::{
    Issuer, Membership, MembershipError, NodeKey, VerifyErrorKind, public_key,
};
use messaging_wire::{AddrList, AttachmentTable, MeshId, NodeId, Payload, Subscriptions, Topic};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn node_one_member() -> Result<Membership, Box<dyn std::error::Error>> {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
    Ok(Membership::new(issuer.public_key(), mesh, [record])?)
}

#[test]
fn an_lsa_signed_by_a_member_verifies_with_its_origin() -> TestResult {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
    let members = Membership::new(issuer.public_key(), mesh, [record])?;
    let alice = NodeKey::new([1; 32], &members)?;

    let lsa = alice
        .sign_lsa(
            1,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            60_000,
        )
        .into_lsa();
    let verified = members.verify(lsa)?;
    assert_eq!(verified.body().origin, NodeId::from_raw(1));
    Ok(())
}

#[test]
fn issuing_a_record_for_the_all_zero_key_fails_naming_the_key() {
    let issuer = Issuer::from_seed([9; 32]);
    let err = issuer
        .issue(MeshId::from_bytes([1; 16]), NodeId::from_raw(1), [0; 32], 1)
        .unwrap_err();
    assert_eq!(err.key(), [0; 32]);
}

#[test]
fn a_key_no_record_holds_is_not_a_member_and_the_error_names_its_public_key() -> TestResult {
    let issuer = Issuer::from_seed([9; 32]);
    let members = Membership::new(issuer.public_key(), MeshId::from_bytes([1; 16]), [])?;
    let err = NodeKey::new([1; 32], &members).unwrap_err();
    assert_eq!(err.public_key(), public_key([1; 32]));
    Ok(())
}

#[test]
fn the_public_key_is_a_function_of_the_seed() {
    let key = public_key([1; 32]);
    assert_eq!(key, public_key([1; 32]));
    assert_ne!(key, public_key([2; 32]));
}

#[test]
fn a_node_key_takes_its_number_from_its_record_and_its_debug_output_hides_the_secret() -> TestResult
{
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let record = issuer.issue(mesh, NodeId::from_raw(4), public_key([7; 32]), 1)?;
    let members = Membership::new(issuer.public_key(), mesh, [record])?;
    let key = NodeKey::new([7; 32], &members)?;
    assert_eq!(key.node_id(), NodeId::from_raw(4));
    assert!(!format!("{key:?}").contains("0707"));
    Ok(())
}

#[test]
fn a_signed_lsa_has_this_node_as_origin_and_the_given_seq_and_run() -> TestResult {
    let members = node_one_member()?;
    let key = NodeKey::new([1; 32], &members)?;
    let lsa = key.sign_lsa(
        3,
        42,
        AttachmentTable::default(),
        Subscriptions::default(),
        1_000,
    );
    assert_eq!(lsa.body().origin, key.node_id());
    assert_eq!(lsa.body().seq, 3);
    assert_eq!(lsa.body().run, 42);
    Ok(())
}

#[test]
fn a_signed_announcement_has_this_node_as_origin() -> TestResult {
    let members = node_one_member()?;
    let key = NodeKey::new([1; 32], &members)?;
    let announce = key.sign_announce(5, AddrList::new([b"here".to_vec()])?);
    assert_eq!(announce.body().origin, key.node_id());
    Ok(())
}

#[test]
fn a_signed_publish_has_this_node_as_origin_and_the_given_ttl() -> TestResult {
    let members = node_one_member()?;
    let key = NodeKey::new([1; 32], &members)?;
    let publish = key.sign_publish(
        4,
        Topic::new(b"t".to_vec())?,
        Payload::new(b"hi".to_vec())?,
        8,
    );
    assert_eq!(publish.body().origin, key.node_id());
    assert_eq!(publish.ttl(), 8);
    Ok(())
}

#[test]
fn a_record_an_issuer_issues_admits_its_node_to_the_membership() -> TestResult {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let record = issuer.issue(mesh, NodeId::from_raw(3), public_key([3; 32]), 1)?;
    assert_eq!(record.node, NodeId::from_raw(3));
    let members = Membership::new(issuer.public_key(), mesh, [record])?;
    assert!(members.contains(&NodeId::from_raw(3)));
    Ok(())
}

#[test]
fn a_membership_maps_the_numbers_of_its_members_to_their_keys_and_back() -> TestResult {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let a = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
    let members = Membership::new(issuer.public_key(), mesh, [a])?;
    assert!(members.contains(&NodeId::from_raw(1)));
    assert!(!members.contains(&NodeId::from_raw(2)));
    assert_eq!(
        members.key_of(NodeId::from_raw(1)),
        Some(public_key([1; 32]))
    );
    assert_eq!(
        members.node_of(&public_key([1; 32])),
        Some(NodeId::from_raw(1))
    );
    Ok(())
}

#[test]
fn a_record_issued_for_another_mesh_is_rejected_as_of_another_mesh() -> TestResult {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let elsewhere = issuer.issue(
        MeshId::from_bytes([2; 16]),
        NodeId::from_raw(1),
        public_key([1; 32]),
        1,
    )?;
    let err = Membership::new(issuer.public_key(), mesh, [elsewhere]).unwrap_err();
    assert!(
        matches!(err, MembershipError::OtherMesh { node, revision: 1, .. } if node == NodeId::from_raw(1))
    );
    Ok(())
}

#[test]
fn clones_remembering_valid_signatures_accept_a_valid_lsa_and_reject_a_forged_one() -> TestResult {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
    let members =
        Membership::new(issuer.public_key(), mesh, [record])?.remembering_valid_signatures();
    let other = members.clone();
    let key = NodeKey::new([1; 32], &members)?;
    let lsa = key
        .sign_lsa(
            1,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            1_000,
        )
        .into_lsa();
    assert!(members.verify(lsa.clone()).is_ok());
    assert!(other.verify(lsa.clone()).is_ok());
    let mut forged = lsa;
    forged.body.seq = 2;
    let err = other.verify(forged).unwrap_err();
    assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    Ok(())
}

#[test]
fn an_lsa_altered_after_signing_fails_verification_with_a_bad_signature() -> TestResult {
    let members = node_one_member()?;
    let key = NodeKey::new([1; 32], &members)?;
    let mut lsa = key
        .sign_lsa(
            1,
            0,
            AttachmentTable::default(),
            Subscriptions::default(),
            1_000,
        )
        .into_lsa();
    lsa.body.seq = 2;
    let err = members.verify(lsa).unwrap_err();
    assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    Ok(())
}

#[test]
fn an_announcement_altered_after_signing_fails_verification_with_a_bad_signature() -> TestResult {
    let members = node_one_member()?;
    let key = NodeKey::new([1; 32], &members)?;
    let mut announce = key.sign_announce(1, AddrList::default()).into_announce();
    announce.body.addrs = AddrList::new([b"elsewhere".to_vec()])?;
    let err = members.verify_announce(announce).unwrap_err();
    assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    Ok(())
}

#[test]
fn a_publish_altered_after_signing_fails_verification_with_a_bad_signature() -> TestResult {
    let members = node_one_member()?;
    let key = NodeKey::new([1; 32], &members)?;
    let mut publish = key
        .sign_publish(1, Topic::new(b"a".to_vec())?, Payload::default(), 8)
        .into_publish();
    publish.body.topic = Topic::new(b"b".to_vec())?;
    let err = members.verify_publish(publish).unwrap_err();
    assert_eq!(err.kind(), VerifyErrorKind::BadSignature);
    Ok(())
}

#[test]
fn a_verified_lsa_given_a_shorter_lifetime_reports_it() -> TestResult {
    let members = node_one_member()?;
    let lsa = NodeKey::new([1; 32], &members)?.sign_lsa(
        1,
        0,
        AttachmentTable::default(),
        Subscriptions::default(),
        1_000,
    );
    let shorter = lsa.with_lifetime_ms(400);
    assert_eq!(shorter.lifetime_ms(), 400);
    Ok(())
}

#[test]
fn a_verified_announcement_keeps_the_seq_it_was_signed_with() -> TestResult {
    let members = node_one_member()?;
    let announce = NodeKey::new([1; 32], &members)?.sign_announce(2, AddrList::default());
    assert_eq!(announce.body().seq, 2);
    Ok(())
}

#[test]
fn a_verified_publish_keeps_the_ttl_it_was_signed_with() -> TestResult {
    let members = node_one_member()?;
    let publish = NodeKey::new([1; 32], &members)?.sign_publish(
        1,
        Topic::new(b"t".to_vec())?,
        Payload::default(),
        8,
    );
    assert_eq!(publish.ttl(), 8);
    Ok(())
}
