use messaging_identity::{Issuer, Membership, public_key};
use messaging_link_tls::{peer_key, tls_configs};
use messaging_wire::{MeshId, NodeId};
use rustls::pki_types::CertificateDer;

#[test]
fn tls_configs_offer_the_given_application_protocol() -> Result<(), Box<dyn std::error::Error>> {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let me = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
    let members = Membership::new(issuer.public_key(), mesh, [me])?;
    let configs = tls_configs([1; 32], &members, b"mesh/1")?;
    assert_eq!(configs.client.alpn_protocols, [b"mesh/1".to_vec()]);
    Ok(())
}

#[test]
fn a_certificate_that_is_no_ed25519_raw_public_key_has_no_peer_key() {
    assert!(peer_key(&CertificateDer::from(vec![0u8; 3])).is_none());
}
