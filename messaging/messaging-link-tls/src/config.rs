use std::collections::BTreeSet;
use std::sync::Arc;

use messaging_identity::{Membership, public_key};
use messaging_link::PeerKey;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, WebPkiSupportedAlgorithms};
use rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, SubjectPublicKeyInfoDer,
    UnixTime,
};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::sign::CertifiedKey;
use rustls::{
    DigitallySignedStruct, DistinguishedName, Error, SignatureScheme,
    client::AlwaysResolvesClientRawPublicKeys, server::AlwaysResolvesServerRawPublicKeys,
};

/// DER prefix of a PKCS#8 v1 `PrivateKeyInfo` holding an Ed25519 seed (RFC 8410 section 7):
/// SEQUENCE, version 0, `AlgorithmIdentifier` `id-Ed25519` (1.3.101.112), OCTET STRING of the
/// 32-byte seed. The seed follows the prefix.
const ED25519_PKCS8_PREFIX: [u8; 16] = [
    0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20,
];

/// DER prefix of a `SubjectPublicKeyInfo` holding an Ed25519 public key (RFC 8410 section 4):
/// SEQUENCE, `AlgorithmIdentifier` `id-Ed25519`, BIT STRING with no unused bits. The 32-byte
/// key follows the prefix.
const ED25519_SPKI_PREFIX: [u8; 12] = [
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];

fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn spki_of(key: &[u8; 32]) -> Vec<u8> {
    [ED25519_SPKI_PREFIX.as_slice(), key.as_slice()].concat()
}

fn key_of_spki(spki: &[u8]) -> Option<[u8; 32]> {
    let key = spki.strip_prefix(ED25519_SPKI_PREFIX.as_slice())?;
    key.try_into().ok()
}

fn certified_key(
    provider: &CryptoProvider,
    seed: &[u8; 32],
    public: &[u8; 32],
) -> Result<Arc<CertifiedKey>, Error> {
    let pkcs8 = [ED25519_PKCS8_PREFIX.as_slice(), seed.as_slice()].concat();
    let signing = provider
        .key_provider
        .load_private_key(PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pkcs8)))?;
    Ok(Arc::new(CertifiedKey::new(
        vec![CertificateDer::from(spki_of(public))],
        signing,
    )))
}

#[derive(Debug)]
struct TrustListVerifier {
    trusted: BTreeSet<[u8; 32]>,
    algorithms: WebPkiSupportedAlgorithms,
}

impl TrustListVerifier {
    fn new(trusted: BTreeSet<[u8; 32]>, provider: &CryptoProvider) -> Self {
        Self {
            trusted,
            algorithms: provider.signature_verification_algorithms,
        }
    }

    fn check(&self, end_entity: &CertificateDer<'_>) -> Result<(), Error> {
        match key_of_spki(end_entity.as_ref()) {
            Some(key) if self.trusted.contains(&key) => Ok(()),
            Some(_) => Err(Error::General(
                "no member record holds the peer's key".into(),
            )),
            None => Err(Error::General(
                "peer did not present an Ed25519 raw public key".into(),
            )),
        }
    }

    fn verify13(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls13_signature_with_raw_key(
            message,
            &SubjectPublicKeyInfoDer::from(cert.as_ref()),
            dss,
            &self.algorithms,
        )
    }
}

impl ServerCertVerifier for TrustListVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        self.check(end_entity)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(Error::General("only TLS 1.3 is offered".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.verify13(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

impl ClientCertVerifier for TrustListVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        self.check(end_entity)?;
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(Error::General("only TLS 1.3 is offered".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.verify13(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

/// The TLS 1.3 configurations a node uses on its links: both ends present the node's
/// Ed25519 key as a raw public key (RFC 7250) and accept a peer only if a member record
/// holds its key (docs/adr/0002, docs/adr/0009, docs/adr/0044).
#[derive(Debug)]
#[non_exhaustive]
pub struct TlsConfigs {
    /// For links this node dials.
    pub client: rustls::ClientConfig,
    /// For links this node accepts.
    pub server: rustls::ServerConfig,
}

/// Builds the client and server configurations for the node whose key derives from
/// `seed`, accepting the keys of `members` and speaking the application protocol `alpn`.
///
/// # Errors
///
/// Returns [`rustls::Error`] if the key cannot be loaded.
///
/// ```
/// use messaging_identity::{Issuer, Membership, public_key};
/// use messaging_wire::{MeshId, NodeId};
///
/// let issuer = Issuer::from_seed([9; 32]);
/// let mesh = MeshId::from_bytes([1; 16]);
/// let me = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
/// let members = Membership::new(issuer.public_key(), mesh, [me])?;
/// let configs = messaging_link_tls::tls_configs([1; 32], &members, b"mesh/1")?;
/// assert_eq!(configs.client.alpn_protocols, [b"mesh/1".to_vec()]);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn tls_configs(seed: [u8; 32], members: &Membership, alpn: &[u8]) -> Result<TlsConfigs, Error> {
    let public = public_key(seed);
    let provider = provider();
    let key = certified_key(&provider, &seed, &public)?;
    let verifier = Arc::new(TrustListVerifier::new(
        members.public_keys().collect(),
        &provider,
    ));
    let mut client = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .dangerous()
        .with_custom_certificate_verifier(verifier.clone())
        .with_client_cert_resolver(Arc::new(AlwaysResolvesClientRawPublicKeys::new(
            Arc::clone(&key),
        )));
    client.alpn_protocols = vec![alpn.to_vec()];
    let mut server = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_client_cert_verifier(verifier)
        .with_cert_resolver(Arc::new(AlwaysResolvesServerRawPublicKeys::new(key)));
    server.alpn_protocols = vec![alpn.to_vec()];
    Ok(TlsConfigs { client, server })
}

/// The node key a peer presented in its handshake, if it is an Ed25519 raw public key.
/// The verifiers in [`tls_configs`] have already checked that a member record holds it.
///
/// ```
/// use rustls::pki_types::CertificateDer;
///
/// assert!(messaging_link_tls::peer_key(&CertificateDer::from(vec![0u8; 3])).is_none());
/// ```
#[must_use]
pub fn peer_key(certificate: &CertificateDer<'_>) -> Option<PeerKey> {
    key_of_spki(certificate.as_ref()).map(PeerKey::from_bytes)
}
