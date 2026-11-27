use messaging_wire::NodeId;

const LINK_PROOF_SIGNING_TAG: &[u8] = b"mesh-link-proof-v1";

/// What both ends of a link handshake agree on before signing (docs/adr/0008): one
/// fresh nonce from each side. A transport without built-in authentication exchanges
/// the nonces, then each side signs the transcript for the peer it is talking to with
/// [`NodeKey::sign_link_proof`](crate::NodeKey::sign_link_proof) and checks the other's
/// proof with [`TrustedKeys::verify_link_proof`](crate::TrustedKeys::verify_link_proof).
///
/// ```
/// use messaging_identity::LinkTranscript;
///
/// let t = LinkTranscript { dialer_nonce: [1; 32], acceptor_nonce: [2; 32] };
/// assert_ne!(t, LinkTranscript { dialer_nonce: [2; 32], acceptor_nonce: [1; 32] });
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkTranscript {
    /// The nonce chosen by the side that dialed.
    pub dialer_nonce: [u8; 32],
    /// The nonce chosen by the side that accepted.
    pub acceptor_nonce: [u8; 32],
}

pub(crate) fn link_proof_bytes(
    signer: NodeId,
    peer: NodeId,
    transcript: &LinkTranscript,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(LINK_PROOF_SIGNING_TAG.len() + 2 * NodeId::LEN + 64);
    out.extend_from_slice(LINK_PROOF_SIGNING_TAG);
    out.extend_from_slice(signer.as_bytes());
    out.extend_from_slice(peer.as_bytes());
    out.extend_from_slice(&transcript.dialer_nonce);
    out.extend_from_slice(&transcript.acceptor_nonce);
    out
}
