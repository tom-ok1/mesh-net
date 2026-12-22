use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeError {
    kind: DecodeErrorKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeErrorKind {
    TooLong,
    Truncated,
    UnsupportedVersion(u8),
    UnknownKind(u8),
    InvalidHeardFlag(u8),
    InvalidClass(u8),
    InvalidChannelFlag(u8),
    ZeroChannelNumber,
    TooManyNetworks,
    NetworksNotCanonical,
    InvalidNetworkName,
    InvalidCost(u16),
    TooManyNeighbors,
    NeighborsNotCanonical,
    TooManyPatterns,
    PatternsNotCanonical,
    InvalidPatternKind(u8),
    InvalidPatternLength,
    InvalidTopicLength,
    TrailingBytes,
    TooManyAddrs,
    AddrTooLong,
    AddrsNotCanonical,
}

impl DecodeError {
    pub(crate) fn new(kind: DecodeErrorKind) -> Self {
        Self { kind }
    }

    #[must_use]
    pub fn kind(&self) -> DecodeErrorKind {
        self.kind
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            DecodeErrorKind::TooLong => {
                write!(f, "frame longer than {} bytes", crate::MAX_FRAME_LEN)
            }
            DecodeErrorKind::Truncated => f.write_str("frame truncated"),
            DecodeErrorKind::UnsupportedVersion(v) => write!(f, "unsupported frame version {v}"),
            DecodeErrorKind::UnknownKind(k) => write!(f, "unknown frame kind {k}"),
            DecodeErrorKind::InvalidHeardFlag(b) => write!(f, "invalid Hello heard flag {b}"),
            DecodeErrorKind::InvalidClass(c) => write!(f, "invalid Data class {c}"),
            DecodeErrorKind::InvalidChannelFlag(b) => write!(f, "invalid Data channel flag {b}"),
            DecodeErrorKind::ZeroChannelNumber => f.write_str("Data channel number 0"),
            DecodeErrorKind::TooManyNetworks => {
                write!(f, "LSA lists more than {} networks", crate::MAX_NETWORKS)
            }
            DecodeErrorKind::NetworksNotCanonical => {
                f.write_str("LSA networks are not strictly ascending by name")
            }
            DecodeErrorKind::InvalidNetworkName => f.write_str("invalid network name"),
            DecodeErrorKind::InvalidCost(cost) => write!(f, "invalid network cost {cost}"),
            DecodeErrorKind::TooManyNeighbors => {
                write!(f, "LSA lists more than {} neighbors", crate::MAX_NEIGHBORS)
            }
            DecodeErrorKind::NeighborsNotCanonical => {
                f.write_str("LSA neighbors are not strictly ascending")
            }
            DecodeErrorKind::TooManyPatterns => write!(
                f,
                "LSA lists more than {} patterns",
                crate::MAX_SUBSCRIPTIONS
            ),
            DecodeErrorKind::PatternsNotCanonical => {
                f.write_str("LSA patterns are not strictly ascending or one is covered by a prefix")
            }
            DecodeErrorKind::InvalidPatternKind(k) => write!(f, "invalid pattern kind {k}"),
            DecodeErrorKind::InvalidPatternLength => f.write_str("invalid pattern length"),
            DecodeErrorKind::InvalidTopicLength => f.write_str("invalid topic length"),
            DecodeErrorKind::TrailingBytes => f.write_str("trailing bytes after frame"),
            DecodeErrorKind::TooManyAddrs => write!(
                f,
                "announcement lists more than {} addresses",
                crate::MAX_ANNOUNCE_ADDRS
            ),
            DecodeErrorKind::AddrTooLong => write!(
                f,
                "announced address longer than {} bytes",
                crate::MAX_ADDR_LEN
            ),
            DecodeErrorKind::AddrsNotCanonical => {
                f.write_str("LSA addresses of a network are not strictly ascending")
            }
        }
    }
}

impl std::error::Error for DecodeError {}

pub use model::CapacityError;
