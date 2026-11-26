use std::fmt;

/// Why a byte slice is not a valid frame.
///
/// Decoding untrusted input is expected to fail; callers usually drop the frame and
/// may count the [`DecodeErrorKind`].
///
/// ```
/// use mesh_wire::{DecodeErrorKind, Frame};
///
/// let err = Frame::decode(&[]).unwrap_err();
/// assert_eq!(err.kind(), DecodeErrorKind::Truncated);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeError {
    kind: DecodeErrorKind,
}

/// The category of a [`DecodeError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeErrorKind {
    /// The frame is longer than [`crate::MAX_FRAME_LEN`].
    TooLong,
    /// The frame ended before a field was complete.
    Truncated,
    /// The version byte is not [`crate::VERSION`].
    UnsupportedVersion(u8),
    /// The kind byte names no known frame.
    UnknownKind(u8),
    /// The Hello `heard` flag is neither 0 nor 1.
    InvalidHeardFlag(u8),
    /// The LSA lists more than [`crate::MAX_NEIGHBORS`] neighbors.
    TooManyNeighbors,
    /// The LSA neighbor list is not strictly ascending.
    NeighborsNotCanonical,
    /// The LSA lists more than [`crate::MAX_SUBSCRIPTIONS`] patterns.
    TooManyPatterns,
    /// The LSA pattern list is not strictly ascending by bytes and then kind, or
    /// holds a pattern that a prefix in the list covers.
    PatternsNotCanonical,
    /// A pattern kind byte is neither 0 (exact) nor 1 (prefix).
    InvalidPatternKind(u8),
    /// A pattern is longer than [`crate::MAX_TOPIC_LEN`] bytes, or exact and empty.
    InvalidPatternLength,
    /// A Publish topic is empty or longer than [`crate::MAX_TOPIC_LEN`] bytes.
    InvalidTopicLength,
    /// Bytes remain after the last field.
    TrailingBytes,
    /// The announcement lists more than [`crate::MAX_ANNOUNCE_ADDRS`] addresses.
    TooManyAddrs,
    /// An announced address is longer than [`crate::MAX_ADDR_LEN`] bytes.
    AddrTooLong,
}

impl DecodeError {
    pub(crate) fn new(kind: DecodeErrorKind) -> Self {
        Self { kind }
    }

    /// The category of this error.
    ///
    /// ```
    /// use mesh_wire::{DecodeErrorKind, Frame};
    ///
    /// let err = Frame::decode(&[9, 0]).unwrap_err();
    /// assert_eq!(err.kind(), DecodeErrorKind::UnsupportedVersion(9));
    /// ```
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
        }
    }
}

impl std::error::Error for DecodeError {}

/// A value exceeded a wire limit when it was built.
///
/// ```
/// use mesh_wire::{MAX_PAYLOAD_LEN, Payload};
///
/// let err = Payload::new(vec![0; MAX_PAYLOAD_LEN + 1]).unwrap_err();
/// assert_eq!(err.rejected_len(), MAX_PAYLOAD_LEN + 1);
/// assert_eq!(err.max(), MAX_PAYLOAD_LEN);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapacityError {
    what: &'static str,
    len: usize,
    min: usize,
    max: usize,
}

impl CapacityError {
    pub(crate) fn new(what: &'static str, len: usize, max: usize) -> Self {
        Self {
            what,
            len,
            min: 0,
            max,
        }
    }

    pub(crate) fn out_of_range(what: &'static str, len: usize, min: usize, max: usize) -> Self {
        Self {
            what,
            len,
            min,
            max,
        }
    }

    /// The length that was rejected.
    #[must_use]
    pub fn rejected_len(&self) -> usize {
        self.len
    }

    /// The smallest accepted length.
    ///
    /// ```
    /// use mesh_wire::Topic;
    ///
    /// let err = Topic::new(Vec::new()).unwrap_err();
    /// assert_eq!((err.rejected_len(), err.min()), (0, 1));
    /// ```
    #[must_use]
    pub fn min(&self) -> usize {
        self.min
    }

    /// The largest accepted length.
    #[must_use]
    pub fn max(&self) -> usize {
        self.max
    }
}

impl fmt::Display for CapacityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.min > 0 {
            write!(
                f,
                "{} has length {}, must be {} to {}",
                self.what, self.len, self.min, self.max
            )
        } else {
            write!(
                f,
                "{} has length {}, limit is {}",
                self.what, self.len, self.max
            )
        }
    }
}

impl std::error::Error for CapacityError {}
