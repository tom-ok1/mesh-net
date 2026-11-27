use std::fmt;

/// A value exceeded a limit of the messaging contract when it was built.
///
/// ```
/// use messaging_types::{MAX_TOPIC_LEN, Topic};
///
/// let err = Topic::new(vec![b'x'; MAX_TOPIC_LEN + 1]).unwrap_err();
/// assert_eq!(err.rejected_len(), MAX_TOPIC_LEN + 1);
/// assert_eq!(err.max(), MAX_TOPIC_LEN);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapacityError {
    what: &'static str,
    len: usize,
    min: usize,
    max: usize,
}

impl CapacityError {
    /// `what` has length `len`, above `max`.
    #[must_use]
    pub fn new(what: &'static str, len: usize, max: usize) -> Self {
        Self {
            what,
            len,
            min: 0,
            max,
        }
    }

    /// `what` has length `len`, outside `min..=max`.
    #[must_use]
    pub fn out_of_range(what: &'static str, len: usize, min: usize, max: usize) -> Self {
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
    /// use messaging_types::Topic;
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
