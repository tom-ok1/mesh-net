use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapacityError {
    what: &'static str,
    len: usize,
    min: usize,
    max: usize,
}

impl CapacityError {
    #[must_use]
    pub fn new(what: &'static str, len: usize, max: usize) -> Self {
        Self {
            what,
            len,
            min: 0,
            max,
        }
    }

    #[must_use]
    pub fn out_of_range(what: &'static str, len: usize, min: usize, max: usize) -> Self {
        Self {
            what,
            len,
            min,
            max,
        }
    }

    #[must_use]
    pub fn rejected_len(&self) -> usize {
        self.len
    }

    #[must_use]
    pub fn min(&self) -> usize {
        self.min
    }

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
