use std::fmt;
use std::num::NonZeroU16;

/// What it costs to send over one adjacency: the lower, the better, and never zero,
/// so that a path costs more than any of its parts (docs/adr/0048).
///
/// A bearer declares the cost of its links as a coarse step by the order of
/// magnitude of its nominal rate, [`Cost::of_rate`]: 1 at 10 Gbit/s and above, four
/// times as much for each decade slower, and [`Cost::MAX`] below 1 kbit/s. An LSA
/// carries one cost per neighbour, two bytes on the wire.
///
/// ```
/// use model::Cost;
///
/// assert_eq!(Cost::of_rate(10_000_000_000), Cost::MIN);
/// assert_eq!(Cost::of_rate(1_000_000_000).get(), 4);
/// assert_eq!(Cost::of_rate(100_000_000).get(), 16);
/// assert_eq!(Cost::of_rate(9_600).get(), 16_384);
/// assert_eq!(Cost::of_rate(300), Cost::MAX);
/// assert_eq!(Cost::new(0), None);
/// assert!(Cost::of_rate(9_600) > Cost::of_rate(54_000_000));
/// ```
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Cost(NonZeroU16);

/// The rate, in bit/s, at and above which a bearer costs [`Cost::MIN`].
const REFERENCE_RATE: u64 = 10_000_000_000;

/// How much more a bearer costs for each decade its rate is below
/// [`REFERENCE_RATE`].
const STEP: u16 = 4;

impl Cost {
    /// The encoded length in bytes.
    pub const LEN: usize = 2;
    /// The least cost, 1: a bearer of 10 Gbit/s or more.
    pub const MIN: Self = Self(NonZeroU16::MIN);
    /// The greatest cost, 65535: a bearer of less than 1 kbit/s.
    pub const MAX: Self = Self(NonZeroU16::MAX);

    /// The cost `raw`, or `None` if it is zero.
    #[must_use]
    pub const fn new(raw: u16) -> Option<Self> {
        match NonZeroU16::new(raw) {
            Some(raw) => Some(Self(raw)),
            None => None,
        }
    }

    /// The cost as a number, at least 1.
    #[must_use]
    pub const fn get(self) -> u16 {
        self.0.get()
    }

    /// The cost of a bearer whose nominal rate is `bits_per_second`: 1 at 10 Gbit/s
    /// and above, times four for each decade below, so 4 at 1 Gbit/s, 16 at
    /// 100 Mbit/s, 1024 at 100 kbit/s and 16384 at 9600 bit/s, and [`Cost::MAX`]
    /// below 1 kbit/s.
    #[must_use]
    pub const fn of_rate(bits_per_second: u64) -> Self {
        let mut cost: u16 = 1;
        let mut threshold = REFERENCE_RATE;
        while bits_per_second < threshold {
            if cost > u16::MAX / STEP {
                return Self::MAX;
            }
            cost *= STEP;
            threshold /= 10;
        }
        match Self::new(cost) {
            Some(cost) => cost,
            None => Self::MAX,
        }
    }

    /// The cost as it is written in a frame: two bytes, big-endian.
    #[must_use]
    pub const fn to_be_bytes(self) -> [u8; 2] {
        self.get().to_be_bytes()
    }

    /// The cost from two big-endian bytes, or `None` if they say zero.
    #[must_use]
    pub const fn from_be_bytes(bytes: [u8; 2]) -> Option<Self> {
        Self::new(u16::from_be_bytes(bytes))
    }
}

impl From<NonZeroU16> for Cost {
    fn from(raw: NonZeroU16) -> Self {
        Self(raw)
    }
}

impl From<Cost> for NonZeroU16 {
    fn from(cost: Cost) -> Self {
        cost.0
    }
}

impl Default for Cost {
    /// [`Cost::MIN`].
    fn default() -> Self {
        Self::MIN
    }
}

impl fmt::Display for Cost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.get())
    }
}

impl fmt::Debug for Cost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Cost({})", self.get())
    }
}

/// The cost of a path: the sum of the [`Cost`]s of its adjacencies, [`PathCost::ZERO`]
/// for a node to itself (docs/adr/0048).
///
/// Its 64 bits hold the sum of more than 2^47 adjacencies of [`Cost::MAX`], far more
/// than any path has, and [`PathCost::then`] saturates rather than wrap, so a sum
/// never overflows into a cheaper path.
///
/// ```
/// use model::{Cost, PathCost};
///
/// let path = PathCost::ZERO.then(Cost::MIN).then(Cost::MAX);
/// assert_eq!(path.get(), 65_536);
/// assert!(PathCost::ZERO < path);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct PathCost(u64);

impl PathCost {
    /// The cost of the empty path.
    pub const ZERO: Self = Self(0);

    /// This path followed by one adjacency of `cost`.
    #[must_use]
    pub fn then(self, cost: Cost) -> Self {
        Self(self.0.saturating_add(u64::from(cost.get())))
    }

    /// The cost as a number.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for PathCost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
