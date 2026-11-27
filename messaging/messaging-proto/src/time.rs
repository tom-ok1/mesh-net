/// A point in time, in milliseconds since an epoch chosen by the caller.
///
/// messaging-proto never reads a clock; the runtime or simulator passes the current time in.
///
/// ```
/// use messaging_proto::Time;
///
/// let t = Time::from_millis(1_000);
/// assert_eq!(t.plus_millis(500).as_millis(), 1_500);
/// assert_eq!(t.plus_millis(500).millis_since(t), 500);
/// assert_eq!(t.millis_since(t.plus_millis(1)), 0);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time(u64);

impl Time {
    /// The epoch.
    pub const ZERO: Time = Time(0);

    /// The time `millis` after the epoch.
    #[must_use]
    pub const fn from_millis(millis: u64) -> Self {
        Self(millis)
    }

    /// Milliseconds since the epoch.
    #[must_use]
    pub const fn as_millis(self) -> u64 {
        self.0
    }

    /// This time plus `millis`, saturating at the far future.
    #[must_use]
    pub const fn plus_millis(self, millis: u64) -> Self {
        Self(self.0.saturating_add(millis))
    }

    /// Milliseconds from `earlier` to `self`, or 0 if `earlier` is later.
    #[must_use]
    pub const fn millis_since(self, earlier: Time) -> u64 {
        self.0.saturating_sub(earlier.0)
    }
}
