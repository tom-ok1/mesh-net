use crate::CapacityError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Cost(u16);

impl Cost {
    pub const DEFAULT: Self = Self(10);

    pub fn new(raw: u16) -> Result<Self, CapacityError> {
        if raw == 0 {
            return Err(CapacityError::out_of_range(
                "cost",
                0,
                1,
                usize::from(u16::MAX),
            ));
        }
        Ok(Self(raw))
    }

    #[must_use]
    pub const fn as_raw(self) -> u16 {
        self.0
    }

    #[must_use]
    pub const fn plus(self, extra: ExtraCost) -> Self {
        Self(self.0.saturating_add(extra.0))
    }

    #[must_use]
    pub const fn times(self, factor: u16) -> Self {
        let raw = self.0.saturating_mul(factor);
        if raw == 0 { self } else { Self(raw) }
    }
}

impl Default for Cost {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExtraCost(u16);

impl ExtraCost {
    pub const MAX: Self = Self(1_000);

    pub fn new(raw: u16) -> Result<Self, CapacityError> {
        if raw > Self::MAX.0 {
            return Err(CapacityError::out_of_range(
                "extra cost",
                usize::from(raw),
                0,
                usize::from(Self::MAX.0),
            ));
        }
        Ok(Self(raw))
    }

    #[must_use]
    pub const fn as_raw(self) -> u16 {
        self.0
    }
}
