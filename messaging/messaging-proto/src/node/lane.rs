#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LaneIndex(u8);

impl LaneIndex {
    #[must_use]
    pub const fn index(self) -> u8 {
        self.0
    }
}

pub const CONTROL: LaneIndex = LaneIndex(0);
pub const APPLICATION: LaneIndex = LaneIndex(1);
pub const LANES: [LaneIndex; 2] = [CONTROL, APPLICATION];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Rank {
    Hello,
    LsaRequest,
    Lsa,
    Message,
    Publish,
}

impl Rank {
    pub(super) const ALL: [Self; 5] = [
        Self::Hello,
        Self::LsaRequest,
        Self::Lsa,
        Self::Message,
        Self::Publish,
    ];

    pub(super) const fn lane(self) -> LaneIndex {
        match self {
            Self::Hello | Self::LsaRequest | Self::Lsa => CONTROL,
            Self::Message | Self::Publish => APPLICATION,
        }
    }
}
