use super::LinkId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LaneIndex(u8);

impl LaneIndex {
    #[must_use]
    pub const fn index(self) -> u8 {
        self.0
    }
}

#[derive(Debug, PartialEq, Eq)]
#[must_use = "a lane sends nothing more until its `Sending` goes back in `Core::sent`"]
pub struct Sending {
    link: LinkId,
    lane: LaneIndex,
}

impl Sending {
    pub(super) const fn new(link: LinkId, lane: LaneIndex) -> Self {
        Self { link, lane }
    }

    pub(super) const fn into_parts(self) -> (LinkId, LaneIndex) {
        (self.link, self.lane)
    }

    #[must_use]
    pub const fn link(&self) -> LinkId {
        self.link
    }

    #[must_use]
    pub const fn lane(&self) -> LaneIndex {
        self.lane
    }
}

pub const LIVENESS: LaneIndex = LaneIndex(0);
pub const ORDERED: LaneIndex = LaneIndex(1);
pub const LANES: [LaneIndex; 2] = [LIVENESS, ORDERED];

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
            Self::Hello => LIVENESS,
            Self::LsaRequest | Self::Lsa | Self::Message | Self::Publish => ORDERED,
        }
    }
}
