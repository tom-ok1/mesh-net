use messaging_wire::{NodeId, Offer, Round};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Kept,
    Offered(Offer),
    Emptying(Round),
    Drained { round: Round, owed: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Lower,
    Higher { heard: Option<Round> },
}

#[derive(Debug)]
pub(super) struct Release {
    end: End,
    stage: Stage,
    theirs: Option<Offer>,
    offers: u32,
}

impl Release {
    pub(super) fn new(me: NodeId, peer: NodeId) -> Self {
        Self {
            end: if me < peer {
                End::Lower
            } else {
                End::Higher { heard: None }
            },
            stage: Stage::Kept,
            theirs: None,
            offers: 0,
        }
    }

    pub(super) fn start_over(&mut self) {
        self.stage = Stage::Kept;
        self.theirs = None;
        if let End::Higher { heard } = &mut self.end {
            *heard = None;
        }
    }

    pub(super) fn is_led_here(&self) -> bool {
        self.end == End::Lower
    }

    pub(super) fn is_used(&self) -> bool {
        matches!(self.stage, Stage::Kept | Stage::Offered(_))
    }

    pub(super) fn is_emptying(&self) -> bool {
        matches!(self.stage, Stage::Emptying(_))
    }

    pub(super) fn offer(&self) -> Option<Offer> {
        match self.stage {
            Stage::Kept => None,
            Stage::Offered(mine) => Some(mine),
            Stage::Emptying(round) | Stage::Drained { round, .. } => Some(self.mine_in(round)),
        }
    }

    pub(super) fn peer_offers(&self) -> bool {
        self.theirs.is_some()
    }

    pub(super) fn propose(&mut self, release: bool) -> bool {
        let before = self.stage;
        if !release {
            self.withdraw();
        } else if self.stage == Stage::Kept {
            self.offers = self.offers.wrapping_add(1);
            self.stage = Stage::Offered(Offer::from_raw(self.offers));
        }
        self.stage != before
    }

    pub(super) fn retire(&mut self) {
        if let (Stage::Offered(mine), Some(theirs)) = (self.stage, self.theirs) {
            self.stage = Stage::Emptying(match self.end {
                End::Lower => Round {
                    lower: mine,
                    higher: theirs,
                },
                End::Higher { .. } => Round {
                    lower: theirs,
                    higher: mine,
                },
            });
        }
    }

    pub(super) fn hear(&mut self, theirs: Option<Offer>) {
        self.theirs = theirs;
        if let Stage::Emptying(round) | Stage::Drained { round, .. } = self.stage
            && theirs != Some(self.theirs_in(round))
        {
            self.stage = Stage::Offered(self.mine_in(round));
        }
    }

    pub(super) fn lose_contact(&mut self) {
        self.theirs = None;
        self.withdraw();
    }

    #[must_use]
    pub(super) fn hear_drained(&mut self, said: Round) -> bool {
        let again = match &mut self.stage {
            Stage::Drained { round, owed } if *round == said => Some(owed),
            _ => None,
        };
        match &mut self.end {
            End::Lower => again.is_some(),
            End::Higher { heard } => {
                *heard = Some(said);
                if let Some(owed) = again {
                    *owed = true;
                }
                false
            }
        }
    }

    pub(super) fn ask_again(&mut self) {
        if let (End::Lower, Stage::Drained { owed, .. }) = (self.end, &mut self.stage) {
            *owed = true;
        }
    }

    pub(super) fn take_drained(&mut self) -> Option<Round> {
        let round = match (self.stage, self.end) {
            (Stage::Emptying(round), End::Lower) | (Stage::Drained { round, owed: true }, _) => {
                round
            }
            (Stage::Emptying(round), End::Higher { heard }) if heard == Some(round) => round,
            _ => return None,
        };
        self.stage = Stage::Drained { round, owed: false };
        Some(round)
    }

    fn withdraw(&mut self) {
        let is_bound =
            matches!(self.end, End::Higher { .. }) && matches!(self.stage, Stage::Drained { .. });
        if !is_bound {
            self.stage = Stage::Kept;
        }
    }

    fn mine_in(&self, round: Round) -> Offer {
        match self.end {
            End::Lower => round.lower,
            End::Higher { .. } => round.higher,
        }
    }

    fn theirs_in(&self, round: Round) -> Offer {
        match self.end {
            End::Lower => round.higher,
            End::Higher { .. } => round.lower,
        }
    }
}
