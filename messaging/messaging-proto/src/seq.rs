pub const MAX_SEQ: u64 = u64::MAX / 2;

#[derive(Debug, Clone, Copy)]
pub(crate) struct OwnSeq {
    current: u64,
}

impl OwnSeq {
    pub(crate) fn starting_at(start: u64) -> Self {
        Self { current: start }
    }

    pub(crate) fn advance(&mut self) -> u64 {
        self.current = self.current.saturating_add(1);
        self.current
    }

    pub(crate) fn could_jump(self, seq: u64) -> bool {
        seq <= MAX_SEQ && seq >= self.current
    }

    pub(crate) fn observe(&mut self, seq: u64, same_as_sent: bool) -> bool {
        let jump = seq <= MAX_SEQ && (seq > self.current || (seq == self.current && !same_as_sent));
        if jump {
            self.current = seq;
        }
        jump
    }
}
