/// The highest sequence number accepted for any origin. Higher ones are dropped so
/// that no copy, however it was signed, can exhaust an origin's sequence space.
pub const MAX_SEQ: u64 = u64::MAX / 2;

/// An origin's own sequence number, which jumps over copies of its own messages that
/// peers still hold from before a restart (docs/adr/0006).
#[derive(Debug, Clone, Copy)]
pub(crate) struct OwnSeq {
    current: u64,
}

impl OwnSeq {
    /// Starts so that the first [`OwnSeq::advance`] returns `start + 1`.
    pub(crate) fn starting_at(start: u64) -> Self {
        Self { current: start }
    }

    /// Takes the next seq for a new message.
    pub(crate) fn advance(&mut self) -> u64 {
        self.current = self.current.saturating_add(1);
        self.current
    }

    /// Whether a copy of an own message with `seq` could make this origin jump, so
    /// that it is worth verifying.
    pub(crate) fn could_jump(self, seq: u64) -> bool {
        seq <= MAX_SEQ && seq >= self.current
    }

    /// Applies a verified copy of an own message. `same_as_sent` tells whether it is
    /// the message this origin last sent with that seq. Returns whether the origin
    /// jumped and must send a new message, which [`OwnSeq::advance`] numbers one above
    /// the copy.
    pub(crate) fn observe(&mut self, seq: u64, same_as_sent: bool) -> bool {
        let jump = seq <= MAX_SEQ && (seq > self.current || (seq == self.current && !same_as_sent));
        if jump {
            self.current = seq;
        }
        jump
    }
}
