use messaging_link::Lane;

use crate::congestion::{Gate, Share};

#[derive(Debug)]
pub(crate) struct Pieces<'a> {
    gate: &'a Gate,
    share: Share<'a>,
    mtu: u64,
    rest: &'a [u8],
    until_sent: Option<u64>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step<'a> {
    Write(&'a [u8]),
    WaitForRoom,
    WaitForSent,
    Done,
}

impl<'a> Pieces<'a> {
    pub(crate) fn new(gate: &'a Gate, lane: Lane, mtu: u64, framed: &'a [u8]) -> Self {
        Self {
            gate,
            share: gate.share(lane),
            mtu,
            rest: framed,
            until_sent: None,
        }
    }

    pub(crate) fn step(&mut self) -> Step<'a> {
        if let Some(until) = self.until_sent {
            if self.gate.sent() < until {
                return Step::WaitForSent;
            }
            self.until_sent = None;
        }
        if self.rest.is_empty() {
            return Step::Done;
        }
        let wanted = u64::try_from(self.rest.len()).unwrap_or(u64::MAX);
        let taken = self.share.take(wanted, self.mtu);
        if taken == 0 {
            return Step::WaitForRoom;
        }
        let (piece, rest) = self
            .rest
            .split_at(usize::try_from(taken).unwrap_or(self.rest.len()));
        self.until_sent = Some(self.gate.sent().saturating_add(taken));
        self.rest = rest;
        Step::Write(piece)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use messaging_link::Lane;

    use super::{Pieces, Step};
    use crate::congestion::Gate;

    const MTU: u64 = 1_200;
    const PAYLOAD: usize = 1_136;
    const WINDOW: u64 = 12_000;

    fn lane() -> Lane {
        Lane::new(0).unwrap()
    }

    fn gate() -> Gate {
        let gate = Gate::default();
        gate.changed_to(WINDOW, 0);
        gate
    }

    fn sent_at() -> Instant {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async { tokio::time::interval(Duration::from_secs(1)).tick().await })
            .into_std()
    }

    fn send(gate: &Gate, piece: &[u8]) {
        let at = sent_at();
        for _ in 0..piece.len().div_ceil(PAYLOAD) {
            gate.sent_datagram(at, MTU);
        }
    }

    #[test]
    fn an_empty_message_is_done_at_once() {
        let gate = gate();
        let mut pieces = Pieces::new(&gate, lane(), MTU, &[]);
        assert_eq!(pieces.step(), Step::Done);
    }

    #[test]
    fn a_message_within_the_window_is_one_piece_done_once_quinn_has_sent_it() {
        let gate = gate();
        let message = vec![7; 3_000];
        let mut pieces = Pieces::new(&gate, lane(), MTU, &message);
        assert_eq!(pieces.step(), Step::Write(&message[..]));
        let at = sent_at();
        for _ in 0..message.len().div_ceil(PAYLOAD) {
            assert_eq!(pieces.step(), Step::WaitForSent);
            gate.sent_datagram(at, MTU);
        }
        assert_eq!(pieces.step(), Step::Done);
    }

    #[test]
    fn a_piece_is_done_once_quinn_has_sent_exactly_its_bytes_and_not_one_byte_before() {
        let gate = gate();
        let message = vec![7; 3_000];
        let mut pieces = Pieces::new(&gate, lane(), MTU, &message);
        let Step::Write(piece) = pieces.step() else {
            panic!("a message within the window is written at once");
        };
        let taken = u64::try_from(piece.len()).unwrap();
        let at = sent_at();
        gate.sent_datagram(at, taken - 1);
        assert_eq!(pieces.step(), Step::WaitForSent);
        gate.sent_datagram(at, 1);
        assert_eq!(pieces.step(), Step::Done);
    }

    #[test]
    fn the_next_piece_waits_for_quinn_to_send_the_last_and_then_for_room() {
        let gate = gate();
        let message = vec![7; 30_000];
        let mut pieces = Pieces::new(&gate, lane(), MTU, &message);
        let Step::Write(first) = pieces.step() else {
            panic!("the first piece is written at once");
        };
        assert!(first.len() < message.len());
        assert_eq!(pieces.step(), Step::WaitForSent);
        send(&gate, first);
        assert_eq!(pieces.step(), Step::WaitForRoom);
        assert_eq!(pieces.step(), Step::WaitForRoom);
        gate.acked(WINDOW, 0);
        let Step::Write(second) = pieces.step() else {
            panic!("an ack makes room for the next piece");
        };
        assert_eq!(second, &message[first.len()..first.len() + second.len()]);
    }

    #[test]
    fn a_message_ends_only_once_quinn_has_sent_its_last_piece() {
        let gate = gate();
        let message = vec![7; 15_000];
        let mut pieces = Pieces::new(&gate, lane(), MTU, &message);
        let mut written = 0;
        let last = loop {
            match pieces.step() {
                Step::Write(piece) => {
                    written += piece.len();
                    if written == message.len() {
                        break piece;
                    }
                    send(&gate, piece);
                }
                Step::WaitForRoom => gate.acked(WINDOW, 0),
                Step::WaitForSent => {
                    panic!("every piece but the last was sent before the next step")
                }
                Step::Done => panic!("the message ended before its last piece was written"),
            }
        };
        assert!(last.len() < message.len());
        assert_eq!(pieces.step(), Step::WaitForSent);
        send(&gate, last);
        assert_eq!(pieces.step(), Step::Done);
    }
}
