use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use messaging_link::{
    AttachmentId, Beacon, Lane, LaneSender, LinkError, LinkErrorKind, LinkReceiver, LinkSender,
    MAX_MESSAGE_LEN, NoBeacon, PeerKey, RawTransport,
};

struct Nowhere;
struct Tx;
struct Rx;
struct Lanes;

impl LaneSender for Tx {
    async fn send(&mut self, _message: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }
}

impl LinkSender for Lanes {
    type Lane = Tx;

    fn lane(&self, _lane: Lane) -> Tx {
        Tx
    }
}

impl LinkReceiver for Rx {
    async fn recv(&mut self) -> Result<Vec<u8>, LinkError> {
        Err(LinkError::new(LinkErrorKind::Closed))
    }
}

impl RawTransport for Nowhere {
    type Addr = u16;
    type Sender = Tx;
    type Receiver = Rx;
    async fn accept(&self) -> Result<(Tx, Rx), LinkError> {
        Err(LinkError::new(LinkErrorKind::Closed))
    }
    async fn connect(&self, _addr: &u16) -> Result<(Tx, Rx), LinkError> {
        Ok((Tx, Rx))
    }
}

fn poll_once<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn a_peer_key_a_link_error_and_the_largest_message_hold_what_they_are_given() {
    let peer = PeerKey::from_bytes([1; 32]);
    assert_eq!(peer.as_bytes(), &[1; 32]);
    let err = LinkError::new(LinkErrorKind::MessageTooLarge);
    assert_eq!(err.kind(), LinkErrorKind::MessageTooLarge);
    assert_eq!(MAX_MESSAGE_LEN, 65_535);
}

#[test]
fn a_lane_is_a_number_below_the_count_of_lanes() {
    assert_eq!(Lane::new(0).map(Lane::index), Some(0));
    assert_eq!(
        Lane::new(Lane::COUNT - 1).map(Lane::index),
        Some(Lane::COUNT - 1)
    );
    assert_eq!(Lane::new(Lane::COUNT), None);
    assert_eq!(Lane::new(u8::MAX), None);
}

#[test]
fn a_link_sender_hands_out_a_sender_for_every_lane() {
    let lanes = Lanes;
    for lane in (0..Lane::COUNT).filter_map(Lane::new) {
        let mut tx = lanes.lane(lane);
        assert!(matches!(
            poll_once(tx.send(b"x".to_vec())),
            Poll::Ready(Ok(()))
        ));
    }
}

#[test]
fn a_link_sender_whose_transport_measures_nothing_gives_no_sample() {
    assert_eq!(Lanes.sample(), None);
}

#[test]
fn a_raw_transport_implemented_with_async_fns_opens_channels() {
    let nowhere = Nowhere;
    let Poll::Ready(Ok((mut tx, mut rx))) = poll_once(nowhere.connect(&1)) else {
        panic!("connecting to nowhere is not ready with a channel");
    };
    assert!(matches!(
        poll_once(tx.send(b"x".to_vec())),
        Poll::Ready(Ok(()))
    ));
    assert!(matches!(
        poll_once(rx.recv()),
        Poll::Ready(Err(e)) if e.kind() == LinkErrorKind::Closed
    ));
    assert!(matches!(
        poll_once(nowhere.accept()),
        Poll::Ready(Err(e)) if e.kind() == LinkErrorKind::Closed
    ));
}

#[test]
fn an_attachment_keeps_its_index() {
    assert_eq!(AttachmentId::from_raw(3).as_raw(), 3);
}

#[test]
fn no_beacon_decodes_no_address() {
    let beacon = NoBeacon::<u16>::default();
    assert_eq!(
        beacon.decode_addr(AttachmentId::from_raw(1), b"anything"),
        None
    );
}
