//! Two nodes write the nodes of their frames as names on a link once each has
//! told the other, in its Hello, that it holds the same names (docs/adr/0043).

use messaging_identity::{NodeKey, TrustedKeys};
use messaging_proto::{Config, LinkId, Node, Run, Time};
use messaging_wire::{Frame, NodeId, NodeName};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const NAMED: u8 = 0x80;
const LINK: LinkId = LinkId::from_raw(1);

fn keys() -> [NodeKey; 2] {
    [NodeKey::from_seed([1; 32]), NodeKey::from_seed([2; 32])]
}

fn ids() -> [NodeId; 2] {
    keys().map(|key| key.node_id())
}

/// The trust list of both nodes, with `names` given to them in order.
fn trusted(numbers: &[u16]) -> TestResult<TrustedKeys> {
    let pairs = numbers
        .iter()
        .zip(ids())
        .map(|(name, id)| (NodeName::from_raw(*name), id));
    Ok(TrustedKeys::new(ids())?.named(pairs)?)
}

fn node(which: usize, trusted: TrustedKeys) -> TestResult<Node> {
    let key = keys().into_iter().nth(which).ok_or("no such key")?;
    let run = Run::from_raw(u64::try_from(which)? + 1);
    Ok(Node::new(
        key,
        trusted,
        Config::default(),
        1,
        run,
        Time::ZERO,
    )?)
}

/// Links `a` and `b` and hands each what the other sends until both are silent,
/// at the start and again once the hold-down has passed and each has told of its
/// adjacency. Returns every frame of each, as it was on the link.
fn exchange(a: &mut Node, b: &mut Node) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let [a_id, b_id] = ids();
    a.link_up(Time::ZERO, LINK, b_id);
    b.link_up(Time::ZERO, LINK, a_id);
    let (mut from_a, mut from_b) = (Vec::new(), Vec::new());
    let settled = Time::from_millis(Config::default().lsa_holddown_ms);
    for now in [Time::ZERO, settled] {
        a.handle_timeout(now);
        b.handle_timeout(now);
        loop {
            let sent_a = a.poll_transmit(now, LINK);
            let sent_b = b.poll_transmit(now, LINK);
            if sent_a.is_none() && sent_b.is_none() {
                break;
            }
            if let Some(bytes) = sent_a {
                b.receive(now, LINK, &bytes);
                from_a.push(bytes);
            }
            if let Some(bytes) = sent_b {
                a.receive(now, LINK, &bytes);
                from_b.push(bytes);
            }
        }
    }
    (from_a, from_b)
}

fn lsas(frames: &[Vec<u8>]) -> Vec<&Vec<u8>> {
    frames
        .iter()
        .filter(|bytes| bytes.get(1).is_some_and(|kind| kind & !NAMED == 2))
        .collect()
}

fn is_named(bytes: &[u8]) -> bool {
    bytes.get(1).is_some_and(|kind| kind & NAMED != 0)
}

#[test]
fn two_nodes_that_hold_the_same_names_write_their_lsas_with_them() -> TestResult {
    let mut a = node(0, trusted(&[1, 2])?)?;
    let mut b = node(1, trusted(&[1, 2])?)?;
    let (from_a, from_b) = exchange(&mut a, &mut b);

    assert!(a.is_adjacent(LINK) && b.is_adjacent(LINK));
    for frames in [&from_a, &from_b] {
        let lsas = lsas(frames);
        assert!(!lsas.is_empty());
        assert!(lsas.iter().all(|bytes| is_named(bytes)), "{lsas:?}");
    }
    assert_eq!(a.next_hop(&ids()[1]), Some(LINK));
    assert_eq!(b.next_hop(&ids()[0]), Some(LINK));
    assert_eq!(a.counters().frames_malformed, 0);
    assert_eq!(b.counters().frames_malformed, 0);
    Ok(())
}

#[test]
fn a_named_lsa_of_one_neighbor_is_sixty_bytes_shorter() -> TestResult {
    let mut a = node(0, trusted(&[1, 2])?)?;
    let mut b = node(1, trusted(&[1, 2])?)?;
    let (short, _) = exchange(&mut a, &mut b);
    let mut c = node(0, trusted(&[])?)?;
    let mut d = node(1, trusted(&[])?)?;
    let (full, _) = exchange(&mut c, &mut d);

    let last = |frames: &[Vec<u8>]| lsas(frames).last().map(|bytes| bytes.len());
    let (short, full) = (last(&short).ok_or("no LSA")?, last(&full).ok_or("no LSA")?);
    assert_eq!(short + 60, full);
    Ok(())
}

#[test]
fn nodes_that_hold_no_names_write_every_node_in_full() -> TestResult {
    let mut a = node(0, trusted(&[])?)?;
    let mut b = node(1, trusted(&[])?)?;
    let (from_a, from_b) = exchange(&mut a, &mut b);

    assert!(a.is_adjacent(LINK) && b.is_adjacent(LINK));
    assert!(from_a.iter().chain(&from_b).all(|bytes| !is_named(bytes)));
    assert_eq!(
        from_a.first().map(Vec::len),
        Some(3),
        "a Hello with no digest"
    );
    Ok(())
}

#[test]
fn nodes_whose_names_differ_stay_linked_and_write_every_node_in_full() -> TestResult {
    let mut a = node(0, trusted(&[1, 2])?)?;
    let mut b = node(1, trusted(&[2, 1])?)?;
    let (from_a, from_b) = exchange(&mut a, &mut b);

    assert!(a.is_adjacent(LINK) && b.is_adjacent(LINK));
    assert!(!lsas(&from_a).is_empty() && !lsas(&from_b).is_empty());
    assert!(from_a.iter().chain(&from_b).all(|bytes| !is_named(bytes)));
    assert_eq!(a.next_hop(&ids()[1]), Some(LINK));
    assert_eq!(b.next_hop(&ids()[0]), Some(LINK));
    assert_eq!(a.counters().frames_malformed, 0);
    assert_eq!(b.counters().frames_malformed, 0);
    Ok(())
}

#[test]
fn a_node_with_names_and_one_without_write_every_node_in_full() -> TestResult {
    let mut a = node(0, trusted(&[1, 2])?)?;
    let mut b = node(1, trusted(&[])?)?;
    let (from_a, from_b) = exchange(&mut a, &mut b);

    assert!(a.is_adjacent(LINK) && b.is_adjacent(LINK));
    assert!(from_a.iter().chain(&from_b).all(|bytes| !is_named(bytes)));
    assert_eq!(b.next_hop(&ids()[0]), Some(LINK));
    Ok(())
}

#[test]
fn a_named_frame_on_a_link_whose_names_differ_is_malformed() -> TestResult {
    let mut a = node(0, trusted(&[1, 2])?)?;
    let mut b = node(1, trusted(&[1, 2])?)?;
    let (from_a, _) = exchange(&mut a, &mut b);
    let short = lsas(&from_a).last().copied().ok_or("no LSA")?.clone();
    assert!(is_named(&short));

    let mut c = node(1, trusted(&[2, 1])?)?;
    let mut d = node(0, trusted(&[1, 2])?)?;
    exchange(&mut d, &mut c);
    let before = c.counters().frames_malformed;
    c.receive(
        Time::from_millis(Config::default().lsa_holddown_ms),
        LINK,
        &short,
    );
    assert_eq!(c.counters().frames_malformed, before + 1);
    Ok(())
}

#[test]
fn before_the_peers_hello_a_node_writes_in_full_and_says_which_names_it_holds() -> TestResult {
    let mut a = node(0, trusted(&[1, 2])?)?;
    a.link_up(Time::ZERO, LINK, ids()[1]);
    let hello = a.poll_transmit(Time::ZERO, LINK).ok_or("no Hello")?;
    let Frame::Hello(hello) = Frame::decode(&hello)? else {
        return Err("not a Hello".into());
    };
    assert!(!hello.heard);
    assert_eq!(hello.names, trusted(&[1, 2])?.names().digest());
    Ok(())
}
