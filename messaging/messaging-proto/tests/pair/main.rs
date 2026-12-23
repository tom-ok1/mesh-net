//! Two nodes that dial each other at seeds and at announced addresses, so that a pair gets
//! two, three or four links with the same ends at once. They share one segment or two, on
//! which their attachments have different numbers. Each link has a latency of its own and
//! its lanes overtake each other. What is on a link when an end closes it is lost, so a
//! message that never arrives was on a link given up too early.

#[cfg(test)]
mod net;

use messaging_proto::SplitMix64;

use net::{CLOCK_AT_ZERO_MS, PLAIN, Pair, Play, Started};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn pick<T: Copy, const N: usize>(rng: &mut SplitMix64, of: [T; N]) -> TestResult<T> {
    let at = usize::try_from(rng.below(u64::try_from(N)?))?;
    Ok(*of.get(at).ok_or("nothing to pick")?)
}

/// The node with the lower id has two rivals at the most, and closes any other as it meets it.
/// The other end has that one until it learns of it: once each of the two has heard the other.
fn crowds_for_a_moment(pair: &Pair, play: &Play, salt: u64) {
    assert!(
        pair.most[0] <= 2,
        "{:?} links, salt {salt}, {play:?}",
        pair.most
    );
    let crossing = 1 + 2 * play.latency_ms + play.skew_ms + play.late_ms;
    assert!(
        pair.crowded_for_ms <= 4 * crossing,
        "crowded for {} ms, salt {salt}, {play:?}",
        pair.crowded_for_ms
    );
}

#[test]
fn a_pair_loses_no_message_however_many_links_it_gets_and_ends_with_one() -> TestResult {
    let (mut sent, mut handed_over, mut crowded) = (0, 0, 0);
    for salt in 0..600 {
        let mut rng = SplitMix64::new(salt ^ 0x5a5a);
        let play = Play {
            seeds: [pick(&mut rng, [0, 1, 2])?, pick(&mut rng, [0, 1, 2])?],
            latency_ms: pick(&mut rng, [1, 5, 40, 150, 300])?,
            late_ms: pick(&mut rng, [0, 0, 100, 2_000])?,
            apart_ms: pick(&mut rng, [0, 5, 50, 300, 1_000])?,
            fixed: [
                pick(&mut rng, [true, false])?,
                pick(&mut rng, [true, false])?,
            ],
            fast_contacts: pick(&mut rng, [true, false])?,
            starts_first: pick(&mut rng, [0, 1])?,
            ..PLAIN
        };
        let mut pair = Pair::new(play, salt)?;
        pair.play()?;
        sent += pair.sent.len();
        assert_eq!((pair.lost(), pair.doubled), (0, 0), "salt {salt}, {play:?}");
        crowds_for_a_moment(&pair, &play, salt);
        let [low, high] = pair.up_on();
        assert_eq!((low.len(), &low), (1, &high), "salt {salt}, {play:?}");
        assert!(pair.dials < 12, "{} dials, salt {salt}", pair.dials);
        handed_over += usize::from(pair.most[0] == 2);
        crowded += usize::from(pair.wires.len() > 2);
    }
    assert!(sent > 500_000, "{sent} were sent");
    assert!(
        handed_over > 100 && crowded > 100,
        "{handed_over} had two links, {crowded} dialed more"
    );
    Ok(())
}

/// Node `dialer` dials the other at several seeds at once, now and then the other does too, and
/// the first Hellos come at the two ends in an order of their own. An end keeps two rivals and
/// would close a third as it meets it, so ends that both did could close all of them. The lower
/// id decides: both settle on the same link, with no dial beyond the first ones.
#[test]
fn dials_at_once_of_one_node_that_the_ends_meet_in_another_order_leave_the_same_link() -> TestResult
{
    let mut in_another_order = [0, 0];
    for salt in 0..800 {
        let mut rng = SplitMix64::new(salt ^ 0x77);
        let dialer = pick(&mut rng, [0, 1])?;
        let seeds = pick(&mut rng, [2, 2, 3, 4, 6])?;
        let of_the_other = pick(&mut rng, [0, 0, 1, 2])?;
        let play = Play {
            seeds: [0, 1].map(|i| if i == dialer { seeds } else { of_the_other }),
            latency_ms: pick(&mut rng, [1, 20, 100])?,
            late_ms: pick(&mut rng, [0, 200])?,
            skew_ms: pick(&mut rng, [50, 300, 1_500])?,
            fixed: [pick(&mut rng, [true, false])?; 2],
            fast_contacts: pick(&mut rng, [true, false])?,
            starts_first: pick(&mut rng, [0, 1])?,
            ..PLAIN
        };
        let mut pair = Pair::new(play, salt)?;
        pair.play()?;
        assert_eq!((pair.lost(), pair.doubled), (0, 0), "salt {salt}, {play:?}");
        crowds_for_a_moment(&pair, &play, salt);
        let [low, high] = pair.up_on();
        assert_eq!((low.len(), &low), (1, &high), "salt {salt}, {play:?}");
        let of_seeds = seeds + of_the_other;
        let discovered = 2;
        assert!(
            pair.dials <= of_seeds + discovered,
            "{} dials, salt {salt}, {play:?}",
            pair.dials
        );
        let [at_low, at_high] = &pair.met;
        in_another_order[dialer] += usize::from(at_low.first() != at_high.first());
    }
    assert!(
        in_another_order.iter().all(|times| *times > 100),
        "{in_another_order:?}"
    );
    Ok(())
}

/// The two share two segments, whose latency goes up and down, and each adds what it likes to
/// the cost of its attachments. So the ends give a link costs of their own, and one sends on
/// another link than the other until each knows what the other states. On a slow path messages
/// wait as an end switches. The link on each segment stays, and no message is lost or comes
/// twice.
#[test]
fn ends_that_measure_other_costs_and_switch_at_other_moments_lose_and_double_nothing() -> TestResult
{
    let (mut switched, mut said_apart) = ([0, 0], 0);
    for salt in 0..60 {
        let mut rng = SplitMix64::new(salt ^ 0x3c3c);
        let play = Play {
            seeds: [pick(&mut rng, [0, 1, 2])?, pick(&mut rng, [0, 1])?],
            latency_ms: pick(&mut rng, [1, 40, 150])?,
            late_ms: pick(&mut rng, [0, 100, 1_000])?,
            skew_ms: pick(&mut rng, [0, 30])?,
            segments: 2,
            shifts: true,
            say_for_ms: 120_000,
            apart_ms: pick(&mut rng, [0, 300])?,
            fixed: [
                pick(&mut rng, [true, false])?,
                pick(&mut rng, [true, false])?,
            ],
            fast_contacts: pick(&mut rng, [true, false])?,
            starts_first: pick(&mut rng, [0, 1])?,
            bits_per_s: pick(&mut rng, [None, Some(16_000)])?,
        };
        let mut pair = Pair::new(play, salt)?;
        pair.play()?;
        assert_eq!((pair.lost(), pair.doubled), (0, 0), "salt {salt}, {play:?}");
        crowds_for_a_moment(&pair, &play, salt);
        let [low, high] = pair.up_on();
        assert_eq!((low.len(), &low), (2, &high), "salt {salt}, {play:?}");
        for (switched, of_pair) in switched.iter_mut().zip(pair.switched) {
            *switched += of_pair;
        }
        said_apart += pair.said_apart;
    }
    assert!(switched.iter().all(|times| *times > 100), "{switched:?}");
    assert!(said_apart > 1_000, "{said_apart} said on different links");
    Ok(())
}

/// The path is a radio of 9.6 kbit/s with 1 s one way, which one node at a time sends on. The
/// higher id linked first, each end puts a message of 60 KiB on that link, which takes 51 s
/// to leave, and then the link of the lower id comes up and gets as much to carry before
/// the first is empty. No link closes with a message on it.
#[test]
fn a_handover_waits_for_a_long_message_on_a_slow_path() -> TestResult {
    let mut longest_ms = 0;
    for salt in 0..32 {
        let play = Play {
            seeds: [1, 1],
            latency_ms: 1_000,
            fixed: [salt % 2 == 0; 2],
            starts_first: 1,
            bits_per_s: Some(9_600),
            ..PLAIN
        };
        let mut pair = Pair::new(play, salt)?;
        pair.start(1)?;
        while !pair.is_linked() {
            pair.run_for(50)?;
        }
        for i in 0..2 {
            for part in 0..2 {
                pair.say(i, vec![u8::try_from(2 * i + part)?; 60 * 1024])?;
            }
        }
        assert_eq!(pair.sent.len(), 4);
        pair.run_for(250 * salt)?;
        pair.start(0)?;
        pair.run_for(300_000)?;
        assert_eq!((pair.lost(), pair.doubled), (0, 0), "salt {salt}, {play:?}");
        assert_eq!(pair.most, [2, 2], "salt {salt}, {play:?}");
        let [low, high] = pair.up_on();
        assert_eq!((low.len(), &low), (1, &high), "salt {salt}, {play:?}");
        longest_ms = longest_ms.max(pair.two_for_ms);
    }
    assert!(
        (200_000..240_000).contains(&longest_ms),
        "a pair had two links for {longest_ms} ms"
    );
    Ok(())
}

/// How long a pair took after one of the two was back until each could send to the other, and
/// what was asked of the one that was away was answered.
#[derive(Debug, Default)]
struct BackAfter {
    linked_ms: Vec<u64>,
    answered_ms: Vec<u64>,
}

/// One node dials the other at `seeds` seeds, loses its power up to 3 s after they linked, and
/// is back 1.5 s later with its clock at `clock_ms`, or right without one. The other asks
/// it something as it goes, and by itself asks again 1 s and 3 s later.
fn back_after_a_blip(
    salts: u64,
    seeds: usize,
    clock_ms: Option<u64>,
    fast_contacts: bool,
) -> TestResult<BackAfter> {
    let mut back = BackAfter::default();
    for salt in 0..salts {
        let dies = usize::from(salt % 2 == 1);
        let play = Play {
            seeds: [0, 1].map(|i| if i == dies { seeds } else { 0 }),
            fixed: [salt % 4 < 2; 2],
            fast_contacts,
            starts_first: dies,
            ..PLAIN
        };
        let mut pair = Pair::new(play, salt)?;
        pair.start(dies)?;
        pair.start(1 - dies)?;
        while !pair.is_linked() {
            pair.run_for(10)?;
        }
        pair.run_for(SplitMix64::new(salt).below(3_000))?;
        pair.lose_power(dies);
        pair.ask(1 - dies, 20_000)?;
        pair.run_for(1_500)?;
        let from = pair.now;
        let started = Started {
            run: 2,
            clock_ms: clock_ms.unwrap_or(CLOCK_AT_ZERO_MS + from.as_millis()),
        };
        pair.come_back(dies, salt + 1_000, started)?;
        while !pair.is_linked() {
            pair.run_for(1)?;
            assert!(pair.now < from.plus_millis(60_000), "salt {salt}, {play:?}");
        }
        back.linked_ms.push(pair.now.millis_since(from));
        pair.run_for(20_000)?;
        assert_eq!(pair.answered_after_ms.len(), 1, "salt {salt}, {play:?}");
        back.answered_ms.append(&mut pair.answered_after_ms);
        let [low, high] = pair.up_on();
        assert_eq!((low.len(), &low), (1, &high), "salt {salt}, {play:?}");
    }
    back.linked_ms.sort_unstable();
    back.answered_ms.sort_unstable();
    Ok(back)
}

/// The other end still holds a link of the run before, which stays up at it for up to 4 s and
/// carries nothing. The first link of the new run brings the routes all the same, whether the
/// clock of the node went on, was set back or is far ahead, and what was lost on the dead
/// link is asked again at once.
#[test]
fn a_node_that_lost_its_power_has_its_routes_soon_after_it_is_back() -> TestResult {
    for clock_ms in [None, Some(1), Some(1 << 50)] {
        for (seeds, fast_contacts) in [(1, false), (1, true), (2, false)] {
            let back = back_after_a_blip(60, seeds, clock_ms, fast_contacts)?;
            let median = back.linked_ms.get(30).copied();
            let longest = back.linked_ms.last().copied();
            let answered = back.answered_ms.last().copied();
            let case = format!("{seeds} seeds, {clock_ms:?}, {fast_contacts}: {back:?}");
            assert!(median < Some(200), "{case}");
            assert!(longest < Some(1_200), "{case}");
            assert!(answered < Some(2_500), "{case}");
        }
    }
    Ok(())
}
