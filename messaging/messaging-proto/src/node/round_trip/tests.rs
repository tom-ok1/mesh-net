use messaging_wire::Echo;
use proptest::prelude::*;

use super::{RoundTrip, stamp};
use crate::time::Time;

fn at(ms: u64) -> Time {
    Time::from_millis(ms)
}

fn measures(link: &mut RoundTrip, sent: u64, rtt: u64) -> u16 {
    let (echoed, _) = link.send(at(sent));
    let echo = Echo {
        sent: echoed,
        held_ms: 0,
    };
    link.hear(at(sent + rtt), 0, Some(echo));
    link.cost().as_raw()
}

#[test]
fn a_first_sample_gives_the_cost_of_the_step_it_is_in() {
    for (rtt, cost) in [
        (0, 10),
        (8, 10),
        (9, 12),
        (16, 12),
        (17, 16),
        (32, 16),
        (33, 24),
        (64, 24),
        (128, 40),
        (256, 72),
        (512, 136),
        (1_024, 264),
        (1_025, 520),
        (60_000, 520),
    ] {
        assert_eq!(
            measures(&mut RoundTrip::default(), 1_000, rtt),
            cost,
            "{rtt} ms"
        );
    }
}

#[test]
fn a_link_without_a_sample_costs_what_a_hop_does() {
    let link = RoundTrip::default();
    assert_eq!(link.cost().as_raw(), 10);
    assert_eq!(link.smallest_ms(), None);
}

#[test]
fn the_time_a_hello_was_held_is_no_part_of_the_round_trip() {
    let (mut near, mut far) = (RoundTrip::default(), RoundTrip::default());
    let (sent, echo) = near.send(at(1_000));
    assert_eq!(echo, None);
    far.hear(at(1_040), sent, echo);
    let (sent, echo) = far.send(at(1_700));
    assert_eq!(echo.map(|echo| echo.held_ms), Some(660));
    near.hear(at(1_740), sent, echo);
    assert_eq!(near.smallest_ms(), Some(80));
    let (sent, echo) = near.send(at(2_000));
    far.hear(at(2_040), sent, echo);
    assert_eq!(far.smallest_ms(), Some(80));
}

#[test]
fn a_step_changes_only_a_quarter_beyond_its_edge() {
    for (values, costs) in [
        ([16, 20, 21], [12, 12, 16]),
        ([17, 12, 11], [16, 16, 12]),
        ([8, 10, 11], [10, 10, 12]),
        ([9, 6, 5], [12, 12, 10]),
        ([1_025, 768, 767], [520, 520, 264]),
        ([1_024, 1_280, 1_281], [264, 264, 520]),
    ] {
        let mut link = RoundTrip::default();
        for (turn, (rtt, cost)) in (0..).zip(values.into_iter().zip(costs)) {
            assert_eq!(measures(&mut link, turn * 40_000, rtt), cost, "{values:?}");
        }
    }
}

#[test]
fn the_value_is_the_smallest_of_the_last_30_s() {
    let mut link = RoundTrip::default();
    assert_eq!(measures(&mut link, 0, 4), 10);
    for sent in (1_000..30_000).step_by(1_000) {
        assert_eq!(measures(&mut link, sent, 500), 10, "at {sent} ms");
        assert_eq!(link.smallest_ms(), Some(4));
    }
    assert_eq!(measures(&mut link, 30_000, 500), 136);
    assert_eq!(measures(&mut link, 31_000, 4), 10, "a fall counts at once");
}

#[test]
fn a_round_trip_of_many_hellos_is_measured() {
    for (every, rtt) in [(50, 55_000), (100, 4_000), (100, 20_000), (1_000, 50_000)] {
        let mut link = RoundTrip::default();
        assert_eq!(measures(&mut link, 0, 4), 10);
        for now in (every..150_000).step_by(50).filter(|now| now % every == 0) {
            link.send(at(now));
            if let Some(sent) = now.checked_sub(rtt).filter(|sent| *sent >= every) {
                let sent = stamp(at(sent));
                link.hear(at(now), 0, Some(Echo { sent, held_ms: 0 }));
            }
        }
        assert_eq!(link.smallest_ms(), Some(rtt), "every {every} ms");
        assert_eq!(link.cost().as_raw(), 520, "every {every} ms");
    }
}

#[test]
fn a_clock_that_wraps_measures_the_same() {
    let mut link = RoundTrip::default();
    let before_the_wrap = (1 << 16) - 10;
    assert_eq!(measures(&mut link, before_the_wrap, 30), 16);
    assert_eq!(link.smallest_ms(), Some(30));
}

#[test]
fn an_echo_of_what_was_never_sent_is_no_sample() {
    let mut link = RoundTrip::default();
    let echo = |sent, held_ms| Some(Echo { sent, held_ms });
    link.hear(at(500), 1, echo(499, 0));
    assert_eq!(link.smallest_ms(), None);
    let (sent, _) = link.send(at(1_000));
    link.hear(at(1_005), 2, echo(sent + 1, 0));
    link.hear(at(1_005), 2, echo(sent - 1, 0));
    assert_eq!(link.smallest_ms(), None);
    link.hear(at(1_006), 3, echo(sent, 0));
    assert_eq!(link.smallest_ms(), Some(6));
}

#[test]
fn a_hello_held_for_longer_than_its_round_trip_is_no_sample() {
    let mut link = RoundTrip::default();
    let (sent, _) = link.send(at(1_000));
    for held_ms in [21, u16::MAX] {
        link.hear(at(1_020), 1, Some(Echo { sent, held_ms }));
        assert_eq!(link.smallest_ms(), None);
    }
}

#[test]
fn a_hello_heard_longer_ago_than_the_wire_can_say_is_not_echoed() {
    let mut link = RoundTrip::default();
    link.hear(at(0), 7, None);
    let held = |link: &mut RoundTrip, now| link.send(at(now)).1.map(|echo| echo.held_ms);
    assert_eq!(held(&mut link, 65_535), Some(u16::MAX));
    assert_eq!(held(&mut link, 65_536), None);
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 512,
        rng_seed: proptest::test_runner::RngSeed::Fixed(480),
        ..ProptestConfig::default()
    })]
    #[test]
    fn no_peer_makes_a_link_hold_more_or_cost_something_else(
        said in prop::collection::vec(
            (0_u64..3_000, any::<bool>(), any::<u16>(), 0_u64..4, any::<u16>()),
            1..300,
        ),
    ) {
        let mut link = RoundTrip::default();
        let mut now = 0;
        for (passed, sends, sent, back, held_ms) in said {
            now += passed;
            if sends {
                link.send(at(now));
            }
            let echoed = if back == 0 { sent } else { stamp(at(now.saturating_sub(back - 1))) };
            link.hear(at(now), sent, Some(Echo { sent: echoed, held_ms: held_ms % 8 }));
            prop_assert!(link.smallest_ms().is_none_or(|least| least <= now));
            prop_assert!(link.sent.len() <= super::MOST_ECHOED && link.smallest.len() <= super::KEPT);
            let costs = [10, 12, 16, 24, 40, 72, 136, 264, 520];
            prop_assert!(costs.contains(&link.cost().as_raw()));
        }
    }
}

#[test]
fn the_least_of_30_s_holds_while_the_round_trip_rises() {
    for every in [50, 100, 1_000] {
        let mut link = RoundTrip::default();
        let mut samples = Vec::new();
        for turn in 0..70_000 / every {
            let (sent, rtt) = (1_000 + every * turn, 10 + turn);
            measures(&mut link, sent, rtt);
            let now = sent + rtt;
            samples.push((now, rtt));
            let held = samples.iter().filter(|(at, _)| now - at < 30_000);
            let least = held.map(|(_, rtt)| *rtt).min();
            assert_eq!(link.smallest_ms(), least, "{now} ms, one every {every}");
        }
    }
}
