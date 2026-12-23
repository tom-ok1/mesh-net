//! Two nodes that dial each other at seeds and at announced addresses, so that a pair gets
//! two, three or four links on one network at once. Each link has a latency of its own and
//! its lanes overtake each other. What is on a link when an end closes it is lost, so a
//! message that never arrives was on a link given up too early.

#[cfg(test)]
mod net;

use messaging_proto::SplitMix64;

use net::{Pair, Play};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn pick<T: Copy, const N: usize>(rng: &mut SplitMix64, of: [T; N]) -> TestResult<T> {
    let at = usize::try_from(rng.below(u64::try_from(N)?))?;
    Ok(*of.get(at).ok_or("nothing to pick")?)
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
            bits_per_s: None,
        };
        let mut pair = Pair::new(play, salt)?;
        pair.play()?;
        sent += pair.sent.len();
        assert_eq!(pair.lost(), 0, "salt {salt}, {play:?}");
        assert!(pair.most <= 2, "{} links, salt {salt}, {play:?}", pair.most);
        let [low, high] = pair.up_on();
        assert_eq!((low.len(), &low), (1, &high), "salt {salt}, {play:?}");
        assert!(pair.dials < 12, "{} dials, salt {salt}", pair.dials);
        handed_over += usize::from(pair.most == 2);
        crowded += usize::from(pair.wires.len() > 2);
    }
    assert!(sent > 500_000, "{sent} were sent");
    assert!(
        handed_over > 100 && crowded > 100,
        "{handed_over} had two links, {crowded} dialed more"
    );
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
            late_ms: 0,
            apart_ms: 0,
            fixed: [salt % 2 == 0; 2],
            fast_contacts: false,
            starts_first: 1,
            bits_per_s: Some(9_600),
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
        assert_eq!(pair.lost(), 0, "salt {salt}, {play:?}");
        assert_eq!(pair.most, 2, "salt {salt}, {play:?}");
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
