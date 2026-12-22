use messaging_sim::{Config, Event, PeeringConfig, Reception, Sim};
use std::num::NonZeroU64;
type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn pair() -> Result<(Sim, usize)> {
    let mut s = Sim::with_peering(44, 2, Config::default(), PeeringConfig::default())?;
    let air = s.add_radio(87, NonZeroU64::new(1_000_000).ok_or("rate")?, 0);
    s.set_in_range(air, 0, 1, true);
    s.attach(0, air);
    s.attach(1, air);
    s.run_for(6000)?;
    s.check_routes()?;
    assert_eq!(s.components().len(), 1);
    Ok((s, air))
}

fn received(s: &mut Sim, node: usize) -> usize {
    std::iter::from_fn(|| s.poll_event(node))
        .filter(|e| matches!(e, Event::Notification { .. }))
        .count()
}

#[test]
fn directional_loss_blocks_only_the_selected_direction_and_counts_attempts() -> Result {
    let (mut s, air) = pair()?;
    s.set_reception(air, 0, 1, Reception::new(0, 2, 100)?)?;
    s.notify(0, 1, None, b"a")?;
    s.notify(1, 0, None, b"b")?;
    s.run_for(100)?;
    assert_eq!(received(&mut s, 0), 1);
    assert_eq!(received(&mut s, 1), 0);
    let t = s.traffic(air).ok_or("medium")?;
    assert!(t.control_bytes > 0 && t.application_bytes > 0 && t.lost > 0);
    assert!(Reception::new(1001, 2, 100).is_err());
    Ok(())
}

#[test]
fn seeded_fading_and_airtime_are_repeatable() -> Result {
    let play = || -> Result<_> {
        let (mut s, air) = pair()?;
        s.set_reception(air, 0, 1, Reception::new(600, 30, 100)?)?;
        for i in 0..80 {
            s.notify(0, 1, None, &[i; 500])?;
        }
        s.run_for(25)?;
        assert_eq!(received(&mut s, 1), 0);
        s.run_for(100)?;
        let n = received(&mut s, 1);
        assert!((20..70).contains(&n));
        Ok((s.traffic(air), s.events(1).to_vec()))
    };
    assert_eq!(play()?, play()?);
    Ok(())
}

#[test]
fn a_receiver_and_sender_share_airtime_and_queue_delay_is_bounded() -> Result {
    let (mut s, air) = pair()?;
    s.set_reception(air, 0, 1, Reception::new(1000, 2, 1)?)?;
    for _ in 0..10 {
        s.notify(0, 1, None, &[1; 500])?;
    }
    s.notify(1, 0, None, b"short")?;
    s.run_for(200)?;
    let t = s.traffic(air).ok_or("medium")?;
    assert!(t.congested > 0);
    assert_eq!(received(&mut s, 0), 0);
    assert_eq!(received(&mut s, 1), 2);
    s.notify(1, 0, None, b"recovered")?;
    s.run_for(25)?;
    assert_eq!(received(&mut s, 0), 1);
    Ok(())
}

#[test]
fn airtime_accounts_for_rate_retries_and_failed_frames() -> Result {
    let mut s = Sim::with_peering(12, 2, Config::default(), PeeringConfig::default())?;
    let air = s.add_radio(71, NonZeroU64::new(1_000_000).ok_or("rate")?, 2);
    s.set_in_range(air, 0, 1, true);
    s.attach(0, air);
    s.attach(1, air);
    s.run_for(6000)?;
    let initial = s.traffic(air).ok_or("radio")?;
    assert!(initial.control_micros > 0);
    s.notify(0, 1, None, b"sample")?;
    s.run_for(10)?;
    let once = s.traffic(air).ok_or("radio")?;
    assert_eq!(once.application_micros, once.application_bytes);
    assert_eq!(once.application_frames, 1);
    s.set_reception(air, 0, 1, Reception::new(0, 2, 25)?)?;
    s.notify(0, 1, None, b"sample")?;
    s.run_for(10)?;
    let failed = s.traffic(air).ok_or("radio")?;
    assert_eq!(failed.application_frames, 2);
    assert_eq!(failed.application_lost, 1);
    assert_eq!(failed.application_bytes, once.application_bytes * 4);
    assert_eq!(failed.application_micros, once.application_bytes * 13);
    assert_eq!(received(&mut s, 1), 1);
    Ok(())
}

fn pending_reception() -> Result<(Sim, usize)> {
    let mut s = Sim::new(77, 4, Config::default())?;
    let air = s.add_radio(19, NonZeroU64::new(1_000_000).ok_or("rate")?, 0);
    for i in 0..4 {
        s.attach(i, air);
        for j in 0..i {
            s.set_in_range(air, i, j, true);
        }
    }
    s.run_for(6000)?;
    s.check_routes()?;
    assert_eq!(s.up_links().len(), 6);
    s.set_reception(air, 0, 1, Reception::new(1000, 2, 1)?)?;
    s.notify(0, 1, None, &[0; 700])?;
    s.notify(0, 2, None, b"after the long transmission")?;
    s.run_for(1)?;
    Ok((s, air))
}

#[test]
fn a_future_reception_leaves_time_for_a_shorter_transmission_before_it() -> Result {
    let (mut s, _) = pending_reception()?;
    s.notify(2, 3, None, b"both radios are free now")?;
    s.run_for(10)?;
    assert_eq!(received(&mut s, 1), 0);
    assert_eq!(received(&mut s, 2), 0);
    assert_eq!(received(&mut s, 3), 1);
    s.run_for(100)?;
    assert_eq!(received(&mut s, 1), 1);
    assert_eq!(received(&mut s, 2), 1);
    assert_eq!(received(&mut s, 3), 0);
    Ok(())
}

#[test]
fn another_sender_can_use_the_idle_receiver_before_its_reservation() -> Result {
    let (mut s, _) = pending_reception()?;
    s.notify(3, 2, None, b"early")?;
    s.run_for(10)?;
    assert_eq!(received(&mut s, 2), 1);
    s.run_for(100)?;
    assert_eq!(received(&mut s, 2), 1);
    Ok(())
}

#[test]
fn transmissions_that_would_overlap_a_reservation_wait_for_it() -> Result {
    for (from, to) in [(2, 3), (3, 2)] {
        let (mut s, air) = pending_reception()?;
        s.set_reception(air, from, to, Reception::new(1000, 2, 1)?)?;
        s.notify(from, to, None, &[2; 800])?;
        s.run_for(100)?;
        assert_eq!(received(&mut s, 1), 1);
        assert_eq!(received(&mut s, 2), 1);
        assert_eq!(received(&mut s, 3), 0);
        s.run_for(100)?;
        assert_eq!(received(&mut s, to), 1);
    }
    Ok(())
}
