//! The profiles of docs/adr/0023, Conditions and load, by name, and what a player
//! needs of them beyond [`Scenario::timeline`]: the stalls to play, and the
//! condition to record at the start of a run.
//!
//! Every profile shapes both directions of every link of the topology alike.
//!
//! - `clear`: the control, links as the radio gives them unshaped.
//! - `limited-9k6`, `limited-64k`: 9 600 and 64 000 bit/s, with
//!   [`waiting_bytes`] of the radio's own buffer.
//! - `disrupted-250ms`, `disrupted-1s`: 250 ms and 1 s of delay, varying by a fifth
//!   either way, and one stall of every link both ways at [`STALL_AT`]: 2 s, below
//!   the dead interval of 4 s, and 8 s, above it.
//! - `intermittent-5-30`, `intermittent-30-300`: every link in range for the first
//!   5 s of every 30 s, and the first 30 s of every 300 s, from the start.
//! - `denied-120s`, `denied-10min`: every link out of range from [`GAP_FROM`] for
//!   120 s and for 600 s, both longer than the 60 s grace period, then in range.
//!
//! `denied-heard`, a pair that hears each other's beacons and cannot open a channel,
//! is in [`MISSING`]: the radio has no way to give it, and its players link nodes
//! statically, without beacons.
//!
//! Two profiles only the netns run plays ([`NETNS_ONLY`], docs/adr/0031), as the
//! radio never loses what a link carries and the in-process run sends no beacon:
//!
//! - `lossy-100ms`: 100 ms of delay varying by a fifth, and 10% of the packets lost
//!   each way, whatever they carry (docs/adr/0019, L7).
//! - `beacon-loss-50`: half the beacons lost each way, and nothing else
//!   (docs/adr/0019, L8).

use super::scenario::{Contact, FAULT_AT, Profile, Scenario, Shape, Stall};
use super::transcript::{Mark, Millis, Record, What};

/// Every profile a run plays, the control first.
pub(crate) const PROFILES: [&str; 9] = [
    "clear",
    "limited-9k6",
    "limited-64k",
    "disrupted-250ms",
    "disrupted-1s",
    "intermittent-5-30",
    "intermittent-30-300",
    "denied-120s",
    "denied-10min",
];

/// The profiles of docs/adr/0023 that no player gives yet.
pub(crate) const MISSING: [&str; 1] = ["denied-heard"];

/// The profiles only the netns run plays: the loss of L7 and the lost beacons of L8
/// (docs/adr/0031). The in-process player refuses them.
pub(crate) const NETNS_ONLY: [&str; 2] = ["lossy-100ms", "beacon-loss-50"];

/// When the stall of a disrupted profile starts: once the links of the line are up
/// and the first tasks of the load are under way (the first is created at 10.75 s),
/// and early enough that the run settles after it.
pub(crate) const STALL_AT: Millis = 40_000;

/// When the partition of a denied profile starts: after the first tasks of the load,
/// so tasks are in flight when it starts.
pub(crate) const GAP_FROM: Millis = 30_000;

/// How long a run goes on after the last fault of its profile: the time the checkers
/// give links and routes to settle (45 s) and a sample to show it, rounded up.
pub(crate) const AFTER: Millis = 90_000;

/// The bytes the radio holds, sent and not yet received, on a channel of a link of
/// `rate_bps`: one second of air time. The point is that the radio's own buffer can
/// never hold a frame back for longer than a second, well inside the dead interval
/// of 4 s, so a sender faster than the link waits after a second's worth, which
/// fills the runtime's writer queue above the radio (docs/adr/0019, L4 to L6). A
/// buffer of no bytes would make the radio a pipe with no room, and an unbounded one
/// would hide the writer queue.
pub(crate) fn waiting_bytes(rate_bps: u64) -> usize {
    usize::try_from(rate_bps / 8).unwrap_or(usize::MAX).max(1)
}

/// The profile named `name`, or `None` for a name no player gives.
pub(crate) fn named(name: &str) -> Option<Profile> {
    let profile = match name {
        "clear" => Profile::clear(),
        "limited-9k6" => limited(name, 9_600),
        "limited-64k" => limited(name, 64_000),
        "disrupted-250ms" => disrupted(name, 250, 2_000),
        "disrupted-1s" => disrupted(name, 1_000, 8_000),
        "intermittent-5-30" => intermittent(name, 5_000, 30_000),
        "intermittent-30-300" => intermittent(name, 30_000, 300_000),
        "denied-120s" => denied(name, 120_000),
        "denied-10min" => denied(name, 600_000),
        "lossy-100ms" => lossy(name, 100, 100),
        "beacon-loss-50" => beacons_lost(name, 500),
        _ => return None,
    };
    Some(profile)
}

/// Links of `rate_bps` each way, in range all the time.
pub(crate) fn limited(name: &str, rate_bps: u64) -> Profile {
    let shape = Shape {
        rate_bps: Some(rate_bps),
        queue_bytes: Some(waiting_bytes(rate_bps)),
        ..Shape::default()
    };
    Profile {
        name: name.into(),
        forward: shape.clone(),
        back: shape,
        contact: Contact::Always,
    }
}

/// Links late by `delay` each way, varying by a fifth of it, stalled once for `stall`
/// at [`STALL_AT`].
pub(crate) fn disrupted(name: &str, delay: Millis, stall: Millis) -> Profile {
    let shape = Shape {
        delay,
        jitter: delay / 5,
        stalls: vec![Stall {
            at: STALL_AT,
            length: stall,
        }],
        ..Shape::default()
    };
    Profile {
        name: name.into(),
        forward: shape.clone(),
        back: shape,
        contact: Contact::Always,
    }
}

/// Links late by `delay` each way, varying by a fifth of it, that lose
/// `loss_permille` of their packets each way.
pub(crate) fn lossy(name: &str, delay: Millis, loss_permille: u16) -> Profile {
    let shape = Shape {
        delay,
        jitter: delay / 5,
        loss_permille,
        ..Shape::default()
    };
    Profile {
        name: name.into(),
        forward: shape.clone(),
        back: shape,
        contact: Contact::Always,
    }
}

/// Links that lose `permille` of the beacons each way and nothing else.
pub(crate) fn beacons_lost(name: &str, permille: u16) -> Profile {
    let shape = Shape {
        beacon_loss_permille: permille,
        ..Shape::default()
    };
    Profile {
        name: name.into(),
        forward: shape.clone(),
        back: shape,
        contact: Contact::Always,
    }
}

/// Links in range for `up` at the start of every `period`.
pub(crate) fn intermittent(name: &str, up: Millis, period: Millis) -> Profile {
    Profile {
        name: name.into(),
        contact: Contact::Periodic { up, period },
        ..Profile::clear()
    }
}

/// Links out of range from [`GAP_FROM`] for `length`.
pub(crate) fn denied(name: &str, length: Millis) -> Profile {
    Profile {
        name: name.into(),
        contact: Contact::Gap {
            from: GAP_FROM,
            length,
        },
        ..Profile::clear()
    }
}

/// When the profile's own faults are over, and the links stay as they are: the end
/// of its last stall or partition. A periodic contact never is, and gives `None`.
pub(crate) fn quiet_from(profile: &Profile) -> Option<Millis> {
    let stalls = profile
        .forward
        .stalls
        .iter()
        .chain(&profile.back.stalls)
        .map(|s| s.at + s.length)
        .max()
        .unwrap_or(0);
    match profile.contact {
        Contact::Always => Some(stalls),
        Contact::Gap { from, length } => Some(stalls.max(from + length)),
        Contact::Periodic { .. } => None,
    }
}

/// How long a run of the loads lasts on `profile`, at least `least`: [`AFTER`] past
/// the profile's last fault, and for a periodic contact a whole number of periods,
/// so the contact's last change falls at the end of the run and not past it.
pub(crate) fn duration(profile: &Profile, least: Millis) -> Millis {
    match profile.contact {
        Contact::Periodic { period, .. } if period > 0 => least.div_ceil(period) * period,
        _ => least.max(quiet_from(profile).unwrap_or(0) + AFTER),
    }
}

/// A stall a player gives: from `at`, what `from` sends to `to` stalls for `length`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StallStep {
    pub(crate) at: Millis,
    pub(crate) from: usize,
    pub(crate) to: usize,
    pub(crate) length: Millis,
}

/// The stalls of `profile` on the links of `scenario`, in order of time, off the
/// protocol's timer grid as every fault is ([`FAULT_AT`]). Those that would start
/// after the end of the run are left out.
pub(crate) fn stalls(scenario: &Scenario, profile: &Profile) -> Vec<StallStep> {
    let mut steps = Vec::new();
    for &(a, b) in &scenario.links {
        for (from, to, shape) in [(a, b, &profile.forward), (b, a, &profile.back)] {
            for stall in &shape.stalls {
                if stall.at < scenario.duration {
                    steps.push(StallStep {
                        at: stall.at + FAULT_AT,
                        from,
                        to,
                        length: stall.length,
                    });
                }
            }
        }
    }
    steps.sort_by_key(|s| s.at);
    steps
}

/// The rate of the profile's links in bit/s, the lower of the two directions, if
/// it limits them.
pub(crate) fn rate_bps(profile: &Profile) -> Option<u64> {
    match (profile.forward.rate_bps, profile.back.rate_bps) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The bits per second of entity bodies that the busiest direction of a link of
/// `scenario` carries, if every node's publishes reach every subscriber over the
/// line: the publishers on one side of the link, each body once per publish.
pub(crate) fn payload_bps(scenario: &Scenario) -> u64 {
    let per_node: Vec<u64> = scenario
        .plans
        .iter()
        .map(|plan| {
            plan.publish
                .iter()
                .filter_map(|p| {
                    let every = p.every.filter(|&e| e > 0)?;
                    let bytes = u64::try_from(p.size).unwrap_or(u64::MAX);
                    Some(bytes * 8 * 1_000 / every)
                })
                .sum()
        })
        .collect();
    (1..per_node.len())
        .map(|cut| {
            let (left, right) = per_node.split_at(cut);
            left.iter().sum::<u64>().max(right.iter().sum())
        })
        .max()
        .unwrap_or(0)
}

/// How many times its bodies a load costs on a link: every frame carries the
/// entity's id, kind and version, the messaging header and a TLS record, and the
/// Hellos, LSAs and task requests of the load share the link. A declared figure,
/// not a measurement; it decides only which loads count as above a link.
pub(crate) const OVERHEAD: u64 = 2;

/// How often the load of `scenario` publishes an entity: the longest interval of
/// any of its republished entities, or `None` when none is republished.
pub(crate) fn publish_every(scenario: &Scenario) -> Option<Millis> {
    scenario
        .plans
        .iter()
        .flat_map(|plan| plan.publish.iter())
        .filter_map(|p| p.every.filter(|&e| e > 0))
        .max()
}

/// The condition of a run of `scenario` under the load named `load` on `profile`,
/// as the record a player puts first in the transcript. The load is above what a
/// link carries when its bodies, times [`OVERHEAD`], exceed the link's rate: so the
/// nominal load is above 9 600 bit/s and the light one below it (docs/adr/0023).
/// The delay and the losses are the worse of the two directions.
pub(crate) fn condition(scenario: &Scenario, profile: &Profile, load: &str) -> Record {
    let rate = rate_bps(profile);
    let (forward, back) = (&profile.forward, &profile.back);
    Record {
        at: 0,
        node: 0,
        what: What::Mark(Mark::Condition {
            profile: profile.name.clone(),
            rate_bps: rate,
            load: load.into(),
            over: rate.is_some_and(|r| payload_bps(scenario) * OVERHEAD > r),
            delay: forward.delay.max(back.delay),
            every: publish_every(scenario),
            loss_permille: forward.loss_permille.max(back.loss_permille),
            beacon_loss_permille: forward.beacon_loss_permille.max(back.beacon_loss_permille),
        }),
    }
}

#[test]
fn every_profile_has_its_figures_and_the_nominal_load_is_above_only_9k6() {
    for name in PROFILES {
        let profile = named(name).map(|p| p.name);
        assert_eq!(profile.as_deref(), Some(name));
    }
    assert!(MISSING.iter().all(|name| named(name).is_none()));
    for name in NETNS_ONLY {
        assert!(!PROFILES.contains(&name), "{name}");
        assert_eq!(named(name).map(|p| p.name).as_deref(), Some(name));
    }
    let nominal = Scenario::nominal("n", 1, 120_000);
    let light = Scenario::light("l", 1, 120_000);
    assert_eq!(payload_bps(&nominal), 6_400);
    assert_eq!(payload_bps(&light), 640);
    let over = |scenario: &Scenario, name: &str| {
        let profile = named(name).unwrap_or_else(Profile::clear);
        matches!(
            condition(scenario, &profile, "x").what,
            What::Mark(Mark::Condition { over: true, .. })
        )
    };
    assert!(over(&nominal, "limited-9k6"));
    assert!(!over(&light, "limited-9k6"));
    assert!(!over(&nominal, "limited-64k"));
    assert!(!over(&nominal, "clear"));
    assert_eq!(waiting_bytes(9_600), 1_200);
    assert_eq!(waiting_bytes(64_000), 8_000);
}

#[test]
fn a_stall_plays_on_every_link_both_ways_and_runs_last_past_the_faults() {
    let Some(profile) = named("disrupted-1s") else {
        panic!("disrupted-1s is a profile");
    };
    let scenario = Scenario::nominal("n", 1, duration(&profile, 120_000));
    assert_eq!(scenario.duration, 138_000);
    let steps = stalls(&scenario, &profile);
    assert_eq!(steps.len(), 8);
    assert!(
        steps
            .iter()
            .all(|s| s.at == STALL_AT + FAULT_AT && s.length == 8_000)
    );
    let periodic = named("intermittent-30-300").unwrap_or_else(Profile::clear);
    assert_eq!(duration(&periodic, 400_000), 600_000);
    assert_eq!(quiet_from(&periodic), None);
    let denied = named("denied-10min").unwrap_or_else(Profile::clear);
    assert_eq!(duration(&denied, 120_000), 720_000);
}
