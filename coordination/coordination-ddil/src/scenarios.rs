use super::profiles::{self, quiet_from};
use super::scenario::{Contact, Creation, Fault, FaultKind, Profile, Publish, Scenario, entity_of};
use super::transcript::{Millis, Work};

pub const SCENARIOS: [&str; 6] = [
    "nominal",
    "light",
    "partition-30s",
    "partition-120s",
    "restart",
    "shared-id",
];

pub(crate) fn offset(profile: &Profile) -> Millis {
    quiet_from(profile).unwrap_or(0).div_ceil(10_000) * 10_000
}

fn across(at: Millis, lifetime: Millis, work: Option<Work>) -> Creation {
    Creation {
        at,
        node: 1,
        assignee: entity_of(4),
        size: 100,
        lifetime,
        work,
        cancel_after: None,
    }
}

#[must_use]
pub fn named(name: &str, profile: &Profile, seed: u64) -> Option<(Scenario, &'static str)> {
    let o = offset(profile);
    let nominal =
        |least: Millis| Scenario::nominal(name, seed, profiles::duration(profile, o + least));
    let fault = |at: Millis, kind: FaultKind| Fault { at: o + at, kind };
    let middle_out = |scenario: &mut Scenario, length: Millis| {
        scenario
            .faults
            .push(fault(30_000, FaultKind::OutOfRange(2, 3)));
        scenario
            .faults
            .push(fault(30_000 + length, FaultKind::InRange(2, 3)));
    };
    let scenario = match name {
        "nominal" => Scenario::nominal(name, seed, profiles::duration(profile, 120_000)),
        "light" => {
            let light = Scenario::light(name, seed, profiles::duration(profile, 240_000));
            return Some((light, "light"));
        }
        "partition-30s" => {
            let mut scenario = nominal(130_000);
            middle_out(&mut scenario, 30_000);
            scenario.creations.push(across(o + 37_750, 60_000, None));
            scenario
        }
        "partition-120s" => {
            let mut scenario = nominal(220_000);
            middle_out(&mut scenario, 120_000);
            let slow = Work {
                reports: 30,
                every: 10_000,
            };
            scenario
                .creations
                .push(across(o + 25_750, 300_000, Some(slow)));
            scenario.creations.push(across(o + 37_750, 300_000, None));
            scenario
        }
        "restart" => {
            let mut scenario = nominal(130_000);
            scenario.faults.push(fault(40_000, FaultKind::Stop(3)));
            scenario.faults.push(fault(60_000, FaultKind::Start(3)));
            let running = Creation {
                at: o + 30_750,
                node: 1,
                assignee: entity_of(3),
                size: 100,
                lifetime: 60_000,
                work: Some(Work {
                    reports: 20,
                    every: 5_000,
                }),
                cancel_after: None,
            };
            scenario.creations.push(running.clone());
            scenario.creations.push(Creation {
                at: o + 85_750,
                work: None,
                ..running.clone()
            });
            if let Contact::Periodic { up, period } = profile.contact
                && period + up / 2 < 40_000
            {
                scenario.creations.push(Creation {
                    at: o + period + up / 2,
                    ..running
                });
            }
            scenario
        }
        "shared-id" => {
            let mut scenario = nominal(90_000);
            if let Some(plan) = scenario.plans.get_mut(1) {
                plan.subscribe = vec![entity_of(0), entity_of(2)];
            }
            if let Some(plan) = scenario.plans.get_mut(4) {
                plan.publish.push(Publish {
                    entity: entity_of(0),
                    size: 200,
                    lifetime: 10_000,
                    from: 450,
                    every: Some(1_000),
                });
            }
            scenario
        }
        _ => return None,
    };
    Some((scenario, "nominal"))
}

#[test]
fn every_scenario_lasts_past_its_faults_on_every_profile() {
    for profile in profiles::PROFILES.iter().filter_map(|p| profiles::named(p)) {
        for name in SCENARIOS {
            let Some((scenario, _)) = named(name, &profile, 1) else {
                panic!("{name} is a scenario");
            };
            let last = scenario.faults.iter().map(|f| f.at).max().unwrap_or(0);
            assert!(
                scenario.duration >= last + 45_000,
                "{name} on {} ends at {} ms, {last} ms the last fault",
                profile.name,
                scenario.duration
            );
        }
    }
    assert!(named("other", &Profile::clear(), 1).is_none());
    let Some((partition, _)) = named("partition-30s", &Profile::clear(), 2) else {
        panic!("partition-30s is a scenario");
    };
    assert_eq!(
        partition.faults.first().map(|f| (f.at, f.kind)),
        Some((30_000, FaultKind::OutOfRange(2, 3)))
    );
    assert_eq!(partition.duration, 130_000);
}
