//! Run with `cargo test --release -p messaging-sim --benches benchmark:: -- --nocapture`.
use super::Result;
use messaging_sim::{PeeringConfig, Topology};
use std::collections::BTreeMap;
use std::io::Write;

pub(super) fn profile(topology: Topology) -> PeeringConfig {
    PeeringConfig {
        topology,
        fast_contacts: true,
        ..PeeringConfig::default()
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
pub(super) struct Counts {
    pub offered: u64,
    pub connected: u64,
    pub timely: u64,
}

pub(super) struct Sample {
    pub flows: BTreeMap<String, Counts>,
    pub repair_p95: Option<u64>,
    pub settled: u64,
    pub control: Option<u64>,
}

#[derive(Default)]
struct Totals {
    seeds: Vec<u64>,
    flows: BTreeMap<String, Counts>,
    repairs: Vec<u64>,
    settled: u64,
    control: Option<u64>,
}

impl Totals {
    fn add(&mut self, seed: u64, sample: Sample) {
        self.seeds.push(seed);
        self.repairs.extend(sample.repair_p95);
        self.settled += sample.settled;
        if let Some(bytes) = sample.control {
            *self.control.get_or_insert(0) += bytes;
        }
        for (flow, counts) in sample.flows {
            let total = self.flows.entry(flow).or_default();
            total.offered += counts.offered;
            total.connected += counts.connected;
            total.timely += counts.timely;
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Purpose {
    Regression,
    Benchmark,
}

fn matrix(
    purpose: Purpose,
    scenario: &str,
    seeds: &[u64],
    mut trial: impl FnMut(u64, PeeringConfig) -> Result<Sample>,
) -> Result<BTreeMap<Topology, Totals>> {
    let mut summaries = BTreeMap::<Topology, Totals>::new();
    let mut failures = Vec::new();
    let mut incomplete = 0;
    let mut mismatches = 0;
    let policies = match purpose {
        Purpose::Regression => &[Topology::FullMesh, Topology::Fixed, Topology::Adaptive][..],
        Purpose::Benchmark => Topology::ALL,
    };
    for &seed in seeds {
        let mut reference = None;
        let mut completed = Vec::new();
        let mut matched = true;
        for &topology in policies {
            let sample = match trial(seed, profile(topology)) {
                Ok(sample) => sample,
                Err(error) => {
                    let failure = format!(
                        "scenario={scenario} seed={seed} topology={} error={error}",
                        topology.name()
                    );
                    writeln!(std::io::stderr().lock(), "incomplete {failure}")?;
                    incomplete += 1;
                    if matches!(purpose, Purpose::Regression) {
                        failures.push(failure);
                    }
                    continue;
                }
            };
            let inputs: BTreeMap<_, _> = sample
                .flows
                .iter()
                .map(|(name, c)| (name.clone(), (c.offered, c.connected)))
                .collect();
            let expected = reference.get_or_insert_with(|| inputs.clone());
            if *expected != inputs {
                mismatches += 1;
                matched = false;
                failures.push(format!(
                    "seed {seed} {topology:?}: mismatched workload {inputs:?} vs {expected:?}"
                ));
            }
            completed.push((topology, sample));
        }
        if matched {
            for (topology, sample) in completed {
                summaries.entry(topology).or_default().add(seed, sample);
            }
        }
    }
    report(scenario, &summaries)?;
    writeln!(
        std::io::stderr().lock(),
        "trials scenario={scenario} attempted={} incomplete={incomplete} mismatches={mismatches}",
        seeds.len() * policies.len()
    )?;
    if !failures.is_empty() {
        return Err(format!("{failures:?}").into());
    }
    Ok(summaries)
}

pub(super) fn compare(
    purpose: Purpose,
    scenario: &str,
    seeds: &[u64],
    trial: impl FnMut(u64, PeeringConfig) -> Result<Sample>,
) -> Result {
    matrix(purpose, scenario, seeds, trial).map_err(|error| format!("{scenario}: {error}"))?;
    Ok(())
}

fn report(scenario: &str, summaries: &BTreeMap<Topology, Totals>) -> Result {
    for (policy, totals) in summaries {
        let seeds = &totals.seeds;
        let n = u64::try_from(seeds.len())?;
        let key = format!(
            "summary scenario={scenario} topology={} seeds={seeds:?}",
            policy.name()
        );
        let repair = totals
            .repairs
            .iter()
            .sum::<u64>()
            .checked_div(u64::try_from(totals.repairs.len())?);
        writeln!(
            std::io::stderr().lock(),
            "{key} mean_repair_p95_ms={repair:?} repaired_runs={} mean_settled_ms={} mean_control_bytes={:?}",
            totals.repairs.len(),
            totals.settled / n,
            totals.control.map(|bytes| bytes / n)
        )?;
        for (flow, c) in &totals.flows {
            let rate = (c.timely * 10000).checked_div(c.connected);
            writeln!(
                std::io::stderr().lock(),
                "{key} flow={flow} offered={} connected={} timely={} timely_basis_points={rate:?}",
                c.offered,
                c.connected,
                c.timely
            )?;
        }
    }
    Ok(())
}

#[test]
fn one_failed_policy_does_not_prevent_other_trials_or_pass_the_matrix() {
    let mut attempts = 0;
    let result = matrix(Purpose::Regression, "probe", &[3, 7], |seed, config| {
        attempts += 1;
        if seed == 3 && config.topology == Topology::Fixed {
            return Err("failed trial".into());
        }
        Ok(Sample {
            flows: BTreeMap::new(),
            repair_p95: None,
            settled: 0,
            control: None,
        })
    });
    assert_eq!(attempts, 6);
    assert!(result.is_err());
}

#[test]
fn unmatched_workloads_fail_even_when_the_pooled_counts_match() {
    let result = matrix(Purpose::Benchmark, "probe", &[3, 7], |seed, config| {
        let connected = if config.topology == Topology::Fixed {
            10 - seed
        } else {
            seed
        };
        Ok(Sample {
            flows: [(
                "probe".to_owned(),
                Counts {
                    offered: 10,
                    connected,
                    timely: 0,
                },
            )]
            .into(),
            repair_p95: None,
            settled: 0,
            control: None,
        })
    });
    assert!(result.is_err());
}

#[test]
fn every_registered_policy_runs_every_seed_and_pools_counts() -> Result {
    let mut visits = Vec::new();
    let summaries = matrix(Purpose::Benchmark, "probe", &[3, 7], |seed, config| {
        assert!(config.fast_contacts);
        visits.push((seed, config.topology));
        Ok(Sample {
            flows: [(
                "probe".to_owned(),
                Counts {
                    offered: seed,
                    connected: seed,
                    timely: 2,
                },
            )]
            .into(),
            repair_p95: (seed == 7).then_some(9),
            settled: seed,
            control: Some(seed * 2),
        })
    })?;
    assert_eq!(visits.len(), 2 * Topology::ALL.len());
    assert_eq!(summaries.len(), Topology::ALL.len());
    for &policy in Topology::ALL {
        for seed in [3, 7] {
            assert!(visits.contains(&(seed, policy)));
        }
        let totals = summaries.get(&policy).ok_or("missing policy")?;
        assert_eq!(
            totals.flows.get("probe"),
            Some(&Counts {
                offered: 10,
                connected: 10,
                timely: 4
            })
        );
        assert_eq!(totals.repairs, vec![9]);
        assert_eq!(totals.settled, 10);
        assert_eq!(totals.control, Some(20));
    }
    Ok(())
}

#[test]
fn incomplete_benchmark_excludes_only_the_failed_trial() -> Result {
    let totals = matrix(Purpose::Benchmark, "probe", &[3, 7], |seed, config| {
        if seed == 3 && config.topology == Topology::Fixed {
            return Err("event budget exhausted".into());
        }
        Ok(Sample {
            flows: BTreeMap::new(),
            repair_p95: None,
            settled: seed,
            control: None,
        })
    })?;
    assert_eq!(
        totals.get(&Topology::Fixed).ok_or("fixed missing")?.seeds,
        [7]
    );
    assert_eq!(
        totals
            .get(&Topology::FullMesh)
            .ok_or("full mesh missing")?
            .seeds,
        [3, 7]
    );
    Ok(())
}
