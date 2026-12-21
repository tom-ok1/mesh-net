//! Run with `cargo test --release -p messaging-sim --test mobility --test field hundred_nodes_compare -- --nocapture`.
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
    flows: BTreeMap<String, Counts>,
    repairs: Vec<u64>,
    settled: u64,
    control: Option<u64>,
}

impl Totals {
    fn add(&mut self, sample: Sample) {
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

fn matrix(
    seeds: &[u64],
    mut trial: impl FnMut(u64, PeeringConfig) -> Result<Sample>,
) -> Result<BTreeMap<Topology, Totals>> {
    let mut summaries = BTreeMap::<Topology, Totals>::new();
    let mut failures = Vec::new();
    for &seed in seeds {
        let mut reference = None;
        for &topology in Topology::ALL {
            let sample = match trial(seed, profile(topology)) {
                Ok(sample) => sample,
                Err(error) => {
                    failures.push(format!("seed {seed} {topology:?}: {error}"));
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
                failures.push(format!(
                    "seed {seed} {topology:?}: mismatched workload {inputs:?} vs {expected:?}"
                ));
            }
            summaries.entry(topology).or_default().add(sample);
        }
    }
    if !failures.is_empty() {
        return Err(format!("{failures:?}").into());
    }
    Ok(summaries)
}

pub(super) fn compare(
    scenario: &str,
    seeds: &[u64],
    trial: impl FnMut(u64, PeeringConfig) -> Result<Sample>,
) -> Result {
    let summaries = matrix(seeds, trial).map_err(|error| format!("{scenario}: {error}"))?;
    let n = u64::try_from(seeds.len())?;
    for (policy, totals) in summaries {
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
            std::io::stderr(),
            "{key} mean_repair_p95_ms={repair:?} repaired_runs={} mean_settled_ms={} mean_control_bytes={:?}",
            totals.repairs.len(),
            totals.settled / n,
            totals.control.map(|bytes| bytes / n)
        )?;
        for (flow, c) in totals.flows {
            let rate = (c.timely * 10000).checked_div(c.connected);
            writeln!(
                std::io::stderr(),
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
fn unmatched_workloads_fail_even_when_the_pooled_counts_match() {
    let result = matrix(&[3, 7], |seed, config| {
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
    let summaries = matrix(&[3, 7], |seed, config| {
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
