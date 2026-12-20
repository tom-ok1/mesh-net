//! Run with `cargo test --release -p messaging-sim --test mobility --test field hundred_nodes_compare -- --nocapture`.
use super::Result;
use messaging_sim::{PeeringConfig, Topology};

pub(super) fn profile(topology: Topology) -> PeeringConfig {
    PeeringConfig {
        topology,
        fast_contacts: true,
        ..PeeringConfig::default()
    }
}

pub(super) fn compare<T: Eq + std::fmt::Debug>(
    seed: u64,
    trial: impl Fn(u64, PeeringConfig) -> Result<T>,
) -> Result {
    let mut reference = None;
    let mut failures = Vec::new();
    for topology in [Topology::FullMesh, Topology::Fixed, Topology::Adaptive] {
        match trial(seed, profile(topology)) {
            Ok(inputs) => {
                if let Some(expected) = &reference {
                    if expected != &inputs {
                        failures.push(format!(
                            "{topology:?}: mismatched workload {inputs:?} vs {expected:?}"
                        ));
                    }
                } else {
                    reference = Some(inputs);
                }
            }
            Err(error) => failures.push(format!("{topology:?}: {error}")),
        }
    }
    if !failures.is_empty() {
        return Err(format!("seed {seed}: {failures:?}").into());
    }
    Ok(())
}
