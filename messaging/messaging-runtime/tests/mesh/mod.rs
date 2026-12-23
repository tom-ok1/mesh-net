//! A mesh of runtimes over the in-memory net that dial each other at static
//! addresses, turned by one [`Running`], and what the tests of such a mesh share.

use std::sync::{Arc, Mutex};

use messaging_link::NoBeacon;
use messaging_proto::{Config, PeeringConfig};
use messaging_runtime::{LinkRuntime, RuntimeConfig};
use messaging_wire::NodeId;
use model::{Pattern, Topic};
use model_testkit::running::{Running, Source};

use crate::net::{MESH_PROTO, MemTransport, Net, Nodes, Place, TestResult, seeds};

#[derive(Debug)]
pub struct Mesh {
    pub running: Running,
    pub ids: Vec<NodeId>,
    pub net: Arc<Mutex<Net>>,
}

/// What a node of a [`Mesh`] is built from, so that a test can start it again.
#[derive(Debug)]
pub struct Plan {
    pub nodes: Nodes,
    pub config: Config,
    pub neighbours: PeeringConfig,
    pub runtime: RuntimeConfig,
    pub dials: Vec<(usize, usize)>,
}

impl Plan {
    /// Node `i` in its run `run`, on a fresh transport that takes over its inbound
    /// links.
    pub fn runtime(
        &self,
        i: usize,
        run: u64,
    ) -> TestResult<LinkRuntime<MemTransport, NoBeacon<Place>>> {
        let transport = self.nodes.transport(i)?;
        let core = self.nodes.core(i, run, 1, self.config, self.neighbours)?;
        let dial = self
            .dials
            .iter()
            .filter(|(from, _)| *from == i)
            .map(|(_, to)| *to);
        let (runtime, _) = LinkRuntime::new(
            core,
            transport,
            NoBeacon::default(),
            seeds(dial),
            self.runtime,
        );
        Ok(runtime)
    }
}

/// The first backoff of a node of a [`Mesh`] before it dials a lost static address
/// again.
pub const REDIAL_AFTER_MS: u64 = 200;

#[must_use]
pub fn mesh_peering() -> PeeringConfig {
    PeeringConfig {
        backoff_min_ms: REDIAL_AFTER_MS,
        ..PeeringConfig::default()
    }
}

pub fn mesh(n: usize, dials: &[(usize, usize)]) -> TestResult<Mesh> {
    mesh_of(n, dials, MESH_PROTO)
}

pub fn mesh_of(n: usize, dials: &[(usize, usize)], config: Config) -> TestResult<Mesh> {
    mesh_on(n, dials, config, mesh_peering())
}

pub fn mesh_on(
    n: usize,
    dials: &[(usize, usize)],
    config: Config,
    neighbours: PeeringConfig,
) -> TestResult<Mesh> {
    let nodes = Nodes::new(n)?;
    let ids = nodes.ids.clone();
    let net = Arc::clone(&nodes.net);
    let plan = Plan {
        nodes,
        config,
        neighbours,
        runtime: RuntimeConfig::default(),
        dials: dials.to_vec(),
    };
    let mut running = Running::default();
    for i in 0..n {
        running.start(Box::new(plan.runtime(i, u64::try_from(i)?)?));
    }
    Ok(Mesh { running, ids, net })
}

#[must_use]
pub fn published(origin: NodeId, topic: &Topic) -> Source {
    Source::Published {
        origin,
        topic: topic.clone(),
    }
}

pub fn pattern(text: &str) -> Result<Pattern, messaging_wire::CapacityError> {
    text.parse()
}
