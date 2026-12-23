use std::time::Duration;

use coordination_ddil::player::{InProcess, Radio, RadioShape};
use coordination_node::{Messaging, MessagingStartError};
use messaging_link_memory::{Air, Shape};
use messaging_node::{MeshConfig, Raw, no_beacon};

struct Memory(Air);

impl Radio for Memory {
    fn set_shape(&self, from: usize, to: usize, shape: RadioShape) {
        let shape = Shape {
            delay: shape.delay,
            jitter: shape.jitter,
            rate_bps: shape.rate_bps,
            waiting_bytes: shape.waiting_bytes,
            ..Shape::default()
        };
        self.0.set_shape(from, to, shape);
    }

    fn set_range(&self, a: usize, b: usize, in_range: bool) {
        self.0.set_range(a, b, in_range);
    }

    fn stall(&self, from: usize, to: usize, length: Duration) {
        self.0.stall(from, to, length);
    }

    fn start(
        &self,
        node: usize,
        config: &MeshConfig,
        dial: Vec<usize>,
    ) -> Result<Box<dyn Messaging>, MessagingStartError> {
        let (transport, _) = self.0.radio(node);
        messaging_node::start(config, Raw(transport), dial, no_beacon).map(|started| started.node)
    }
}

pub(crate) fn in_process() -> InProcess {
    InProcess::new(|seed| Box::new(Memory(Air::with_seed(seed))))
}
