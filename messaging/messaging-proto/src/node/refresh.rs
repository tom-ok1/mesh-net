use crate::{Config, SplitMix64, Time};
use messaging_wire::NodeId;

#[derive(Debug)]
pub(super) struct Refresh {
    period: u64,
    hold: u64,
    phase: u64,
}

impl Refresh {
    pub(super) fn new(config: Config, id: NodeId, now: Time, started_ms: u64) -> Self {
        let period = config.lsa_refresh_ms;
        let offset = SplitMix64::new(u64::from(id.as_raw())).jittered(period);
        let phase = (now.as_millis() % period + period + offset - started_ms % period) % period;
        Self {
            period,
            hold: config.lsa_holddown_ms,
            phase,
        }
    }

    pub(super) fn next(&self, now: Time) -> Time {
        let age = (now.as_millis() % self.period + self.period - self.phase) % self.period;
        let until_slot = self.period - age;
        let wait = if until_slot < self.period.div_ceil(2) {
            (until_slot + self.period).div_ceil(2)
        } else {
            until_slot
        };
        now.plus_millis(wait.max(self.hold))
    }
}

#[cfg(test)]
mod tests {
    use super::Refresh;
    use crate::{Config, Time};
    use messaging_wire::NodeId;
    use proptest::prelude::*;
    use std::collections::BTreeSet;

    #[test]
    fn different_nodes_spread_their_renewals() {
        let config = Config::default();
        let at = Time::from_millis(60_000);
        let renewals: BTreeSet<_> = (0..100)
            .map(|id| Refresh::new(config, NodeId::from_raw(id), Time::ZERO, 0).next(at))
            .collect();
        assert!(renewals.len() > 1);
        assert!(
            renewals
                .iter()
                .all(|t| { (15_000..30_000).contains(&t.millis_since(at)) })
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 512,
            rng_seed: proptest::test_runner::RngSeed::Fixed(9981),
            ..ProptestConfig::default()
        })]
        #[test]
        fn an_idle_refresh_is_bounded_and_returns_to_a_regular_cadence(
            period in 1_u64..=u64::from(u32::MAX),
            hold in any::<u32>(),
            id in any::<u16>(),
            started in any::<u64>(),
            now_ms in 0_u64..=u64::MAX / 2,
            elapsed in any::<u32>(),
        ) {
            let config = Config {
                lsa_refresh_ms: period,
                lsa_holddown_ms: u64::from(hold).min(period - 1),
                ..Config::default()
            };
            let start = Time::from_millis(now_ms);
            let node = NodeId::from_raw(id);
            let clock = Refresh::new(config, node, start, started);
            let local = Refresh::new(config, node, Time::ZERO, started);
            let mut at = start.plus_millis(u64::from(elapsed));
            for step in 0..4 {
                let next = clock.next(at);
                let gap = next.millis_since(at);
                prop_assert!(gap >= config.lsa_holddown_ms);
                prop_assert!((period.div_ceil(2)..=period).contains(&gap));
                let relative = Time::from_millis(at.millis_since(start));
                prop_assert_eq!(gap, local.next(relative).millis_since(relative));
                if config.lsa_holddown_ms <= period / 2 && step >= 2 {
                    prop_assert_eq!(gap, period);
                }
                at = next;
            }
        }
    }
}
