//! Synthetic reception curves, not measurements. The graph uses geometric
//! reach before random loss. Only the simulated radios see reception odds.
use super::{Case, Result, motion::Mover};
use messaging_sim::{Reception, Sim};
use std::collections::VecDeque;

#[derive(Debug)]
pub(super) struct Graph {
    edges: Vec<Vec<usize>>,
    pub(super) distance: Vec<Vec<usize>>,
    pub(super) groups: usize,
}

impl Graph {
    pub(super) fn new(n: usize) -> Self {
        Self {
            edges: vec![Vec::new(); n],
            distance: Vec::new(),
            groups: 0,
        }
    }
    pub(super) fn connected(&self, a: usize, b: usize) -> bool {
        self.distance
            .get(a)
            .and_then(|row| row.get(b))
            .is_some_and(|d| *d < usize::MAX)
    }
    // A relay candidate sits on a physical two-hop path between nodes
    // which cannot hear each other. The choice is independent of routing.
    pub(super) fn can_relay(&self, node: usize) -> bool {
        self.edges.get(node).is_some_and(|edges| {
            edges.iter().any(|&a| {
                edges
                    .iter()
                    .any(|&b| self.distance.get(a).and_then(|row| row.get(b)) == Some(&2))
            })
        })
    }

    fn rebuild(&mut self) {
        self.groups = 0;
        let n = self.edges.len();
        self.distance.clear();
        for a in 0..n {
            let mut row = vec![usize::MAX; n];
            let mut queue = VecDeque::from([(a, 0usize)]);
            if let Some(v) = row.get_mut(a) {
                *v = 0;
            }
            let mut first = a;
            while let Some((at, d)) = queue.pop_front() {
                first = first.min(at);
                for &to in self.edges.get(at).into_iter().flatten() {
                    if let Some(slot) = row.get_mut(to).filter(|x| **x == usize::MAX) {
                        *slot = d + 1;
                        queue.push_back((to, d + 1));
                    }
                }
            }
            self.groups += usize::from(a == first);
            self.distance.push(row);
        }
    }

    pub(super) fn update(
        &mut self,
        s: &mut Sim,
        air: usize,
        c: Case,
        nodes: &[Mover],
        tick: u32,
        quiet: bool,
    ) -> Result {
        let mut changed = self.distance.is_empty();
        for (i, node) in nodes.iter().enumerate() {
            for j in i + 1..s.len() {
                let remote = nodes.get(j);
                let p = node.pos;
                let q = remote.map_or(c.station(), |m| m.pos);
                let dist = p.distance(q) * 180. / c.range;
                let near =
                    dist < 220. && s.is_running(i) && s.is_running(j) && !c.walled(tick, p, q);
                if s.hears(air, i, j) != near {
                    s.set_in_range(air, i, j, near);
                    changed = true;
                    for (from, to) in [(i, j), (j, i)] {
                        let row = self.edges.get_mut(from).ok_or("invalid edge")?;
                        if near {
                            row.push(to);
                        } else {
                            row.retain(|k| *k != to);
                        }
                    }
                }
                if near {
                    for (from, to, src, target, angle) in [
                        (i, j, p, q, node.heading),
                        (j, i, q, p, remote.map_or(0., |m| m.heading)),
                    ] {
                        let profile = if quiet {
                            Reception::default()
                        } else {
                            let shadow = (src.x - c.side * 0.5) * (target.x - c.side * 0.5) < 0.
                                && src.z.min(target.z) < 45.
                                && tick % 300 < 45;
                            let behind = from < nodes.len()
                                && ((target.y - src.y).atan2(target.x - src.x) - angle).cos()
                                    < -0.85;
                            let burst =
                                (u64::from(tick) + u64::try_from(from)? * 137 + c.seed % 251) % 251
                                    < 3;
                            let quality = signal(dist, shadow, behind, burst, c.loss);
                            let (latency, percent) = if dist < 100. {
                                (2, 100)
                            } else if dist < 180. {
                                (4, 65)
                            } else {
                                (8, 35)
                            };
                            Reception::new(quality, latency, percent)?
                        };
                        s.set_reception(air, from, to, profile)?;
                    }
                }
            }
        }
        if changed {
            self.rebuild();
        }
        Ok(())
    }
}

pub(super) fn curve(dist: f64) -> u16 {
    if dist < 100. {
        999
    } else if dist < 150. {
        980
    } else if dist < 180. {
        900
    } else if dist < 200. {
        700
    } else if dist < 220. {
        300
    } else {
        0
    }
}

fn signal(distance: f64, shadow: bool, behind: bool, burst: bool, loss: u16) -> u16 {
    let mut quality = curve(distance);
    if shadow {
        quality = quality * 2 / 3;
    }
    if behind {
        quality = quality * 19 / 20;
    }
    if burst {
        quality /= 4;
    }
    quality.saturating_sub(loss)
}

#[test]
fn attenuation_reduces_reception_in_every_distance_band() {
    for (distance, normal, behind) in [
        (25., 999, 949),
        (100., 980, 931),
        (150., 900, 855),
        (180., 700, 665),
        (200., 300, 285),
        (220., 0, 0),
    ] {
        assert_eq!(signal(distance, false, false, false, 0), normal);
        assert_eq!(signal(distance, false, true, false, 0), behind);
        for (shadow, burst) in [(false, true), (true, false), (true, true)] {
            // Round after each stage, in transmission order.
            let base = if shadow {
                u32::from(normal) * 2 / 3
            } else {
                u32::from(normal)
            };
            let spread = if burst { 4 } else { 1 };
            assert_eq!(
                u32::from(signal(distance, shadow, false, burst, 0)),
                base / spread
            );
            let expected = base * 95 / 100 / spread;
            assert_eq!(
                u32::from(signal(distance, shadow, true, burst, 0)),
                expected
            );
            assert_eq!(
                u32::from(signal(distance, shadow, true, burst, 80)),
                expected.saturating_sub(80)
            );
        }
    }
}
