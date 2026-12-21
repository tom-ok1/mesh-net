use super::{
    Result,
    medium::Graph,
    trace::{self, Path},
};
use messaging_sim::{Sim, Time, Traffic};
use std::collections::BTreeSet;
use std::io::Write;

#[derive(Clone, Default)]
struct Last {
    first: Option<usize>,
    outage: Option<Time>,
}

#[derive(Default)]
pub(super) struct Metrics {
    routes: Vec<Last>,
    connected: trace::Counts,
    station: trace::Counts,
    uplinks: u64,
    disconnected: u64,
    stretch: f64,
    switches: u64,
    losses: u64,
    gains: u64,
    interrupted: u64,
    repairs: Vec<u64>,
    neighbors: Option<BTreeSet<(usize, usize)>>,
    changes: usize,
    pub(super) max_groups: usize,
}

impl Metrics {
    pub(super) fn sample(&mut self, s: &Sim, graph: &Graph) -> Result {
        let n = s.len();
        self.max_groups = self.max_groups.max(graph.groups);
        self.routes.resize(n * n, Last::default());
        let mut peers = BTreeSet::new();
        for a in 0..n {
            if s.is_running(a) {
                for id in s.node(a).ok_or("node")?.adjacent_peers() {
                    peers.insert((a, usize::from(id.as_raw())));
                }
            }
        }
        let initial = self.neighbors.is_none();
        if let Some(old) = &self.neighbors {
            self.changes += old.symmetric_difference(&peers).count();
        }
        self.neighbors = Some(peers);
        let mut visited = 0;
        let mut violation = false;
        trace::paths(s, |src, dst, path| {
            let Some(last) = self.routes.get_mut(src * n + dst) else {
                return;
            };
            visited += 1;
            let hop = path.first();
            match (last.first, hop) {
                (Some(a), Some(b)) if a != b => self.switches += 1,
                (Some(_), None) => self.losses += 1,
                (None, Some(_)) if !initial => self.gains += 1,
                _ => {}
            }
            last.first = hop;
            if dst == n - 1 && s.is_running(src) {
                self.uplinks += 1;
            }
            if !graph.connected(src, dst) {
                violation |= hop.is_some();
                self.disconnected += 1;
                self.interrupted += u64::from(last.outage.take().is_some());
                return;
            }
            self.connected.record(path);
            if dst == n - 1 {
                self.station.record(path);
            }
            if let Path::Via { hops, .. } = path {
                if let Some(start) = last.outage.take() {
                    self.repairs.push(s.now().millis_since(start));
                }
                if let Some(&d) = graph.distance.get(src).and_then(|row| row.get(dst)) {
                    violation |= hops < d || d == 0;
                    self.stretch += f64::from(u32::try_from(hops).unwrap_or_default())
                        / f64::from(u32::try_from(d).unwrap_or_default());
                }
            } else {
                last.outage.get_or_insert(s.now());
            }
        });
        if visited != n * (n - 1) || violation {
            return Err("inconsistent physical paths".into());
        }
        Ok(())
    }

    pub(super) fn report(
        &mut self,
        key: &str,
        start: Traffic,
        end: Traffic,
        settled: u64,
        groups: usize,
    ) -> Result<Option<u64>> {
        let count = self.connected.total();
        let stretch = self.stretch / f64::from(u32::try_from(self.connected.usable.max(1))?);
        let paths = &self.connected;
        let pending = self.routes.iter().filter(|r| r.outage.is_some()).count();
        writeln!(
            std::io::stderr(),
            "{key} connected={count} disconnected={} usable={} stale_src={} stale_relay={} cycle={} missing={} stretch={stretch:.4} station={} station_connected={} station_usable={} max_groups={} groups={groups} settled_ms={settled}",
            self.disconnected,
            paths.usable,
            paths.stale_source,
            paths.stale_relay,
            paths.cycle,
            paths.absent,
            self.uplinks,
            self.station.total(),
            self.station.usable,
            self.max_groups
        )?;
        writeln!(
            std::io::stderr(),
            "{key} control_us={} data_us={} data_hops={} data_loss={} data_congestion={}",
            end.control_micros - start.control_micros,
            end.application_micros - start.application_micros,
            end.application_frames - start.application_frames,
            end.application_lost - start.application_lost,
            end.application_congested - start.application_congested,
        )?;
        self.repairs.sort_unstable();
        writeln!(
            std::io::stderr(),
            "{key} switches={} losses={} gains={} neighbor_changes={} repairs={} interrupted={} open={pending} p50_ms={:?} p95_ms={:?} control={} data={} congestion={} loss={}",
            self.switches,
            self.losses,
            self.gains,
            self.changes,
            self.repairs.len(),
            self.interrupted,
            super::percentile(&self.repairs, 50),
            super::percentile(&self.repairs, 95),
            end.control_bytes - start.control_bytes,
            end.application_bytes - start.application_bytes,
            end.congested - start.congested,
            end.lost - start.lost
        )?;
        Ok(super::percentile(&self.repairs, 95))
    }
}
