//! The checkers: one function per row of docs/adr/0019 that docs/adr/0023 gives a
//! run, each reading only a transcript, so the same checker judges both runs. A
//! checker sees what an application sees, and the scenario's own marks. It finds
//! the row's instances in the transcript, judges each, and gives one [`Verdict`]: any
//! instance that breaks the row makes it `Unmet`, and a transcript with no instance
//! leaves it `NotExercised`. A row whose bound is open is measured instead: the
//! measure is the worst instance, with no verdict.

use std::collections::{BTreeMap, BTreeSet};

use coordination_node::TASK_LOST_GRACE_MS;

use super::scenario::covers;
use super::transcript::{
    Answer, Call, Held, Mark, Millis, Op, Record, State, Status, TaskEvent, TaskRec, Transcript,
    What,
};

/// What a checker says of one row on one transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    Met,
    /// The row was broken: `why` names the node, the time and what was seen.
    Unmet {
        why: String,
    },
    /// The scenario gave the row no chance.
    NotExercised,
}

/// How long after a fault the links and routes are given before a row that needs
/// them settled is judged: the redial backoff of messaging-runtime reaches 30 s, and
/// routes follow within a few hello intervals.
pub(crate) const SETTLE: Millis = 45_000;

/// How much later than its promise a task's change may be seen at the other end, for
/// the sample step and the retries of a request.
pub(crate) const SLACK: Millis = 10_000;

/// How long the author waits for an unreachable owner before it reports a task lost.
pub(crate) const GRACE: Millis = TASK_LOST_GRACE_MS;

/// A row's checker.
pub(crate) type Checker = fn(&Transcript) -> Verdict;

/// A row's measure: the worst instance in milliseconds, or `None` with no instance.
pub(crate) type Measure = fn(&Transcript) -> Option<Millis>;

/// Every row the in-process run judges now, by name.
pub(crate) const ROWS: [(&str, Checker); 13] = [
    ("L1", l1),
    ("N1", n1),
    ("N4", n4),
    ("N9-N11", n9_to_n11),
    ("D1/E2", d1_e2),
    ("E1", e1),
    ("E4", e4),
    ("E6", e6),
    ("T1", t1),
    ("T2", t2),
    ("T4", t4),
    ("T6", t6),
    ("T7", t7),
];

/// The rows about a link slower than its load (docs/adr/0023, Which run checks which
/// row), judged after [`ROWS`]. They read the condition the run records at its start
/// (`Mark::Condition`), and are not exercised without one.
pub(crate) const SHAPED_ROWS: [(&str, Checker); 3] = [("L4", l4), ("L5", l5), ("L6", l6)];

/// Every row the in-process run measures now, by name.
pub(crate) const MEASURES: [(&str, Measure); 4] = [("L2", l2), ("N2", n2), ("E5", e5), ("V1", v1)];

/// One instance of a row: met, with what it measured, or broken, with why.
type Instance = Result<Option<Millis>, String>;

fn verdict(instances: &[Instance]) -> Verdict {
    let broken: Vec<&str> = instances
        .iter()
        .filter_map(|i| i.as_ref().err())
        .map(String::as_str)
        .collect();
    match (broken.first(), instances.is_empty()) {
        (Some(_), _) => Verdict::Unmet {
            why: broken
                .iter()
                .take(3)
                .copied()
                .collect::<Vec<_>>()
                .join("; ")
                + &if broken.len() > 3 {
                    format!("; and {} more", broken.len() - 3)
                } else {
                    String::new()
                },
        },
        (None, true) => Verdict::NotExercised,
        (None, false) => Verdict::Met,
    }
}

fn worst(instances: &[Instance]) -> Option<Millis> {
    instances
        .iter()
        .filter_map(|i| i.clone().ok().flatten())
        .max()
}

/// The transcript, indexed the ways the checkers read it.
struct View<'a> {
    records: &'a [Record],
    /// The time of the last record.
    end: Millis,
    nodes: BTreeSet<usize>,
}

impl<'a> View<'a> {
    fn of(transcript: &'a Transcript) -> Self {
        let records = transcript.records.as_slice();
        Self {
            records,
            end: records.last().map_or(0, |r| r.at),
            nodes: records.iter().map(|r| r.node).collect(),
        }
    }

    fn at(&self, node: usize) -> impl Iterator<Item = (usize, &'a Record)> + '_ {
        self.records
            .iter()
            .enumerate()
            .filter(move |(_, r)| r.node == node)
    }

    fn marks(&self) -> impl Iterator<Item = (&'a Record, &'a Mark)> + '_ {
        self.records.iter().filter_map(|r| match &r.what {
            What::Mark(mark) => Some((r, mark)),
            _ => None,
        })
    }

    /// The time of the last fault: a mark after the start of the run, or 0.
    fn last_fault(&self) -> Millis {
        self.marks()
            .filter(|(r, _)| r.at > 0)
            .map(|(r, _)| r.at)
            .max()
            .unwrap_or(0)
    }

    fn faults_between(&self, from: Millis, to: Millis) -> bool {
        self.marks()
            .any(|(r, _)| r.at > from && r.at <= to && r.at > 0)
    }

    /// The status samples of `node`: time, index and status.
    fn samples(&self, node: usize) -> Vec<(Millis, usize, &'a Status)> {
        self.at(node)
            .filter_map(|(i, r)| match &r.what {
                What::Status(s) => Some((r.at, i, s)),
                _ => None,
            })
            .collect()
    }

    /// The status sample of `node` last taken before record `index`.
    fn sample_before(&self, node: usize, index: usize) -> Option<&'a Status> {
        self.samples(node)
            .into_iter()
            .rev()
            .find(|&(_, i, _)| i < index)
            .map(|(_, _, s)| s)
    }

    /// Whether `node` lists `peer` reachable, in its samples from `from` to `to`, and
    /// the first time it does.
    fn first_reachable(
        &self,
        node: usize,
        peer: usize,
        from: Millis,
        to: Millis,
    ) -> Option<Millis> {
        self.samples(node)
            .into_iter()
            .find(|&(at, _, s)| at >= from && at <= to && s.reachable.contains(&peer))
            .map(|(at, _, _)| at)
    }

    /// The first time from `from` to `to` that `node` lists `peer` reachable while
    /// the marks give them a path: a route that is not stale.
    fn in_contact(&self, node: usize, peer: usize, from: Millis, to: Millis) -> Option<Millis> {
        self.samples(node)
            .into_iter()
            .find(|&(at, _, s)| {
                at >= from
                    && at <= to
                    && s.reachable.contains(&peer)
                    && self.connected(node, at).contains(&peer)
            })
            .map(|(at, _, _)| at)
    }

    /// Whether the last sample of `node` before `at` lists task `task`: the node still
    /// holds it (docs/adr/0021, A10: an author forgets a lost task 60 s after, once
    /// its requests have ended).
    fn holds_task(&self, node: usize, task: &str, at: Millis) -> bool {
        let Some(sampled) = self
            .samples(node)
            .into_iter()
            .rev()
            .find(|&(t, _, _)| t < at)
            .map(|(t, _, _)| t)
        else {
            return false;
        };
        self.at(node).any(|(_, r)| {
            r.at == sampled && matches!(&r.what, What::SampledTask(rec) if rec.task == task)
        })
    }

    fn starts(&self, node: usize) -> Vec<(Millis, u32)> {
        self.marks()
            .filter(|(r, _)| r.node == node)
            .filter_map(|(r, m)| match m {
                Mark::Start { run, .. } => Some((r.at, *run)),
                _ => None,
            })
            .collect()
    }

    fn stops(&self, node: usize) -> Vec<Millis> {
        self.marks()
            .filter(|(r, m)| r.node == node && matches!(m, Mark::Stop))
            .map(|(r, _)| r.at)
            .collect()
    }

    fn stopped_between(&self, node: usize, from: Millis, to: Millis) -> bool {
        self.stops(node).iter().any(|&at| at >= from && at <= to)
    }

    fn running(&self, node: usize, at: Millis) -> bool {
        let started = self
            .starts(node)
            .iter()
            .rev()
            .find(|&&(t, _)| t <= at)
            .map(|&(t, _)| t);
        let stopped = self.stops(node).into_iter().rev().find(|&t| t <= at);
        match (started, stopped) {
            (Some(start), Some(stop)) => start > stop,
            (Some(_), None) => true,
            _ => false,
        }
    }

    /// The pairs out of range at `at`, smaller node first.
    fn out_of_range(&self, at: Millis) -> BTreeSet<(usize, usize)> {
        let mut out = BTreeSet::new();
        for (r, mark) in self.marks().filter(|(r, _)| r.at <= at) {
            match mark {
                Mark::OutOfRange { peer } => {
                    out.insert((r.node.min(*peer), r.node.max(*peer)));
                }
                Mark::InRange { peer } => {
                    out.remove(&(r.node.min(*peer), r.node.max(*peer)));
                }
                _ => {}
            }
        }
        out
    }

    /// The running nodes `node` has a path to at `at`, by the marks.
    fn connected(&self, node: usize, at: Millis) -> BTreeSet<usize> {
        let out = self.out_of_range(at);
        let up: BTreeSet<usize> = self
            .nodes
            .iter()
            .copied()
            .filter(|&n| self.running(n, at))
            .collect();
        let mut seen = BTreeSet::new();
        if !up.contains(&node) {
            return seen;
        }
        let mut frontier = vec![node];
        seen.insert(node);
        while let Some(n) = frontier.pop() {
            for &m in &up {
                if !seen.contains(&m) && !out.contains(&(n.min(m), n.max(m))) {
                    seen.insert(m);
                    frontier.push(m);
                }
            }
        }
        seen.remove(&node);
        seen
    }

    /// Every record of `node` about task `task`, in order, as the state and report it
    /// showed: events, call answers and samples.
    fn task_seen(&self, node: usize, task: &str) -> Vec<(Millis, Seen<'a>)> {
        self.at(node)
            .filter_map(|(_, r)| {
                let seen = match &r.what {
                    What::Task(event, rec) => Seen::Event(*event, rec),
                    What::SampledTask(rec) => Seen::Sample(rec),
                    What::Call(Call {
                        result:
                            Ok(Answer {
                                task: Some(rec), ..
                            }),
                        ..
                    }) => Seen::Answer(rec),
                    _ => return None,
                };
                (seen.rec().task == task).then_some((r.at, seen))
            })
            .collect()
    }

    /// The tasks `node` created: time, record index, lifetime and the task as created.
    fn creations(&self) -> Vec<(usize, Millis, usize, Millis, &'a TaskRec)> {
        self.records
            .iter()
            .enumerate()
            .filter_map(|(i, r)| match &r.what {
                What::Call(Call {
                    op: Op::Create,
                    lifetime,
                    result:
                        Ok(Answer {
                            task: Some(rec), ..
                        }),
                    ..
                }) => Some((r.node, r.at, i, lifetime.unwrap_or(0), rec)),
                _ => None,
            })
            .collect()
    }

    /// The patterns `node` subscribed to and the ids it published in its run up to
    /// record `index`.
    fn interests(&self, node: usize, index: usize) -> (Vec<&'a str>, BTreeSet<&'a str>) {
        let mut patterns = Vec::new();
        let mut own = BTreeSet::new();
        for (i, r) in self.at(node) {
            if i > index {
                break;
            }
            match &r.what {
                What::Mark(Mark::Start { .. }) => {
                    patterns.clear();
                    own.clear();
                }
                What::Call(Call {
                    op: Op::Subscribe,
                    target,
                    result: Ok(_),
                    ..
                }) => patterns.push(target.as_str()),
                What::Call(Call {
                    op: Op::Publish,
                    target,
                    result: Ok(_),
                    ..
                }) => {
                    own.insert(target.as_str());
                }
                _ => {}
            }
        }
        (patterns, own)
    }

    /// The ids published by each node, by a call that succeeded or not.
    fn publishers(&self) -> BTreeMap<&'a str, BTreeSet<usize>> {
        let mut publishers: BTreeMap<&str, BTreeSet<usize>> = BTreeMap::new();
        for r in self.records {
            if let What::Call(Call {
                op: Op::Publish,
                target,
                ..
            }) = &r.what
            {
                publishers
                    .entry(target.as_str())
                    .or_default()
                    .insert(r.node);
            }
        }
        publishers
    }

    /// The entities `node` held or was handed, with the time.
    fn held(&self, node: usize) -> impl Iterator<Item = (Millis, &'a Held)> + '_ {
        self.at(node).filter_map(|(_, r)| match &r.what {
            What::EntityChanged(h) | What::SampledEntity(h) => Some((r.at, h)),
            _ => None,
        })
    }

    /// The `NodeId` of each node, hex, from its start marks.
    fn ids(&self) -> BTreeMap<usize, &'a str> {
        self.marks()
            .filter_map(|(r, m)| match m {
                Mark::Start { id, .. } => Some((r.node, id.as_str())),
                _ => None,
            })
            .collect()
    }
}

/// The condition a run recorded at its start: the profile, its rate if it limits
/// the links, the load and whether the load is above what a link carries.
#[derive(Debug, Clone, Copy)]
struct Condition<'a> {
    profile: &'a str,
    rate_bps: Option<u64>,
    load: &'a str,
    over: bool,
}

impl<'a> View<'a> {
    fn condition(&self) -> Option<Condition<'a>> {
        self.marks().find_map(|(_, m)| match m {
            Mark::Condition {
                profile,
                rate_bps,
                load,
                over,
            } => Some(Condition {
                profile,
                rate_bps: *rate_bps,
                load,
                over: *over,
            }),
            _ => None,
        })
    }

    /// Whether a mark after the start of the run touches `a` or `b`, from `from` to
    /// `to`: a range change, a stall, a stop or a start of either.
    fn touched(&self, a: usize, b: usize, from: Millis, to: Millis) -> bool {
        self.marks().any(|(r, m)| {
            let peer = match m {
                Mark::OutOfRange { peer } | Mark::InRange { peer } | Mark::Stall { peer, .. } => {
                    Some(*peer)
                }
                _ => None,
            };
            r.at > 0
                && r.at > from
                && r.at <= to
                && (r.node == a || r.node == b || peer == Some(a) || peer == Some(b))
        })
    }

    /// Consecutive samples of `node` within one run of it: the earlier and the later.
    fn sample_pairs(&self, node: usize) -> Vec<(Millis, &'a Status, Millis, &'a Status)> {
        let samples = self.samples(node);
        let starts = self.starts(node);
        samples
            .iter()
            .zip(samples.iter().skip(1))
            .filter(|((before, ..), (after, ..))| {
                !starts.iter().any(|&(at, _)| at > *before && at <= *after)
            })
            .map(|(&(before, _, a), &(after, _, b))| (before, a, after, b))
            .collect()
    }

    /// The adjacencies `node` lost with no fault to explain it: a peer listed
    /// adjacent at one sample and not at the next of the same run, while no mark
    /// touched either of them in the [`SETTLE`] before. Each is the time of the two
    /// samples and the peer.
    fn adjacencies_lost(&self, node: usize) -> Vec<(Millis, Millis, usize)> {
        let mut lost = Vec::new();
        for (before, was, after, is) in self.sample_pairs(node) {
            for &peer in &was.adjacent {
                if !is.adjacent.contains(&peer)
                    && !self.touched(node, peer, before.saturating_sub(SETTLE), after)
                {
                    lost.push((before, after, peer));
                }
            }
        }
        lost
    }

    /// The samples of `node` at which `counter` rose from the sample before it in the
    /// same run: the times of the two samples and by how much.
    fn rises(&self, node: usize, counter: fn(&Status) -> u64) -> Vec<(Millis, Millis, u64)> {
        self.sample_pairs(node)
            .into_iter()
            .filter(|(_, was, _, is)| counter(is) > counter(was))
            .map(|(before, was, after, is)| (before, after, counter(is) - counter(was)))
            .collect()
    }
}

fn lost_text(node: usize, lost: &[(Millis, Millis, usize)]) -> Option<String> {
    let (before, after, peer) = lost.first()?;
    Some(format!(
        "n{node} listed n{peer} adjacent at {before} ms and not at {after} ms with no fault on either{}",
        if lost.len() > 1 {
            format!(" ({} adjacencies lost in all)", lost.len())
        } else {
            String::new()
        }
    ))
}

/// L4: under a load above what a limited link carries, the writer queue fills, so a
/// node drops and counts publishes (`publishes_dropped` rises), and no adjacency is
/// lost for it: the link stays. Exercised by a run whose condition is a limited link
/// and a load above it.
pub(crate) fn l4(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let Some(condition) = view.condition() else {
        return Verdict::NotExercised;
    };
    if condition.rate_bps.is_none() || !condition.over {
        return Verdict::NotExercised;
    }
    let mut instances = Vec::new();
    let dropped: u64 = view
        .nodes
        .iter()
        .flat_map(|&n| view.rises(n, |s| s.publishes_dropped))
        .map(|(.., by)| by)
        .sum();
    instances.push(if dropped > 0 {
        Ok(None)
    } else {
        Err(format!(
            "under the {} load on {} no node dropped a publish: no writer queue filled",
            condition.load, condition.profile
        ))
    });
    for &node in &view.nodes {
        instances.push(lost_text(node, &view.adjacencies_lost(node)).map_or(Ok(None), Err));
    }
    verdict(&instances)
}

/// L5: under a load within what a limited link carries, no adjacency is lost and no
/// link ends at a full queue. Exercised by a run whose condition is a limited link
/// and a load not above it.
pub(crate) fn l5(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let Some(condition) = view.condition() else {
        return Verdict::NotExercised;
    };
    if condition.rate_bps.is_none() || condition.over {
        return Verdict::NotExercised;
    }
    let mut instances = Vec::new();
    for &node in &view.nodes {
        let mut problems = Vec::new();
        if let Some(lost) = lost_text(node, &view.adjacencies_lost(node)) {
            problems.push(lost);
        }
        if let Some((before, after, by)) = view
            .rises(node, |s| s.links_ended_full_queue)
            .first()
            .copied()
        {
            problems.push(format!(
                "n{node} ended {by} links at a full queue between {before} ms and {after} ms"
            ));
        }
        instances.push(if problems.is_empty() {
            Ok(None)
        } else {
            Err(format!(
                "under the {} load on {}: {}",
                condition.load,
                condition.profile,
                problems.join(", ")
            ))
        });
    }
    verdict(&instances)
}

/// L6: `links_ended_full_queue` rises only where a link can carry less than is
/// queued for it, and a link so ended is made again. From a transcript that is: on
/// links with no rate the counter never rises (a radio with no rate never makes a
/// writer wait), and after a rise on a limited link the node lists every peer it
/// listed adjacent before, still in range and running, adjacent again within
/// [`SETTLE`]. Which link ended, and which frame found its queue full, a transcript
/// does not show. Exercised by a run that records its condition.
pub(crate) fn l6(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let Some(condition) = view.condition() else {
        return Verdict::NotExercised;
    };
    let mut instances = Vec::new();
    for &node in &view.nodes {
        let rises = view.rises(node, |s| s.links_ended_full_queue);
        if condition.rate_bps.is_none() {
            instances.push(match rises.first() {
                None => Ok(None),
                Some((before, after, by)) => Err(format!(
                    "n{node} ended {by} links at a full queue between {before} ms and {after} ms on {}, whose links have no rate",
                    condition.profile
                )),
            });
            continue;
        }
        for (before, after, _) in rises {
            let by = after + SETTLE;
            if by > view.end {
                continue;
            }
            let was: BTreeSet<usize> = view
                .samples(node)
                .into_iter()
                .rev()
                .find(|&(at, ..)| at <= before)
                .map(|(.., s)| s.adjacent.iter().copied().collect())
                .unwrap_or_default();
            let missing: BTreeSet<usize> =
                was.into_iter()
                    .filter(|&peer| {
                        view.connected(node, by).contains(&peer)
                            && !view.samples(node).into_iter().any(|(at, _, s)| {
                                at > after && at <= by && s.adjacent.contains(&peer)
                            })
                    })
                    .collect();
            instances.push(if missing.is_empty() {
                Ok(None)
            } else {
                Err(format!(
                    "n{node} ended a link at a full queue between {before} ms and {after} ms and by {by} ms did not list {} adjacent again",
                    nodes_text(&missing)
                ))
            });
        }
    }
    verdict(&instances)
}

#[derive(Debug, Clone, Copy)]
enum Seen<'a> {
    Event(TaskEvent, &'a TaskRec),
    Sample(&'a TaskRec),
    Answer(&'a TaskRec),
}

impl<'a> Seen<'a> {
    fn rec(self) -> &'a TaskRec {
        match self {
            Seen::Event(_, rec) | Seen::Sample(rec) | Seen::Answer(rec) => rec,
        }
    }
}

fn nodes_text(nodes: &BTreeSet<usize>) -> String {
    nodes
        .iter()
        .map(|n| format!("n{n}"))
        .collect::<Vec<_>>()
        .join(",")
}

fn l1_instances(view: &View<'_>) -> Vec<Instance> {
    let mut instances = Vec::new();
    for (r, mark) in view.marks().filter(|(r, _)| r.at > 0) {
        let Mark::InRange { peer } = mark else {
            continue;
        };
        let (a, b, from) = (r.node, *peer, r.at);
        if !(view.running(a, from) && view.running(b, from)) {
            continue;
        }
        let next_out = view
            .marks()
            .filter(|(m, mark)| {
                m.at > from
                    && match mark {
                        Mark::OutOfRange { peer } => {
                            (m.node, *peer) == (a, b) || (m.node, *peer) == (b, a)
                        }
                        Mark::Stop => m.node == a || m.node == b,
                        _ => false,
                    }
            })
            .map(|(m, _)| m.at)
            .next();
        let until = next_out.unwrap_or(view.end);
        let first = |x: usize, y: usize| {
            view.samples(x)
                .into_iter()
                .find(|&(at, _, s)| at > from && at <= until && s.adjacent.contains(&y))
                .map(|(at, _, _)| at)
        };
        match (first(a, b), first(b, a)) {
            (Some(x), Some(y)) => instances.push(Ok(Some(x.max(y) - from))),
            (seen_a, _) if until - from >= SETTLE => instances.push(Err(format!(
                "n{a} and n{b} came back into range at {from} ms and by {until} ms n{} did not list n{} adjacent",
                if seen_a.is_none() { a } else { b },
                if seen_a.is_none() { b } else { a },
            ))),
            _ => {}
        }
    }
    instances
}

/// L1: after contact returns, each end lists the other adjacent again.
pub(crate) fn l1(transcript: &Transcript) -> Verdict {
    verdict(&l1_instances(&View::of(transcript)))
}

/// L2: the time from contact to adjacency at both ends.
pub(crate) fn l2(transcript: &Transcript) -> Option<Millis> {
    worst(&l1_instances(&View::of(transcript)))
}

/// The sample times at which every node lists every node it has a path to reachable,
/// and the ones at which some node does not, with why.
fn n1_by_time(view: &View<'_>) -> BTreeMap<Millis, Vec<String>> {
    let mut by_time: BTreeMap<Millis, Vec<String>> = BTreeMap::new();
    for &node in &view.nodes {
        for (at, _, status) in view.samples(node) {
            let reachable: BTreeSet<usize> = status.reachable.iter().copied().collect();
            let missing: BTreeSet<usize> = view
                .connected(node, at)
                .difference(&reachable)
                .copied()
                .collect();
            let problems = by_time.entry(at).or_default();
            if !missing.is_empty() {
                problems.push(format!(
                    "at {at} ms n{node} did not list {} reachable",
                    nodes_text(&missing)
                ));
            }
        }
    }
    by_time
}

/// N1: once links settle, every node lists every node it has a path to reachable.
pub(crate) fn n1(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let settled = view.last_fault() + SETTLE;
    let instances: Vec<Instance> = n1_by_time(&view)
        .into_iter()
        .filter(|&(at, _)| at >= settled)
        .flat_map(|(_, problems)| {
            if problems.is_empty() {
                vec![Ok(None)]
            } else {
                problems.into_iter().map(Err).collect()
            }
        })
        .collect();
    verdict(&instances)
}

/// N2: the time from the last fault until N1 holds at every sample after.
pub(crate) fn n2(transcript: &Transcript) -> Option<Millis> {
    let view = View::of(transcript);
    let fault = view.last_fault();
    let by_time = n1_by_time(&view);
    let last_bad = by_time
        .iter()
        .filter(|&(&at, problems)| at >= fault && !problems.is_empty())
        .map(|(&at, _)| at)
        .max();
    by_time
        .keys()
        .copied()
        .find(|&at| at >= fault && last_bad.is_none_or(|bad| at > bad))
        .map(|at| at - fault)
}

/// N4: a node stopped and started again is reachable again, and its entities and
/// tasks flow both ways.
pub(crate) fn n4(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let mut instances = Vec::new();
    for &node in &view.nodes {
        for (from, run) in view.starts(node) {
            if run == 0 {
                continue;
            }
            let until = view
                .stops(node)
                .into_iter()
                .find(|&t| t > from)
                .unwrap_or(view.end);
            if until - from < SETTLE {
                continue;
            }
            let mut problems = Vec::new();
            for other in view.connected(node, until) {
                if view.running(other, from)
                    && view.first_reachable(other, node, from + 1, until).is_none()
                {
                    problems.push(format!("n{other} never listed n{node} reachable"));
                }
            }
            let index_at = |at: Millis| {
                view.records
                    .iter()
                    .position(|r| r.at > at)
                    .unwrap_or(view.records.len())
            };
            let (patterns, own) = view.interests(node, index_at(until));
            for id in &own {
                let followers: Vec<usize> = view
                    .connected(node, until)
                    .into_iter()
                    .filter(|&m| {
                        view.interests(m, index_at(until))
                            .0
                            .iter()
                            .any(|p| covers(p, id))
                    })
                    .collect();
                let reached = followers.iter().any(|&m| {
                    view.held(m)
                        .any(|(at, h)| at > from && h.id == *id && h.owner == node)
                });
                if !followers.is_empty() && !reached {
                    problems.push(format!("no subscriber held {id} of its new run"));
                }
            }
            let others_publish = view.publishers().into_iter().any(|(id, by)| {
                by.iter().any(|&m| m != node) && patterns.iter().any(|p| covers(p, id))
            });
            if others_publish
                && !view.connected(node, until).is_empty()
                && !view.held(node).any(|(at, h)| at > from && h.owner != node)
            {
                problems.push("it held no entity of another node".to_owned());
            }
            let created: Vec<_> = view
                .creations()
                .into_iter()
                .filter(|&(author, at, ..)| author == node && at > from && at + SETTLE <= until)
                .collect();
            let answered = created.iter().any(|&(.., rec)| {
                view.task_seen(node, &rec.task)
                    .iter()
                    .any(|(_, seen)| seen.rec().state.rank() >= 1)
            });
            if !created.is_empty() && !answered {
                problems.push(format!(
                    "none of the {} tasks it created ran",
                    created.len()
                ));
            }
            let for_it = view
                .creations()
                .into_iter()
                .filter(|&(author, at, _, _, rec)| {
                    author != node && rec.owner == node && at > from && at < until
                })
                .count();
            let offered = view
                .at(node)
                .any(|(_, r)| r.at > from && matches!(r.what, What::Task(TaskEvent::Offered, _)));
            if for_it > 0 && !offered {
                problems.push(format!(
                    "none of the {for_it} tasks created for it was offered"
                ));
            }
            instances.push(if problems.is_empty() {
                Ok(None)
            } else {
                Err(format!(
                    "n{node} started again at {from} ms: {}",
                    problems.join(", ")
                ))
            });
        }
    }
    verdict(&instances)
}

/// N9, N10 and N11 through T4 and T6: a task created with no route to its owner, or
/// whose route changed in its lifetime, has an answer by its lifetime: it is DONE,
/// lost, or its owner's Status reached the author. Every task is held to it; only
/// those are counted as exercising the rows.
pub(crate) fn n9_to_n11(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let mut instances = Vec::new();
    for (author, created, index, lifetime, rec) in view.creations() {
        let by = created + lifetime + SLACK;
        if by > view.end || view.stopped_between(author, created, by) {
            continue;
        }
        let no_route = view
            .sample_before(author, index)
            .is_none_or(|s| !s.reachable.contains(&rec.owner));
        let exercised = no_route || view.faults_between(created, created + lifetime);
        let answered = view
            .task_seen(author, &rec.task)
            .into_iter()
            .filter(|&(at, _)| at <= by)
            .any(|(_, seen)| seen.rec().lost || seen.rec().state.rank() >= 1);
        if !answered {
            instances.push(Err(format!(
                "n{author} created task {} for n{} at {created} ms; at {by} ms it was still PENDING and not lost",
                rec.task, rec.owner
            )));
        } else if exercised {
            instances.push(Ok(None));
        }
    }
    verdict(&instances)
}

/// D1 and E2: a node holds, and is handed, no entity that it neither publishes nor
/// subscribes to. Exercised when some node does not subscribe to some entity another
/// node publishes.
pub(crate) fn d1_e2(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let publishers = view.publishers();
    let mut instances = Vec::new();
    let mut exercised = false;
    for &node in &view.nodes {
        let mut patterns: Vec<&str> = Vec::new();
        let mut own: BTreeSet<&str> = BTreeSet::new();
        for (_, r) in view.at(node) {
            match &r.what {
                What::Mark(Mark::Start { .. }) => {
                    patterns.clear();
                    own.clear();
                }
                What::Call(Call {
                    op: Op::Subscribe,
                    target,
                    result: Ok(_),
                    ..
                }) => patterns.push(target),
                What::Call(Call {
                    op: Op::Publish,
                    target,
                    result: Ok(_),
                    ..
                }) => {
                    own.insert(target);
                }
                What::Status(_) => {
                    exercised |= publishers.iter().any(|(id, by)| {
                        by.iter().any(|&m| m != node)
                            && !own.contains(id)
                            && !patterns.iter().any(|p| covers(p, id))
                    });
                }
                What::EntityChanged(h) | What::SampledEntity(h) => {
                    if own.contains(h.id.as_str()) || patterns.iter().any(|p| covers(p, &h.id)) {
                        continue;
                    }
                    instances.push(Err(format!(
                        "at {} ms n{node} held {} of n{}, which it neither publishes nor subscribes to",
                        r.at, h.id, h.owner
                    )));
                }
                _ => {}
            }
        }
    }
    if exercised {
        instances.push(Ok(None));
    }
    verdict(&instances)
}

/// E1: the versions of one owner's entity a node holds only rise, until the record
/// expires.
pub(crate) fn e1(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let mut instances = Vec::new();
    for &node in &view.nodes {
        let mut last: BTreeMap<(&str, usize), u64> = BTreeMap::new();
        for (_, r) in view.at(node) {
            match &r.what {
                What::Mark(Mark::Start { .. }) => last.clear(),
                What::EntityExpired { id, owner } => {
                    last.remove(&(id.as_str(), *owner));
                }
                What::EntityChanged(h) | What::SampledEntity(h) => {
                    let key = (h.id.as_str(), h.owner);
                    match last.insert(key, h.version) {
                        Some(before) if h.version < before => instances.push(Err(format!(
                            "at {} ms n{node} held version {} of {} of n{} after version {before}",
                            r.at, h.version, h.id, h.owner
                        ))),
                        Some(before) if h.version > before => instances.push(Ok(None)),
                        _ => {}
                    }
                }
                _ => {}
            }
        }
    }
    verdict(&instances)
}

fn e4_instances(view: &View<'_>) -> Vec<Instance> {
    let fault = view.last_fault();
    if view.end.saturating_sub(fault) < SETTLE {
        return Vec::new();
    }
    let shared: BTreeSet<&str> = view
        .publishers()
        .into_iter()
        .filter(|(_, by)| by.len() > 1)
        .map(|(id, _)| id)
        .collect();
    let mut instances = Vec::new();
    for &owner in &view.nodes {
        let first = view.at(owner).find_map(|(_, r)| match &r.what {
            What::Call(Call {
                op: Op::Publish,
                target,
                result: Ok(Answer {
                    version: Some(v), ..
                }),
                ..
            }) if r.at >= fault && !shared.contains(target.as_str()) => Some((r.at, target, *v)),
            _ => None,
        });
        let Some((published, id, version)) = first else {
            continue;
        };
        if !view.running(owner, view.end) || view.stopped_between(owner, published, view.end) {
            continue;
        }
        let records = view.records.len();
        for subscriber in view.connected(owner, view.end) {
            if !view
                .interests(subscriber, records)
                .0
                .iter()
                .any(|p| covers(p, id))
            {
                continue;
            }
            let held = view
                .held(subscriber)
                .find(|&(at, h)| {
                    at >= published && h.id == *id && h.owner == owner && h.version >= version
                })
                .map(|(at, _)| at);
            instances.push(match held {
                Some(at) => Ok(Some(at - fault)),
                None => Err(format!(
                    "n{owner} published {id} version {version} at {published} ms, after the last fault at {fault} ms, and n{subscriber} never held it or a later one"
                )),
            });
        }
    }
    instances
}

/// E4: once faults stop, after the owner's next publish every subscriber with a path
/// holds that version or a later one.
pub(crate) fn e4(transcript: &Transcript) -> Verdict {
    verdict(&e4_instances(&View::of(transcript)))
}

/// E5: the time from the last fault until a subscriber holds the version of E4.
pub(crate) fn e5(transcript: &Transcript) -> Option<Millis> {
    worst(&e4_instances(&View::of(transcript)))
}

/// E6: when two nodes publish one id, every other node that subscribes to it and
/// has a path to the lower `NodeId` holds that node's record at the end.
pub(crate) fn e6(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let ids = view.ids();
    let fault = view.last_fault();
    let mut instances = Vec::new();
    for (id, by) in view.publishers().into_iter().filter(|(_, by)| by.len() > 1) {
        let Some(lower) = by
            .iter()
            .copied()
            .min_by_key(|n| ids.get(n).copied().unwrap_or_default())
        else {
            continue;
        };
        if view.end.saturating_sub(fault) < SETTLE {
            continue;
        }
        for node in view.connected(lower, view.end) {
            let Some((at, index, _)) = view
                .samples(node)
                .into_iter()
                .rev()
                .find(|(_, _, s)| s.last)
            else {
                continue;
            };
            if !view.interests(node, index).0.iter().any(|p| covers(p, id)) {
                continue;
            }
            let owners: Vec<usize> = view
                .at(node)
                .filter(|&(_, r)| r.at == at)
                .filter_map(|(_, r)| match &r.what {
                    What::SampledEntity(h) if h.id == id => Some(h.owner),
                    _ => None,
                })
                .collect();
            instances.push(if owners == [lower] {
                Ok(None)
            } else {
                Err(format!(
                    "{id} is published by {}; at the end n{node} held it from {} instead of n{lower}",
                    nodes_text(&by),
                    if owners.is_empty() { "nobody".to_owned() } else { nodes_text(&owners.into_iter().collect()) }
                ))
            });
        }
    }
    verdict(&instances)
}

/// T1: at the author a task's state never moves back, its report never goes back
/// while RUNNING, and nothing changes after DONE.
pub(crate) fn t1(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let mut instances = Vec::new();
    for (author, _, _, _, rec) in view.creations() {
        let seen = view.task_seen(author, &rec.task);
        let mut before: Option<(Millis, &TaskRec)> = None;
        let mut broken = None;
        for &(at, now) in &seen {
            let now_rec = now.rec();
            if let Some((then_at, then)) = before {
                let back = now_rec.state.rank() < then.state.rank()
                    || (now_rec.state == State::Running
                        && then.state == State::Running
                        && now_rec.report() < then.report());
                let after_done = then.state.is_done()
                    && (now_rec.state != then.state
                        || now_rec.detail != then.detail
                        || matches!(now, Seen::Event(TaskEvent::Lost, _)));
                if back || after_done {
                    broken = Some(format!(
                        "at {at} ms n{author} saw task {} {} with report {:?} after {} with report {:?} at {then_at} ms",
                        rec.task,
                        now_rec.state,
                        now_rec.report(),
                        then.state,
                        then.report()
                    ));
                    break;
                }
            }
            if before.is_none_or(|(_, then)| !then.state.is_done()) {
                before = Some((at, now_rec));
            }
        }
        match broken {
            Some(why) => instances.push(Err(why)),
            None if seen.len() > 1 => instances.push(Ok(None)),
            None => {}
        }
    }
    verdict(&instances)
}

/// T2: an agent is handed a task at most once per run of its node.
pub(crate) fn t2(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let mut instances = Vec::new();
    for &node in &view.nodes {
        let mut offers: BTreeMap<&str, (Millis, u32)> = BTreeMap::new();
        for (_, r) in view.at(node) {
            match &r.what {
                What::Mark(Mark::Start { .. }) => offers.clear(),
                What::Task(TaskEvent::Offered, rec) => {
                    let entry = offers.entry(rec.task.as_str()).or_insert((r.at, 0));
                    entry.1 += 1;
                    instances.push(if entry.1 == 1 {
                        Ok(None)
                    } else {
                        Err(format!(
                            "at {} ms n{node} was handed task {} again, first at {} ms",
                            r.at, rec.task, entry.0
                        ))
                    });
                }
                _ => {}
            }
        }
    }
    verdict(&instances)
}

/// T4: a creation while the author lists the owner unreachable succeeds and the task
/// is PENDING. A creation that fails for want of the assignee's record is not one:
/// T4 lets it fail.
pub(crate) fn t4(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let mut instances = Vec::new();
    for (i, r) in view.records.iter().enumerate() {
        let What::Call(Call {
            op: Op::Create,
            target,
            result,
            ..
        }) = &r.what
        else {
            continue;
        };
        let Some(sample) = view.sample_before(r.node, i) else {
            continue;
        };
        let owner = match result {
            Ok(Answer {
                task: Some(rec), ..
            }) => Some(rec.owner),
            _ => view
                .at(r.node)
                .filter(|&(j, _)| j < i)
                .filter_map(|(_, r)| match &r.what {
                    What::SampledEntity(h) if h.id == *target => Some(h.owner),
                    _ => None,
                })
                .last(),
        };
        let Some(owner) = owner else {
            continue;
        };
        if sample.reachable.contains(&owner) {
            continue;
        }
        match result {
            Ok(Answer { task: Some(rec), .. }) if rec.state == State::Pending && !rec.lost => {
                instances.push(Ok(None));
            }
            Ok(Answer { task, .. }) => instances.push(Err(format!(
                "at {} ms n{} created a task for {target} of unreachable n{owner} and got {}",
                r.at,
                r.node,
                task.as_ref().map_or("no task".to_owned(), ToString::to_string)
            ))),
            Err(error) if error == "unknown-assignee" => {}
            Err(error) => instances.push(Err(format!(
                "at {} ms n{} could not create a task for {target} of unreachable n{owner}: {error}",
                r.at, r.node
            ))),
        }
    }
    verdict(&instances)
}

fn first_done(seen: &[(Millis, Seen<'_>)]) -> Option<Millis> {
    seen.iter()
        .find(|(_, s)| s.rec().state.is_done())
        .map(|&(at, _)| at)
}

/// T6: when author and owner can reach each other inside the task's lifetime, the
/// Create reaches the owner, and once the owner ends the task, its end reaches the
/// author. A task whose agent still works at the end of the run is not judged, nor
/// one whose owner was not running when it was created or stops after: its run ends
/// or has ended, and T7 judges it.
pub(crate) fn t6(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let mut instances = Vec::new();
    for (author, created, _, lifetime, rec) in view.creations() {
        let owner = rec.owner;
        if view.stopped_between(author, created, view.end)
            || view.stopped_between(owner, created, view.end)
            || !view.running(owner, created)
        {
            continue;
        }
        let deadline = (created + lifetime).saturating_sub(SLACK);
        let Some(contact) = view.in_contact(author, owner, created, deadline) else {
            continue;
        };
        let at_owner = view.task_seen(owner, &rec.task);
        if at_owner.is_empty() {
            if view.end - contact >= SETTLE {
                instances.push(Err(format!(
                    "n{author} created task {} at {created} ms and listed n{owner} reachable at {contact} ms; the owner never held it",
                    rec.task
                )));
            }
            continue;
        }
        let Some(done) = first_done(&at_owner) else {
            let pending = at_owner
                .iter()
                .all(|(_, s)| s.rec().state == State::Pending);
            if pending && view.end >= created + lifetime + SLACK {
                instances.push(Err(format!(
                    "task {} of n{author} was still PENDING at n{owner} after its lifetime",
                    rec.task
                )));
            }
            continue;
        };
        let Some(back) = view.in_contact(author, owner, done, done + GRACE) else {
            continue;
        };
        if view.end - back < SLACK {
            continue;
        }
        let at_author = view.task_seen(author, &rec.task);
        instances.push(match first_done(&at_author) {
            Some(_) => Ok(None),
            None => Err(format!(
                "task {} ended at n{owner} at {done} ms and n{author}, which listed it reachable at {back} ms, never saw it end",
                rec.task
            )),
        });
    }
    verdict(&instances)
}

/// Whether the author's last sight of a task before `at` is of it lost: it was
/// reported lost and no Status came after.
fn still_lost(at_author: &[(Millis, Seen<'_>)], at: Millis) -> bool {
    at_author
        .iter()
        .rev()
        .find(|&&(t, _)| t < at)
        .is_some_and(|(_, s)| s.rec().lost)
}

/// The instances of T7 for a task `rec` the author created at `created`, whose owner
/// it listed unreachable for longer than the grace period: each time, the task is
/// reported lost, unless it was still lost from before.
fn t7_unreachable(
    view: &View<'_>,
    created: Millis,
    rec: &TaskRec,
    at_author: &[(Millis, Seen<'_>)],
    done_at: Millis,
) -> Vec<Instance> {
    let (author, owner) = (rec.author, rec.owner);
    let mut instances = Vec::new();
    let mut away: Option<(Millis, bool)> = None;
    for (at, _, status) in view
        .samples(author)
        .into_iter()
        .filter(|&(at, ..)| at >= created)
    {
        if status.reachable.contains(&owner) {
            away = None;
            continue;
        }
        let (since, judged) = away.get_or_insert((at, false));
        let since = *since;
        if *judged || at - since < GRACE + SLACK || since >= done_at {
            continue;
        }
        *judged = true;
        if still_lost(at_author, since) || view.stopped_between(owner, since, at) {
            continue;
        }
        let lost = at_author
            .iter()
            .any(|&(t, s)| t >= since && t <= at && s.rec().lost);
        instances.push(if lost {
            Ok(None)
        } else {
            Err(format!(
                "n{author} listed n{owner} unreachable from {since} ms to {at} ms and did not report task {} lost",
                rec.task
            ))
        });
    }
    instances
}

/// T7: the author reports a task lost when its owner restarts or stays unreachable
/// longer than the grace period, and reports it again when a later Status arrives
/// while it still holds the task (docs/adr/0021, A10). A task whose owner is its
/// author, which a node creates for an id it publishes itself, has no owner to lose.
/// A task the author still reports lost when its owner goes out of reach or stops
/// again is not lost again.
pub(crate) fn t7(transcript: &Transcript) -> Verdict {
    let view = View::of(transcript);
    let mut instances = Vec::new();
    let lost_between = |author: usize, task: &str, from: Millis, to: Millis| {
        view.task_seen(author, task)
            .iter()
            .any(|&(at, s)| at > from && at <= to && s.rec().lost)
    };
    for (author, created, _, _, rec) in view.creations().into_iter().filter(|c| c.4.owner != c.0) {
        let owner = rec.owner;
        let at_author = view.task_seen(author, &rec.task);
        let done_at = first_done(&at_author).unwrap_or(Millis::MAX);
        for stop in view
            .stops(owner)
            .into_iter()
            .filter(|&s| s > created && s < done_at)
        {
            let start = view
                .starts(owner)
                .into_iter()
                .map(|(at, _)| at)
                .find(|&at| at > stop);
            let by = start.map_or(stop + GRACE + SLACK, |start| {
                (start + SETTLE).min(stop + GRACE + SLACK)
            });
            if by > view.end
                || view.stopped_between(author, created, by)
                || still_lost(&at_author, stop)
            {
                continue;
            }
            instances.push(if lost_between(author, &rec.task, stop, by) {
                Ok(None)
            } else {
                Err(format!(
                    "n{owner} of task {} stopped at {stop} ms and n{author} had not reported it lost by {by} ms",
                    rec.task
                ))
            });
        }
        instances.extend(t7_unreachable(&view, created, rec, &at_author, done_at));
        for &(lost_at, seen) in at_author
            .iter()
            .filter(|(_, s)| matches!(s, Seen::Event(TaskEvent::Lost, _)))
        {
            let in_contact = view
                .task_seen(owner, &rec.task)
                .into_iter()
                .find(|&(at, s)| {
                    at > lost_at
                        && matches!(s, Seen::Event(TaskEvent::Changed, _))
                        && view
                            .in_contact(author, owner, at.saturating_sub(1_000), at)
                            .is_some()
                        && view.holds_task(author, &rec.task, at)
                });
            let Some((changed, _)) = in_contact else {
                continue;
            };
            if view.end - changed < SLACK || view.stopped_between(author, lost_at, view.end) {
                continue;
            }
            let again = at_author.iter().any(|&(at, s)| {
                at > lost_at && matches!(s, Seen::Event(TaskEvent::Changed, _)) && !s.rec().lost
            });
            instances.push(if again {
                Ok(None)
            } else {
                Err(format!(
                    "n{author} reported task {} lost at {lost_at} ms ({}); n{owner} changed it at {changed} ms in contact and n{author} never reported it again",
                    rec.task,
                    seen.rec().state
                ))
            });
        }
    }
    verdict(&instances)
}

/// V1: for a task created with no path to its owner, from the fault that gives the
/// path back to the author's first sight of the task RUNNING or DONE: the contact a
/// task needs from creation to its first Status.
pub(crate) fn v1(transcript: &Transcript) -> Option<Millis> {
    let view = View::of(transcript);
    let mut worst: Option<Millis> = None;
    for (author, created, _, lifetime, rec) in view.creations() {
        if view.connected(author, created).contains(&rec.owner) {
            continue;
        }
        let contact = view
            .marks()
            .map(|(r, _)| r.at)
            .filter(|&at| at > created && at <= created + lifetime)
            .find(|&at| view.connected(author, at).contains(&rec.owner));
        let Some(contact) = contact else {
            continue;
        };
        let ran = view
            .task_seen(author, &rec.task)
            .into_iter()
            .find(|&(at, s)| {
                at >= contact && matches!(s, Seen::Event(..)) && s.rec().state.rank() >= 1
            })
            .map(|(at, _)| at);
        if let Some(ran) = ran {
            worst = worst.max(Some(ran - contact));
        }
    }
    worst
}
