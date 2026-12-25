use std::collections::{BTreeMap, BTreeSet};

use coordination_ddil::transcript::Millis;

use super::layout::{Act, Delivery, Due, EVERY, End, Phase, Run, Toward, rounds_in, timeline};
use super::observe::{Link, Round, Seen, Stated};

pub(crate) const DELIVERED_WITHIN: Millis = 10_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum What {
    Round {
        answered: Millis,
        seen: Round,
    },
    Probe {
        delivery: Delivery,
        number: usize,
        ended: Millis,
        outcome: Result<(), String>,
    },
    RouteLost {
        node: usize,
        line: String,
    },
    Ended {
        process: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Event {
    pub(crate) at: Millis,
    pub(crate) what: What,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Judgement {
    pub(crate) failures: Vec<String>,
    pub(crate) measures: Vec<String>,
}

struct View<'a> {
    seen: BTreeMap<usize, &'a Seen>,
    nodes: BTreeMap<u32, usize>,
    interfaces: BTreeMap<(u32, u32), &'a str>,
}

impl<'a> View<'a> {
    fn of(seen: BTreeMap<usize, &'a Seen>) -> Self {
        let nodes = seen.iter().map(|(&node, seen)| (seen.id, node)).collect();
        let interfaces = seen
            .values()
            .flat_map(|seen| {
                seen.links.iter().filter_map(|link| {
                    let name = link.interface.as_deref()?;
                    Some(((seen.id, link.attachment), name))
                })
            })
            .collect();
        Self {
            seen,
            nodes,
            interfaces,
        }
    }

    fn end(&self, id: u32, attachment: Option<u32>) -> String {
        let node = self
            .nodes
            .get(&id)
            .map_or_else(|| format!("node {id}"), |node| format!("n{node}"));
        let Some(attachment) = attachment else {
            return format!("{node}.?");
        };
        match self.interfaces.get(&(id, attachment)) {
            Some(name) => format!("{node}.{name}"),
            None => format!("{node}.#{attachment}"),
        }
    }

    fn between(&self, seen: &Seen, link: &Link) -> (String, String) {
        (
            self.end(seen.id, Some(link.attachment)),
            self.end(link.peer, link.peer_attachment),
        )
    }

    fn stated(&self, link: &Stated) -> (String, String) {
        (
            self.end(link.origin, Some(link.attachment)),
            self.end(link.peer, Some(link.peer_attachment)),
        )
    }
}

fn differences(
    node: usize,
    verb: &str,
    wanted: &BTreeSet<(String, String)>,
    found: Vec<(String, String)>,
) -> Vec<String> {
    let mut faults = Vec::new();
    let mut held = BTreeSet::new();
    for pair in found {
        let text = format!("{} to {}", pair.0, pair.1);
        if !wanted.contains(&pair) {
            faults.push(format!("n{node} {verb} a link it should not, {text}"));
        }
        if !held.insert(pair) {
            faults.push(format!("n{node} {verb} more than one link {text}"));
        }
    }
    for (from, to) in wanted.difference(&held) {
        faults.push(format!("n{node} {verb} no link {from} to {to}"));
    }
    faults
}

fn route_fault(view: &View<'_>, seen: &Seen, toward: &Toward) -> Option<String> {
    let id = |node: usize| view.seen.get(&node).map(|seen| seen.id);
    let (to, hop) = (id(toward.to)?, id(toward.next_hop)?);
    let route = seen.routes.iter().find(|route| route.destination == to)?;
    let over = seen.links.iter().find(|link| link.id == route.link);
    let over = over.and_then(|link| link.interface.as_deref());
    let right = route.next_hop == hop && toward.over.is_none_or(|wanted| Some(wanted) == over);
    (!right).then(|| {
        format!(
            "n{} goes to n{} by {} over {}, not by n{} over {}",
            toward.from,
            toward.to,
            view.nodes
                .get(&route.next_hop)
                .map_or_else(|| "a stranger".to_owned(), |node| format!("n{node}")),
            over.unwrap_or("no interface"),
            toward.next_hop,
            toward.over.unwrap_or("any")
        )
    })
}

pub(crate) fn faults(phase: &Phase, started: &BTreeSet<usize>, round: &Round) -> Vec<String> {
    let mut faults = Vec::new();
    let mut answered = BTreeMap::new();
    for &node in started {
        match round.get(&node) {
            Some(Ok(seen)) => {
                answered.insert(node, seen);
            }
            Some(Err(why)) => faults.push(format!("n{node} did not answer: {why}")),
            None => faults.push(format!("n{node} was not asked")),
        }
    }
    let view = View::of(answered);
    let directed: BTreeSet<(End, End)> = phase
        .links
        .iter()
        .flat_map(|&(a, b)| [(a, b), (b, a)])
        .collect();
    let text = |(a, b): &(End, End)| (a.to_string(), b.to_string());
    let every: BTreeSet<(String, String)> = directed.iter().map(text).collect();
    for (&node, seen) in &view.seen {
        let own = directed.iter().filter(|(a, _)| a.node == node);
        let links = seen.links.iter().map(|link| view.between(seen, link));
        faults.extend(differences(
            node,
            "holds",
            &own.map(text).collect(),
            links.collect(),
        ));
        for link in seen.links.iter().filter(|link| !link.two_way) {
            let (from, to) = view.between(seen, link);
            faults.push(format!("n{node} holds {from} to {to} one way only"));
        }
        let known = seen.stated.iter().map(|link| view.stated(link));
        faults.extend(differences(node, "knows", &every, known.collect()));
        for (&other, there) in view.seen.iter().filter(|(other, _)| **other != node) {
            if !seen
                .routes
                .iter()
                .any(|route| route.destination == there.id)
            {
                faults.push(format!("n{node} has no route to n{other}"));
            }
        }
        let toward = phase.toward.iter().filter(|toward| toward.from == node);
        faults.extend(toward.filter_map(|toward| route_fault(&view, seen, toward)));
    }
    faults
}

struct Asked<'a> {
    at: Millis,
    answered: Millis,
    seen: &'a Round,
}

fn faults_of_late(round: &Asked<'_>, end: Millis) -> Vec<String> {
    let silent = round.seen.iter().filter_map(|(node, seen)| {
        let why = seen.as_ref().err()?;
        Some(format!("n{node} did not answer: {why}"))
    });
    let mut faults: Vec<String> = silent.collect();
    if end - round.at > EVERY {
        let took = round.answered - round.at;
        faults.push(format!("the nodes answered after {took} ms"));
    }
    faults
}

fn way(round: &Round, from: usize, to: usize) -> Option<(u32, u64)> {
    let id = round.get(&to)?.as_ref().ok()?.id;
    let seen = round.get(&from)?.as_ref().ok()?;
    let route = seen.routes.iter().find(|route| route.destination == id)?;
    Some((route.next_hop, route.link))
}

fn moves(rounds: &[Asked<'_>], start: Millis, end: Millis, toward: &Toward) -> usize {
    let mut ways: Vec<(u32, u64)> = Vec::new();
    for round in rounds.iter().filter(|round| round.answered <= end) {
        if let Some(way) = way(round.seen, toward.from, toward.to) {
            if round.at < start {
                ways.clear();
            }
            ways.push(way);
        }
    }
    ways.dedup();
    ways.len().saturating_sub(1)
}

type Held = BTreeMap<usize, (BTreeSet<u64>, BTreeSet<(u32, u32, u64)>)>;

fn held(round: &Round) -> Held {
    round
        .iter()
        .filter_map(|(&node, seen)| {
            let seen = seen.as_ref().ok()?;
            let links = seen.links.iter().map(|link| link.id).collect();
            let routes = seen
                .routes
                .iter()
                .map(|route| (route.destination, route.next_hop, route.link))
                .collect();
            Some((node, (links, routes)))
        })
        .collect()
}

fn unsteady(steady: &[&Asked<'_>]) -> Option<String> {
    let first = steady.first()?;
    let before = held(first.seen);
    let changed = steady.iter().find(|round| held(round.seen) != before)?;
    Some(format!(
        "links or routes changed between {} ms and {} ms: {before:?} became {:?}",
        first.at,
        changed.at,
        held(changed.seen)
    ))
}

fn costs(round: &Round) -> String {
    let costs = round.iter().filter_map(|(node, seen)| {
        let links = &seen.as_ref().ok()?.links;
        let costs = links.iter().map(|link| {
            let interface = link.interface.as_deref().unwrap_or("?");
            format!("n{node}.{interface} to {} {}", link.peer, link.cost)
        });
        Some(costs.collect::<Vec<_>>().join(", "))
    });
    costs.collect::<Vec<_>>().join(", ")
}

fn judge_phase(
    (phase, start): (&Phase, Millis),
    started: &BTreeSet<usize>,
    rounds: &[Asked<'_>],
) -> Judgement {
    let mut judged = Judgement::default();
    let (from, end) = (start + phase.within, start + phase.length());
    let in_phase: Vec<(&Asked<'_>, Vec<String>)> = rounds
        .iter()
        .filter(|round| (start..end).contains(&round.at))
        .filter_map(|round| {
            if round.answered <= end {
                return Some((round, faults(phase, started, round.seen)));
            }
            let faults = faults_of_late(round, end);
            (!faults.is_empty()).then_some((round, faults))
        })
        .collect();
    let last_fault = in_phase.iter().rposition(|(_, faults)| !faults.is_empty());
    let settled = in_phase.get(last_fault.map_or(0, |n| n + 1));
    judged.measures.push(match settled {
        Some((round, _)) => format!("as expected from {} ms on", round.at - start),
        None => "never as expected to its end".to_owned(),
    });
    let steady: Vec<&(&Asked<'_>, Vec<String>)> = in_phase
        .iter()
        .filter(|(round, _)| round.at >= from)
        .collect();
    let least = rounds_in(phase.hold).div_ceil(2);
    if steady.len() < least {
        judged.failures.push(format!(
            "the nodes answered {} times from {from} ms to {end} ms, less than {least}",
            steady.len()
        ));
    }
    if let Some((round, faults)) = steady.iter().find(|(_, faults)| !faults.is_empty()) {
        judged
            .failures
            .push(format!("at {} ms: {}", round.at, faults.join("; ")));
    }
    let steady: Vec<&Asked<'_>> = steady.iter().map(|(round, _)| *round).collect();
    judged.failures.extend(unsteady(&steady));
    for toward in &phase.toward {
        let moved = moves(rounds, start, end, toward);
        let (from, to) = (toward.from, toward.to);
        judged
            .measures
            .push(format!("route n{from} to n{to} moved {moved} times"));
        if let Some(wanted) = phase.moves.filter(|&wanted| wanted != moved) {
            judged.failures.push(format!(
                "the route n{from} to n{to} moved {moved} times, not {wanted}"
            ));
        }
    }
    if let Some(last) = steady.last() {
        judged
            .measures
            .push(format!("costs at its end: {}", costs(last.seen)));
    }
    judged
}

fn judge_deliveries(run: &Run, events: &[Event]) -> Judgement {
    let mut judged = Judgement::default();
    let timeline = timeline(run);
    for &delivery in &run.deliveries {
        let Delivery { from, to } = delivery;
        let mut took = Vec::new();
        let (mut undone, mut late, mut missing) = (Vec::new(), Vec::new(), 0);
        for (at, number) in timeline.iter().filter_map(|&(at, due)| match due {
            Due::Probe {
                delivery: other,
                number,
            } if other == delivery => Some((at, number)),
            _ => None,
        }) {
            let ended = events.iter().find_map(|event| match &event.what {
                What::Probe {
                    number: other,
                    ended,
                    outcome,
                    ..
                } if *other == number => Some((ended.saturating_sub(event.at), outcome)),
                _ => None,
            });
            match ended {
                None => missing += 1,
                Some((_, Err(why))) => undone.push(format!("at {at} ms: {why}")),
                Some((after, Ok(()))) => {
                    took.push(after);
                    if after > DELIVERED_WITHIN {
                        late.push(format!("at {at} ms: {after} ms"));
                    }
                }
            }
        }
        for (which, tasks) in [("were not done", undone), ("took too long", late)] {
            if let Some(first) = tasks.first() {
                judged.failures.push(format!(
                    "{} tasks n{from} gave n{to} {which}, the first {first}",
                    tasks.len()
                ));
            }
        }
        if missing > 0 || took.is_empty() {
            judged.failures.push(format!(
                "{} tasks n{from} gave n{to} were done, {missing} were never given",
                took.len()
            ));
        }
        took.sort_unstable();
        judged.measures.push(format!(
            "n{from} to n{to} and back: {} tasks done, median {} ms, longest {} ms",
            took.len(),
            took.get(took.len() / 2).copied().unwrap_or(0),
            took.last().copied().unwrap_or(0)
        ));
    }
    judged
}

pub(crate) fn judge(run: &Run, events: &[Event]) -> Judgement {
    let rounds: Vec<Asked<'_>> = events
        .iter()
        .filter_map(|event| match &event.what {
            What::Round { answered, seen } => Some(Asked {
                at: event.at,
                answered: *answered,
                seen,
            }),
            _ => None,
        })
        .collect();
    let mut judged = Judgement::default();
    let mut started = BTreeSet::new();
    let mut add = |of: &str, part: Judgement| {
        let named = |line: String| format!("{} {of}: {line}", run.name);
        judged.failures.extend(part.failures.into_iter().map(named));
        judged.measures.extend(part.measures.into_iter().map(named));
    };
    for (phase, start) in run.spans() {
        started.extend(phase.acts.iter().filter_map(|act| match act {
            Act::Start(node) => Some(*node),
            _ => None,
        }));
        add(phase.name, judge_phase((phase, start), &started, &rounds));
    }
    add("delivery", judge_deliveries(run, events));
    let processes = events.iter().filter_map(|event| match &event.what {
        What::RouteLost { node, line } if event.at >= run.settled() => Some(format!(
            "at {} ms n{node} lost its route to a node: {line}",
            event.at
        )),
        What::Ended { process } => Some(format!("at {} ms {process} ended", event.at)),
        _ => None,
    });
    add(
        "processes",
        Judgement {
            failures: processes.collect(),
            measures: Vec::new(),
        },
    );
    judged
}

#[cfg(test)]
mod tests {
    use super::super::layout::{control, runs};
    use super::super::observe::Route;
    use super::*;

    type Births = BTreeMap<(End, End), u64>;

    fn id(node: usize) -> u32 {
        u32::try_from(node + 1).unwrap()
    }

    fn attachment(run: &Run, end: End) -> u32 {
        let mut ends = run.networks.iter().flat_map(|n| &n.ends);
        let place = ends.position(|&other| other == end).unwrap_or(0);
        u32::try_from(place + 2).unwrap()
    }

    fn seen(
        run: &Run,
        phase: &Phase,
        started: &BTreeSet<usize>,
        births: &Births,
        n: usize,
    ) -> Seen {
        let ways: Vec<(End, End, u64)> = births
            .iter()
            .flat_map(|(&(a, b), &born)| [(a, b, born), (b, a, born)])
            .collect();
        let own: Vec<_> = ways.iter().filter(|(a, _, _)| a.node == n).collect();
        let first = |hop: usize, over: Option<&str>| {
            own.iter()
                .find(|(a, b, _)| b.node == hop && over.is_none_or(|over| over == a.interface))
                .map(|(_, _, born)| *born)
        };
        let route = |to: usize| {
            let toward = phase.toward.iter().find(|t| (t.from, t.to) == (n, to));
            let relayed = || {
                let relay = own.iter().map(|(_, b, _)| b.node);
                relay
                    .filter(|&hop| ways.iter().any(|(a, b, _)| (a.node, b.node) == (hop, to)))
                    .find_map(|hop| Some((hop, first(hop, None)?)))
            };
            let (hop, link) = match toward {
                Some(toward) => (toward.next_hop, first(toward.next_hop, toward.over)?),
                None => first(to, None).map(|link| (to, link)).or_else(relayed)?,
            };
            Some(Route {
                destination: id(to),
                next_hop: id(hop),
                link,
            })
        };
        Seen {
            id: id(n),
            links: own
                .iter()
                .map(|(a, b, born)| Link {
                    id: *born,
                    peer: id(b.node),
                    attachment: attachment(run, *a),
                    interface: Some(a.interface.to_owned()),
                    peer_attachment: Some(attachment(run, *b)),
                    cost: 10,
                    two_way: true,
                })
                .collect(),
            routes: started
                .iter()
                .filter(|&&to| to != n)
                .filter_map(|&to| route(to))
                .collect(),
            stated: ways
                .iter()
                .map(|(a, b, _)| Stated {
                    origin: id(a.node),
                    attachment: attachment(run, *a),
                    peer: id(b.node),
                    peer_attachment: attachment(run, *b),
                })
                .collect(),
        }
    }

    fn promised(run: &Run) -> Vec<Event> {
        let mut events = Vec::new();
        let (mut started, mut births, mut born) = (BTreeSet::new(), Births::new(), 0);
        let mut phase = run.phases.first().unwrap();
        for (at, due) in timeline(run) {
            let what = match due {
                Due::Phase(n) => {
                    phase = run.phases.get(n).unwrap();
                    started.extend(phase.acts.iter().filter_map(|act| match act {
                        Act::Start(node) => Some(*node),
                        _ => None,
                    }));
                    births.retain(|pair, _| phase.links.contains(pair));
                    for &pair in &phase.links {
                        born += 1;
                        births.entry(pair).or_insert(born);
                    }
                    continue;
                }
                Due::Round => What::Round {
                    answered: at + 50,
                    seen: started
                        .iter()
                        .map(|&n| (n, Ok(seen(run, phase, &started, &births, n))))
                        .collect(),
                },
                Due::Probe { delivery, number } => What::Probe {
                    delivery,
                    number,
                    ended: at + 100,
                    outcome: Ok(()),
                },
            };
            events.push(Event { at, what });
        }
        events
    }

    fn run(name: &str) -> Run {
        runs().into_iter().find(|run| run.name == name).unwrap()
    }

    fn at(
        events: &mut [Event],
        span: std::ops::Range<Millis>,
        node: usize,
        mut change: impl FnMut(&mut Seen),
    ) {
        let mut changed = 0;
        for event in events.iter_mut().filter(|event| span.contains(&event.at)) {
            if let What::Round { seen, .. } = &mut event.what {
                change(seen.get_mut(&node).unwrap().as_mut().unwrap());
                changed += 1;
            }
        }
        assert!(changed > 0, "no round in {span:?}");
    }

    fn fails(run: &Run, events: &[Event], needle: &str) {
        let failures = judge(run, events).failures;
        assert!(
            failures.iter().any(|why| why.contains(needle)),
            "no `{needle}` in {failures:#?}"
        );
    }

    #[test]
    fn each_run_that_goes_as_promised_passes_and_says_what_it_measured() {
        for run in runs().into_iter().chain([control()]) {
            let judged = judge(&run, &promised(&run));
            assert_eq!(judged.failures, Vec::<String>::new());
            assert!(judged.measures.len() > run.phases.len());
        }
        let failover = judge(&run("E2"), &promised(&run("E2"))).measures;
        assert!(
            failover.contains(&"E2 the fast one down: route n0 to n1 moved 1 times".to_owned()),
            "{failover:#?}"
        );
    }

    #[test]
    fn a_run_of_which_nothing_was_recorded_fails_in_every_phase_and_every_delivery() {
        for run in runs() {
            let failures = judge(&run, &[]).failures;
            for phase in &run.phases {
                let of = format!("{} {}: the nodes answered 0 times", run.name, phase.name);
                assert!(failures.iter().any(|why| why.starts_with(&of)), "{of}");
            }
            for Delivery { from, to } in &run.deliveries {
                let of = format!("0 tasks n{from} gave n{to} were done");
                assert!(failures.iter().any(|why| why.contains(&of)), "{of}");
            }
        }
    }

    #[test]
    fn a_node_that_stops_answering_near_the_end_of_a_phase_fails() {
        for (name, node) in [("E4", 2), ("E1", 1)] {
            let run = run(name);
            let mut silent = promised(&run);
            let last = run.duration() - 1_000;
            for event in silent.iter_mut().filter(|event| event.at >= last) {
                if let What::Round { answered, seen } = &mut event.what {
                    seen.insert(node, Err("no end within 10s".into()));
                    *answered = event.at + 10_000;
                }
            }
            let needle = format!("n{node} did not answer: no end within 10s");
            fails(&run, &silent, &needle);
        }
    }

    #[test]
    fn answers_that_come_after_the_phase_fail_but_those_of_its_last_round() {
        let run = run("E4");
        let late = |since: Millis, by: Millis| {
            let mut events = promised(&run);
            for event in events.iter_mut().filter(|event| event.at >= since) {
                if let What::Round { answered, .. } = &mut event.what {
                    *answered = event.at + by;
                }
            }
            events
        };
        let end = run.duration();
        fails(&run, &late(end - 3_000, 7_000), "answered after 7000 ms");
        let judged = judge(&run, &late(end - 1_000, 700));
        assert_eq!(judged.failures, Vec::<String>::new());
    }

    #[test]
    fn e1_fails_when_the_two_ends_do_not_reach_each_other_through_the_relay() {
        let run = run("E1");
        let mut events = promised(&run);
        at(&mut events, 30_000..31_000, 0, |seen| {
            seen.routes.retain(|route| route.destination != 3);
        });
        fails(&run, &events, "n0 has no route to n2");
        let mut events = promised(&run);
        at(&mut events, 30_000..31_000, 2, |seen| {
            seen.stated.retain(|link| link.origin != 1);
        });
        fails(&run, &events, "n2 knows no link n0.radio0 to n1.radio0");
    }

    #[test]
    fn a_link_too_many_too_few_or_one_way_fails() {
        let run = run("E3");
        let mut twice = promised(&run);
        at(&mut twice, 30_000..31_000, 0, |seen| {
            let mut copy = seen.links.first().unwrap().clone();
            copy.id = 99;
            seen.links.push(copy);
        });
        fails(
            &run,
            &twice,
            "n0 holds more than one link n0.eth0 to n1.eth0",
        );
        let mut missing = promised(&run);
        for node in 0..2 {
            at(&mut missing, 20_000..50_000, node, |seen| {
                let wifi = attachment(
                    &run,
                    End {
                        node: 0,
                        interface: "wlan0",
                    },
                );
                let wired = attachment(
                    &run,
                    End {
                        node: 1,
                        interface: "eth0",
                    },
                );
                seen.links.retain(|link| {
                    let ends = (Some(link.attachment), link.peer_attachment);
                    ends != (Some(wifi), Some(wired)) && ends != (Some(wired), Some(wifi))
                });
            });
        }
        fails(&run, &missing, "n0 holds no link n0.wlan0 to n1.eth0");
        fails(&run, &missing, "n1 holds no link n1.eth0 to n0.wlan0");
        let mut deaf = promised(&run);
        at(&mut deaf, 30_000..31_000, 1, |seen| {
            seen.links.first_mut().unwrap().two_way = false;
        });
        fails(&run, &deaf, "one way only");
    }

    #[test]
    fn e2_fails_when_the_messages_stay_on_the_wrong_network_or_the_route_flaps() {
        let run = run("E2");
        let mut stays = promised(&run);
        at(&mut stays, 70_000..110_000, 0, |seen| {
            let slow = seen
                .links
                .iter()
                .find(|l| l.interface.as_deref() == Some("wlan0"));
            let slow = slow.unwrap().id;
            seen.routes.first_mut().unwrap().link = slow;
        });
        fails(
            &run,
            &stays,
            "n0 goes to n1 by n1 over wlan0, not by n1 over eth0",
        );
        fails(&run, &stays, "the route n0 to n1 moved 0 times, not 1");
        let mut flaps = promised(&run);
        at(&mut flaps, 72_000..73_000, 1, |seen| {
            let slow = seen
                .links
                .iter()
                .find(|l| l.interface.as_deref() == Some("wlan0"));
            let slow = slow.unwrap().id;
            seen.routes.first_mut().unwrap().link = slow;
        });
        fails(&run, &flaps, "the route n1 to n0 moved 3 times, not 1");
    }

    #[test]
    fn a_task_lost_late_or_never_given_fails_although_every_link_is_right() {
        let run = run("E2");
        let probe = |change: fn(&mut What)| {
            let mut events = promised(&run);
            let through_the_cut = events
                .iter_mut()
                .find(|e| e.at == 41_000 && matches!(e.what, What::Probe { .. }));
            change(&mut through_the_cut.unwrap().what);
            events
        };
        let lost = probe(|what| {
            if let What::Probe { outcome, .. } = what {
                *outcome = Err("the last it said was `nothing`".into());
            }
        });
        fails(
            &run,
            &lost,
            "1 tasks n0 gave n1 were not done, the first at 41000 ms",
        );
        let late = probe(|what| {
            if let What::Probe { ended, .. } = what {
                *ended = 51_001;
            }
        });
        fails(
            &run,
            &late,
            "1 tasks n0 gave n1 took too long, the first at 41000 ms: 10001 ms",
        );
        let mut fewer = promised(&run);
        fewer.retain(|e| !(e.at == 41_000 && matches!(e.what, What::Probe { .. })));
        fails(
            &run,
            &fewer,
            "89 tasks n0 gave n1 were done, 1 were never given",
        );
    }

    #[test]
    fn a_route_the_log_says_was_lost_fails_after_the_first_settling_only() {
        let run = run("E2");
        let lost = |at| {
            let mut events = promised(&run);
            let line = "node unreachable origin=1".to_owned();
            events.push(Event {
                at,
                what: What::RouteLost { node: 1, line },
            });
            events
        };
        fails(
            &run,
            &lost(40_200),
            "at 40200 ms n1 lost its route to a node",
        );
        assert!(judge(&run, &lost(3_000)).failures.is_empty());
    }

    #[test]
    fn a_process_that_ends_or_a_node_that_does_not_answer_fails() {
        let run = run("E1");
        let mut ended = promised(&run);
        let process = "meshd of n1".to_owned();
        ended.push(Event {
            at: 5,
            what: What::Ended { process },
        });
        fails(&run, &ended, "at 5 ms meshd of n1 ended");
        let mut silent = promised(&run);
        for event in silent.iter_mut().filter(|event| event.at == 40_500) {
            if let What::Round { seen, .. } = &mut event.what {
                seen.insert(1, Err("no answer within 5 s".into()));
            }
        }
        fails(&run, &silent, "n1 did not answer: no answer within 5 s");
    }

    #[test]
    fn e4_fails_when_the_interface_with_nobody_there_renews_a_link_or_moves_a_route() {
        let run = run("E4");
        let mut renewed = promised(&run);
        at(&mut renewed, 50_000..65_000, 0, |seen| {
            seen.links.first_mut().unwrap().id = 77;
            seen.routes.first_mut().unwrap().link = 77;
        });
        fails(
            &run,
            &renewed,
            "E4 with it: links or routes changed between 35500 ms and 50500 ms",
        );
        fails(
            &run,
            &renewed,
            "E4 with it: the route n0 to n1 moved 1 times, not 0",
        );
    }

    #[test]
    fn e5_fails_when_the_route_does_not_follow_the_faster_path_or_moves_on_a_steady_one() {
        let run = run("E5");
        let by = |hop: usize| {
            move |seen: &mut Seen| {
                let link = seen
                    .links
                    .iter()
                    .find(|link| link.peer == id(hop))
                    .unwrap()
                    .id;
                let route = seen
                    .routes
                    .iter_mut()
                    .find(|r| r.destination == id(3))
                    .unwrap();
                (route.next_hop, route.link) = (id(hop), link);
            }
        };
        let mut stays = promised(&run);
        at(&mut stays, 70_000..155_000, 0, by(1));
        fails(
            &run,
            &stays,
            "E5 by n2: at 115500 ms: n0 goes to n3 by n1 over eth0, not by n2 over eth1",
        );
        let mut elsewhere = promised(&run);
        at(&mut elsewhere, 50_000..51_000, 3, |seen| {
            let mut routes = seen.routes.iter_mut();
            routes.find(|r| r.destination == id(0)).unwrap().next_hop = id(2);
        });
        fails(&run, &elsewhere, "n3 goes to n0 by n2 over eth0, not by n1");
        let mut slow = promised(&run);
        at(&mut slow, 70_000..115_000, 0, by(1));
        assert!(judge(&run, &slow).failures.is_empty(), "45 s to follow");
        let mut moves = promised(&run);
        at(&mut moves, 50_000..51_000, 0, by(2));
        fails(
            &run,
            &moves,
            "E5 by n1: links or routes changed between 30500 ms and 50500 ms",
        );
    }
}
