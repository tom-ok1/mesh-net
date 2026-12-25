use coordination_ddil::scenario::Shape;
use coordination_ddil::transcript::Millis;

use super::super::netns::{Invocation, Names, host, shape_of};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct End {
    pub(crate) node: usize,
    pub(crate) interface: &'static str,
}

impl std::fmt::Display for End {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "n{}.{}", self.node, self.interface)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Network {
    pub(crate) name: &'static str,
    pub(crate) ends: Vec<End>,
    pub(crate) delay: Millis,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Act {
    Start(usize),
    Down(End),
    Up(End),
    Plug {
        end: End,
        network: &'static str,
    },
    Delay {
        network: &'static str,
        delay: Millis,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Toward {
    pub(crate) from: usize,
    pub(crate) to: usize,
    pub(crate) next_hop: usize,
    pub(crate) over: Option<&'static str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Phase {
    pub(crate) name: &'static str,
    pub(crate) acts: Vec<Act>,
    pub(crate) within: Millis,
    pub(crate) hold: Millis,
    pub(crate) links: Vec<(End, End)>,
    pub(crate) toward: Vec<Toward>,
    pub(crate) moves: Option<usize>,
}

impl Phase {
    pub(crate) fn length(&self) -> Millis {
        self.within + self.hold
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Delivery {
    pub(crate) from: usize,
    pub(crate) to: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Run {
    pub(crate) name: &'static str,
    pub(crate) about: &'static str,
    pub(crate) nodes: usize,
    pub(crate) networks: Vec<Network>,
    pub(crate) phases: Vec<Phase>,
    pub(crate) deliveries: Vec<Delivery>,
}

impl Run {
    pub(crate) fn duration(&self) -> Millis {
        self.phases.iter().map(Phase::length).sum()
    }

    pub(crate) fn spans(&self) -> impl Iterator<Item = (&Phase, Millis)> {
        self.phases.iter().scan(0, |start, phase| {
            let at = *start;
            *start += phase.length();
            Some((phase, at))
        })
    }

    pub(crate) fn shapes(&self) -> bool {
        self.networks.iter().any(|network| network.delay > 0)
    }

    pub(crate) fn settled(&self) -> Millis {
        self.phases.first().map_or(0, |phase| phase.within)
    }
}

pub(crate) const EVERY: Millis = 1_000;
const AFTER_AN_ACT: Millis = 500;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Due {
    Phase(usize),
    Probe { delivery: Delivery, number: usize },
    Round,
}

pub(crate) fn timeline(run: &Run) -> Vec<(Millis, Due)> {
    let mut due: Vec<(Millis, Due)> = run
        .spans()
        .enumerate()
        .map(|(n, (_, at))| (at, Due::Phase(n)))
        .collect();
    let seconds = |from: Millis| (0..).map(move |n| from + n * EVERY);
    let to_the_end = |at: &Millis| *at < run.duration();
    let probes = seconds(run.settled())
        .take_while(to_the_end)
        .flat_map(|at| run.deliveries.iter().map(move |&delivery| (at, delivery)))
        .enumerate()
        .map(|(number, (at, delivery))| (at, Due::Probe { delivery, number }));
    due.extend(probes);
    let rounds = seconds(AFTER_AN_ACT).take_while(to_the_end);
    due.extend(rounds.map(|at| (at, Due::Round)));
    due.sort_by_key(|&(at, _)| at);
    due
}

pub(crate) fn rounds_in(length: Millis) -> usize {
    usize::try_from(length / EVERY).unwrap_or(usize::MAX)
}

fn end(node: usize, interface: &'static str) -> End {
    End { node, interface }
}

fn both(from: usize, to: usize) -> Vec<Delivery> {
    vec![Delivery { from, to }, Delivery { from: to, to: from }]
}

pub(crate) fn control() -> Run {
    let loopback = if cfg!(target_os = "macos") {
        "lo0"
    } else {
        "lo"
    };
    let (a, b) = (end(0, loopback), end(1, loopback));
    Run {
        name: "control",
        about: "two nodes on loopback, n0 dialing n1: the harness itself, no network",
        nodes: 2,
        networks: Vec::new(),
        phases: vec![Phase {
            name: "linked",
            acts: vec![Act::Start(0), Act::Start(1)],
            within: 10_000,
            hold: 10_000,
            links: vec![(a, b)],
            toward: vec![direct(a, b), direct(b, a)],
            moves: None,
        }],
        deliveries: both(0, 1),
    }
}

fn direct(from: End, to: End) -> Toward {
    Toward {
        from: from.node,
        to: to.node,
        next_hop: to.node,
        over: Some(from.interface),
    }
}

fn via(from: End, next_hop: usize, to: usize) -> Toward {
    Toward {
        from: from.node,
        to,
        next_hop,
        over: Some(from.interface),
    }
}

pub(crate) fn runs() -> Vec<Run> {
    vec![relay(), failover(), one_lan(), nobody_there(), two_paths()]
}

fn relay() -> Run {
    let (a, b_radio) = (end(0, "radio0"), end(1, "radio0"));
    let (b_wired, c) = (end(1, "eth0"), end(2, "eth0"));
    Run {
        name: "E1",
        about: "relay: n0 on the radio, n2 on the wire, n1 on both",
        nodes: 3,
        networks: vec![
            Network {
                name: "radio",
                ends: vec![a, b_radio],
                delay: 0,
            },
            Network {
                name: "wire",
                ends: vec![b_wired, c],
                delay: 0,
            },
        ],
        phases: vec![Phase {
            name: "relayed",
            acts: vec![Act::Start(0), Act::Start(1), Act::Start(2)],
            within: 20_000,
            hold: 30_000,
            links: vec![(a, b_radio), (b_wired, c)],
            toward: vec![
                via(a, 1, 2),
                via(c, 1, 0),
                direct(b_radio, a),
                direct(b_wired, c),
            ],
            moves: None,
        }],
        deliveries: both(0, 2),
    }
}

fn failover() -> Run {
    let (fast_a, fast_b) = (end(0, "eth0"), end(1, "eth0"));
    let (slow_a, slow_b) = (end(0, "wlan0"), end(1, "wlan0"));
    let over_fast = vec![direct(fast_a, fast_b), direct(fast_b, fast_a)];
    let over_slow = vec![direct(slow_a, slow_b), direct(slow_b, slow_a)];
    let two = vec![(fast_a, fast_b), (slow_a, slow_b)];
    Run {
        name: "E2",
        about: "failover: two nodes share a fast and a slower network; the fast one goes and returns",
        nodes: 2,
        networks: vec![
            Network {
                name: "fast",
                ends: vec![fast_a, fast_b],
                delay: 0,
            },
            Network {
                name: "slow",
                ends: vec![slow_a, slow_b],
                delay: 20,
            },
        ],
        phases: vec![
            Phase {
                name: "both up",
                acts: vec![Act::Start(0), Act::Start(1)],
                within: 20_000,
                hold: 20_000,
                links: two.clone(),
                toward: over_fast.clone(),
                moves: None,
            },
            Phase {
                name: "the fast one down",
                acts: vec![Act::Down(fast_a)],
                within: 10_000,
                hold: 20_000,
                links: vec![(slow_a, slow_b)],
                toward: over_slow,
                moves: Some(1),
            },
            Phase {
                name: "the fast one back",
                acts: vec![Act::Up(fast_a)],
                within: 20_000,
                hold: 20_000,
                links: two,
                toward: over_fast,
                moves: Some(1),
            },
        ],
        deliveries: both(0, 1),
    }
}

fn one_lan() -> Run {
    let (cable, wifi) = (end(0, "eth0"), end(0, "wlan0"));
    let (wired, wireless) = (end(1, "eth0"), end(2, "wlan0"));
    Run {
        name: "E3",
        about: "one LAN: n0 has two interfaces in it, n1 a wired one, n2 a wireless one",
        nodes: 3,
        networks: vec![Network {
            name: "lan",
            ends: vec![cable, wifi, wired, wireless],
            delay: 0,
        }],
        phases: vec![Phase {
            name: "linked",
            acts: vec![Act::Start(0), Act::Start(1), Act::Start(2)],
            within: 20_000,
            hold: 30_000,
            links: vec![
                (cable, wired),
                (wifi, wired),
                (cable, wireless),
                (wifi, wireless),
                (wired, wireless),
            ],
            toward: vec![direct(wired, wireless), direct(wireless, wired)],
            moves: None,
        }],
        deliveries: [both(0, 1), both(0, 2), both(1, 2)].concat(),
    }
}

fn nobody_there() -> Run {
    let (a, b, late) = (end(0, "eth0"), end(1, "eth0"), end(2, "eth0"));
    let idle = end(0, "idle0");
    let unmoved = vec![direct(a, b), direct(b, a)];
    let pair = vec![(a, b)];
    let three = vec![(a, b), (a, late), (b, late)];
    let mut plugged = three.clone();
    plugged.extend([(idle, b), (idle, late)]);
    Run {
        name: "E4",
        about: "nobody there: n0 gets an interface whose far end has no node, and later the LAN on it",
        nodes: 3,
        networks: vec![
            Network {
                name: "lan",
                ends: vec![a, b, late],
                delay: 0,
            },
            Network {
                name: "empty",
                ends: vec![idle],
                delay: 0,
            },
        ],
        phases: vec![
            Phase {
                name: "without it",
                acts: vec![Act::Down(idle), Act::Start(0), Act::Start(1)],
                within: 20_000,
                hold: 15_000,
                links: pair.clone(),
                toward: unmoved.clone(),
                moves: None,
            },
            Phase {
                name: "with it",
                acts: vec![Act::Up(idle)],
                within: 0,
                hold: 30_000,
                links: pair,
                toward: unmoved.clone(),
                moves: Some(0),
            },
            Phase {
                name: "a node starts on the LAN",
                acts: vec![Act::Start(2)],
                within: 20_000,
                hold: 15_000,
                links: three,
                toward: unmoved.clone(),
                moves: Some(0),
            },
            Phase {
                name: "the LAN on it",
                acts: vec![Act::Plug {
                    end: idle,
                    network: "lan",
                }],
                within: 20_000,
                hold: 15_000,
                links: plugged,
                toward: unmoved,
                moves: Some(0),
            },
        ],
        deliveries: both(0, 1),
    }
}

const NEAR: Millis = 1;
const FAR: Millis = 40;

fn two_paths() -> Run {
    let (a_up, a_down) = (end(0, "eth0"), end(0, "eth1"));
    let (up_a, up_d) = (end(1, "eth0"), end(1, "eth1"));
    let (down_a, down_d) = (end(2, "eth0"), end(2, "eth1"));
    let (d_up, d_down) = (end(3, "eth0"), end(3, "eth1"));
    let network = |name, x, y, delay| Network {
        name,
        ends: vec![x, y],
        delay,
    };
    let links = vec![
        (a_up, up_a),
        (up_d, d_up),
        (a_down, down_a),
        (down_d, d_down),
    ];
    let up = vec![via(a_up, 1, 3), via(d_up, 1, 0)];
    let down = vec![via(a_down, 2, 3), via(d_down, 2, 0)];
    let delays = |upper, lower| {
        [
            ("up-a", upper),
            ("up-d", upper),
            ("down-a", lower),
            ("down-d", lower),
        ]
        .map(|(network, delay)| Act::Delay { network, delay })
        .to_vec()
    };
    Run {
        name: "E5",
        about: "two paths from n0 to n3, by n1 and by n2, of different delays, which swap twice",
        nodes: 4,
        networks: vec![
            network("up-a", a_up, up_a, NEAR),
            network("up-d", up_d, d_up, NEAR),
            network("down-a", a_down, down_a, FAR),
            network("down-d", down_d, d_down, FAR),
        ],
        phases: vec![
            Phase {
                name: "by n1",
                acts: (0..4).map(Act::Start).collect(),
                within: 30_000,
                hold: 40_000,
                links: links.clone(),
                toward: up.clone(),
                moves: None,
            },
            Phase {
                name: "by n2",
                acts: delays(FAR, NEAR),
                within: 45_000,
                hold: 40_000,
                links: links.clone(),
                toward: down,
                moves: Some(1),
            },
            Phase {
                name: "by n1 again",
                acts: delays(NEAR, FAR),
                within: 45_000,
                hold: 40_000,
                links,
                toward: up,
                moves: Some(1),
            },
        ],
        deliveries: both(0, 3),
    }
}

pub(crate) fn port(end: End) -> String {
    format!("n{}-{}", end.node, end.interface)
}

pub(crate) fn namespaces(names: &Names, run: &Run) -> Vec<String> {
    (0..run.nodes)
        .map(|node| names.namespace(node))
        .chain([names.switch()])
        .collect()
}

fn delayed(names: &Names, end: End, delay: Millis) -> Option<Invocation> {
    let shape = Shape {
        delay,
        ..Shape::default()
    };
    shape_of(&names.namespace(end.node), end.interface, &shape, false)
}

fn set(ns: &str, interface: &str, state: &[&str]) -> Invocation {
    let mut args = vec!["-n", ns, "link", "set", "dev", interface];
    args.extend(state);
    Invocation::ip(&args)
}

pub(crate) fn setup(names: &Names, run: &Run) -> Vec<Invocation> {
    let switch = names.switch();
    let mut calls: Vec<Invocation> = (0..run.nodes)
        .flat_map(|node| host(&names.namespace(node)))
        .collect();
    calls.push(Invocation::ip(&["netns", "add", &switch]));
    calls.push(Invocation::ip(&[
        "netns",
        "exec",
        &switch,
        "sysctl",
        "-qw",
        "net.ipv6.conf.all.disable_ipv6=1",
        "net.ipv6.conf.default.disable_ipv6=1",
    ]));
    for network in &run.networks {
        calls.push(Invocation::ip(&[
            "-n",
            &switch,
            "link",
            "add",
            network.name,
            "type",
            "bridge",
        ]));
        calls.push(set(&switch, network.name, &["up"]));
        for &end in &network.ends {
            let (ns, port) = (names.namespace(end.node), port(end));
            calls.push(Invocation::ip(&[
                "link",
                "add",
                end.interface,
                "netns",
                &ns,
                "type",
                "veth",
                "peer",
                "name",
                &port,
                "netns",
                &switch,
            ]));
            calls.push(set(&switch, &port, &["master", network.name]));
            calls.push(set(&switch, &port, &["up"]));
            calls.extend(delayed(names, end, network.delay));
            calls.push(set(&ns, end.interface, &["up"]));
        }
    }
    calls
}

pub(crate) fn invocations(names: &Names, run: &Run, act: Act) -> Vec<Invocation> {
    match act {
        Act::Start(_) => Vec::new(),
        Act::Down(end) => vec![set(&names.namespace(end.node), end.interface, &["down"])],
        Act::Up(end) => vec![set(&names.namespace(end.node), end.interface, &["up"])],
        Act::Plug { end, network } => {
            vec![set(&names.switch(), &port(end), &["master", network])]
        }
        Act::Delay { network, delay } => run
            .networks
            .iter()
            .filter(|n| n.name == network)
            .flat_map(|n| &n.ends)
            .filter_map(|&end| delayed(names, end, delay))
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;

    fn lines(calls: &[Invocation]) -> Vec<String> {
        calls.iter().map(ToString::to_string).collect()
    }

    fn named(name: &str) -> Run {
        runs().into_iter().find(|run| run.name == name).unwrap()
    }

    type Pairs = BTreeSet<(End, End)>;

    fn pairs(links: &[(End, End)]) -> Pairs {
        let pairs: Pairs = links.iter().map(|&(a, b)| (a.min(b), a.max(b))).collect();
        assert_eq!(pairs.len(), links.len(), "{links:?}");
        pairs
    }

    fn sharing(networks: &BTreeMap<End, &str>, up: &BTreeSet<End>, started: &[usize]) -> Pairs {
        let here: Vec<(&End, &&str)> = networks
            .iter()
            .filter(|(end, _)| up.contains(end) && started.contains(&end.node))
            .collect();
        here.iter()
            .flat_map(|(a, on)| {
                here.iter()
                    .filter(move |(b, other)| a.node < b.node && on == other)
                    .map(|(b, _)| (**a, **b))
            })
            .collect()
    }

    #[test]
    fn every_phase_expects_one_link_for_each_pair_of_interfaces_that_share_a_network() {
        for run in runs() {
            let mut on: BTreeMap<End, &str> = run
                .networks
                .iter()
                .flat_map(|n| n.ends.iter().map(|&end| (end, n.name)))
                .collect();
            let mut up: BTreeSet<End> = on.keys().copied().collect();
            let mut started = Vec::new();
            for phase in &run.phases {
                for act in &phase.acts {
                    match *act {
                        Act::Start(node) => started.push(node),
                        Act::Down(end) => assert!(up.remove(&end), "{} {end}", run.name),
                        Act::Up(end) => assert!(up.insert(end), "{} {end}", run.name),
                        Act::Plug { end, network } => {
                            assert!(on.insert(end, network).is_some(), "{} {end}", run.name);
                        }
                        Act::Delay { .. } => {}
                    }
                }
                assert_eq!(
                    pairs(&phase.links),
                    sharing(&on, &up, &started),
                    "{} {}",
                    run.name,
                    phase.name
                );
                for toward in &phase.toward {
                    let hop = phase.links.iter().any(|&(a, b)| {
                        [(a, b), (b, a)].iter().any(|(own, other)| {
                            own.node == toward.from
                                && other.node == toward.next_hop
                                && toward.over.is_none_or(|over| over == own.interface)
                        })
                    });
                    assert!(hop, "{} {}: {toward:?}", run.name, phase.name);
                }
            }
            assert_eq!(started.len(), run.nodes, "{}", run.name);
            assert_eq!(started.iter().collect::<BTreeSet<_>>().len(), run.nodes);
        }
    }

    #[test]
    fn the_runs_are_e1_to_e5_and_each_delivers_both_ways_from_the_first_phase_on() {
        let runs = runs();
        let names: Vec<&str> = runs.iter().map(|run| run.name).collect();
        assert_eq!(names, ["E1", "E2", "E3", "E4", "E5"]);
        for run in &runs {
            assert!(!run.deliveries.is_empty(), "{}", run.name);
            let first = run.phases.first().unwrap();
            for delivery in &run.deliveries {
                let Delivery { from, to } = *delivery;
                assert!(run.deliveries.contains(&Delivery { from: to, to: from }));
                assert!(first.acts.contains(&Act::Start(from)), "{}", run.name);
            }
            assert!(run.phases.iter().skip(1).all(|p| p.moves.is_some()));
        }
    }

    #[test]
    fn messages_go_out_each_second_from_the_first_settling_on_and_every_node_is_asked() {
        let run = named("E2");
        let timeline = timeline(&run);
        assert!(timeline.is_sorted_by_key(|&(at, _)| at));
        let phases: Vec<Millis> = timeline
            .iter()
            .filter(|(_, due)| matches!(due, Due::Phase(_)))
            .map(|&(at, _)| at)
            .collect();
        assert_eq!(phases, [0, 40_000, 70_000]);
        let there: Vec<Millis> = timeline
            .iter()
            .filter(|(_, due)| matches!(due, Due::Probe { delivery, .. } if delivery.from == 0))
            .map(|&(at, _)| at)
            .collect();
        let each_second: Vec<Millis> = (20..110).map(|second| second * 1_000).collect();
        assert_eq!(
            there, each_second,
            "through the cut at 40 s and the return at 70 s"
        );
        let mut numbers: Vec<usize> = timeline
            .iter()
            .filter_map(|(_, due)| match due {
                Due::Probe { number, .. } => Some(*number),
                _ => None,
            })
            .collect();
        numbers.dedup();
        assert_eq!(numbers, (0..180).collect::<Vec<_>>());
        let rounds = timeline.iter().filter(|(_, due)| *due == Due::Round);
        assert_eq!(rounds.count(), rounds_in(run.duration()));
    }

    #[test]
    fn a_node_is_a_namespace_and_a_network_a_bridge_in_one_more() {
        let names = Names::of_process(42);
        let run = named("E2");
        assert_eq!(
            namespaces(&names, &run),
            ["mddil-42-n0", "mddil-42-n1", "mddil-42-sw"]
        );
        let calls = lines(&setup(&names, &run));
        let hosts: Vec<String> = [0, 1]
            .iter()
            .flat_map(|&n| lines(&host(&names.namespace(n))))
            .collect();
        assert_eq!(calls[..6], hosts[..]);
        assert_eq!(
            calls[6..20],
            [
                "ip netns add mddil-42-sw",
                "ip netns exec mddil-42-sw sysctl -qw net.ipv6.conf.all.disable_ipv6=1 net.ipv6.conf.default.disable_ipv6=1",
                "ip -n mddil-42-sw link add fast type bridge",
                "ip -n mddil-42-sw link set dev fast up",
                "ip link add eth0 netns mddil-42-n0 type veth peer name n0-eth0 netns mddil-42-sw",
                "ip -n mddil-42-sw link set dev n0-eth0 master fast",
                "ip -n mddil-42-sw link set dev n0-eth0 up",
                "ip -n mddil-42-n0 link set dev eth0 up",
                "ip link add eth0 netns mddil-42-n1 type veth peer name n1-eth0 netns mddil-42-sw",
                "ip -n mddil-42-sw link set dev n1-eth0 master fast",
                "ip -n mddil-42-sw link set dev n1-eth0 up",
                "ip -n mddil-42-n1 link set dev eth0 up",
                "ip -n mddil-42-sw link add slow type bridge",
                "ip -n mddil-42-sw link set dev slow up",
            ]
        );
        assert!(calls.contains(
            &"tc -n mddil-42-n1 qdisc replace dev wlan0 root netem delay 20ms".to_owned()
        ));
    }

    #[test]
    fn every_name_fits_an_interface_and_no_two_in_a_namespace_are_the_same() {
        for run in runs() {
            let ends: Vec<End> = run.networks.iter().flat_map(|n| n.ends.clone()).collect();
            assert_eq!(ends.iter().collect::<BTreeSet<_>>().len(), ends.len());
            let switch: Vec<String> = ends
                .iter()
                .map(|&end| port(end))
                .chain(run.networks.iter().map(|n| n.name.to_owned()))
                .collect();
            assert_eq!(switch.iter().collect::<BTreeSet<_>>().len(), switch.len());
            assert!(switch.iter().all(|name| name.len() <= 15), "{switch:?}");
        }
    }

    #[test]
    fn an_act_sets_an_interface_a_port_or_the_delay_of_both_ends_of_a_network() {
        let names = Names::of_process(7);
        let (lan, paths) = (named("E4"), named("E5"));
        let idle = end(0, "idle0");
        let of = |run: &Run, act| lines(&invocations(&names, run, act));
        assert_eq!(
            of(&lan, Act::Down(idle)),
            ["ip -n mddil-7-n0 link set dev idle0 down"]
        );
        assert_eq!(
            of(&lan, Act::Up(idle)),
            ["ip -n mddil-7-n0 link set dev idle0 up"]
        );
        let plug = Act::Plug {
            end: idle,
            network: "lan",
        };
        assert_eq!(
            of(&lan, plug),
            ["ip -n mddil-7-sw link set dev n0-idle0 master lan"]
        );
        let delay = Act::Delay {
            network: "down-d",
            delay: NEAR,
        };
        assert_eq!(
            of(&paths, delay),
            [
                "tc -n mddil-7-n2 qdisc replace dev eth1 root netem delay 1ms",
                "tc -n mddil-7-n3 qdisc replace dev eth1 root netem delay 1ms",
            ]
        );
        assert_eq!(of(&paths, Act::Start(0)), Vec::<String>::new());
    }
}
