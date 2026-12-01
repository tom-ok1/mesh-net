//! What the netns run plays and how: the scenarios and profiles of docs/adr/0023's
//! netns run, and a scenario on a profile turned into what the process player does
//! and when, for one back end. Pure, so the translation is tested where it cannot
//! run.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

use coordination_node::MemberRecord;
use tracing::level_filters::LevelFilter;

use super::args::Backend;
use super::player::PlayError;
use super::profiles::{named, stalls};
use super::scenario::{Action, Profile, Scenario};
use super::scenarios::{self, SCENARIOS};
use super::transcript::{Command, Millis, hex};

/// The profiles of the netns run (docs/adr/0023, The netns run, and docs/adr/0031),
/// in the order it plays them; each is one of the shared [`profiles::PROFILES`] or
/// one of [`profiles::NETNS_ONLY`], which give L7 and L8.
pub(crate) const PROFILES: [&str; 8] = [
    "clear",
    "limited-64k",
    "limited-9k6",
    "disrupted-250ms",
    "intermittent-5-30",
    "denied-120s",
    "lossy-100ms",
    "beacon-loss-50",
];

/// The port every node listens on in its own namespace.
pub(crate) const NETNS_PORT: u16 = 7_300;

/// Which scenarios of [`SCENARIOS`] the run plays on a profile: the nominal load on
/// every one, the restart of a node on clear links, and the light load on a limited
/// link, both of `limited-9k6`'s loads included: the nominal one above what the link
/// carries and the light one below.
fn plays(scenario: &str, profile: &Profile) -> bool {
    match scenario {
        "nominal" => true,
        "restart" => profile.name == "clear",
        "light" => profile.forward.rate_bps.is_some(),
        _ => false,
    }
}

/// The scenario `name` on `profile` with `seed`, as both runs play it
/// ([`scenarios::named`]), with the name of its load.
pub(crate) fn scenario(name: &str, profile: &Profile, seed: u64) -> Option<Entry> {
    let (scenario, load) = scenarios::named(name, profile, seed)?;
    Some(Entry {
        scenario,
        profile: profile.clone(),
        load,
    })
}

/// One scenario on one profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) scenario: Scenario,
    pub(crate) profile: Profile,
    /// The name of the scenario's load (docs/adr/0023, Conditions and load).
    pub(crate) load: &'static str,
}

/// The run of docs/adr/0023: on every profile, in order, the scenarios of
/// [`SCENARIOS`] it plays there ([`plays`]); the first is the nominal load on the
/// clear control. Only the scenarios and profiles named in the filters, when they
/// are not empty. Returns the entries and the profiles and scenarios asked for that
/// are not defined.
pub(crate) fn matrix(
    seed: u64,
    scenarios: &[String],
    profiles: &[String],
) -> (Vec<Entry>, Vec<String>) {
    let wanted = |list: &[String], name: &str| list.is_empty() || list.iter().any(|n| n == name);
    let mut entries = Vec::new();
    let mut missing = Vec::new();
    for name in PROFILES.iter().filter(|&&p| wanted(profiles, p)) {
        let Some(profile) = named(name) else {
            missing.push((*name).to_owned());
            continue;
        };
        for kind in SCENARIOS {
            if wanted(scenarios, kind)
                && plays(kind, &profile)
                && let Some(entry) = scenario(kind, &profile, seed)
            {
                entries.push(entry);
            }
        }
    }
    missing.extend(
        profiles
            .iter()
            .filter(|p| !PROFILES.contains(&p.as_str()))
            .cloned(),
    );
    missing.extend(
        scenarios
            .iter()
            .filter(|s| !SCENARIOS.contains(&s.as_str()))
            .cloned(),
    );
    (entries, missing)
}

/// Share `k` of `n` of the cells, `1 <= k <= n` (`--partition K/N`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Partition {
    k: usize,
    n: usize,
}

impl Partition {
    /// Share `k` of `n`, or `None` unless `1 <= k <= n`.
    pub(crate) fn new(k: usize, n: usize) -> Option<Partition> {
        (1 <= k && k <= n).then_some(Partition { k, n })
    }
}

impl std::fmt::Display for Partition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.k, self.n)
    }
}

/// Share `partition` of `cells`, dealt out in turn in their order: cell `i` goes to
/// share `i mod n + 1`, so the `n` shares together are every cell, each once. A
/// share that holds no cell is an error.
pub(crate) fn share<T>(cells: Vec<T>, partition: Partition) -> Result<Vec<T>, String> {
    let selected = cells.len();
    let share: Vec<T> = cells
        .into_iter()
        .skip(partition.k - 1)
        .step_by(partition.n)
        .collect();
    if share.is_empty() {
        return Err(format!(
            "`--partition {partition}`: share {} of {} of the {selected} cells selected holds no cell",
            partition.k, partition.n
        ));
    }
    Ok(share)
}

/// What the process player does at one time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Act {
    /// Start a process for the node.
    Start(usize),
    /// Kill the node's process.
    Stop(usize),
    /// Write a command to the node's stdin.
    Command { node: usize, command: Command },
    /// Two nodes with no link between them: out of range for the run, which needs no
    /// change and is only marked.
    Unlinked { a: usize, b: usize },
    /// Set the link between `a` and `b` up or down.
    Range { a: usize, b: usize, in_range: bool },
    /// Stall the direction from `from` to `to` for `length`.
    Stall {
        from: usize,
        to: usize,
        length: Millis,
    },
    /// End the stall of the direction from `from` to `to`.
    Unstall { from: usize, to: usize },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Timed {
    pub(crate) at: Millis,
    pub(crate) act: Act,
}

fn is_link(scenario: &Scenario, a: usize, b: usize) -> bool {
    scenario
        .links
        .iter()
        .any(|&(x, y)| (x, y) == (a, b) || (y, x) == (a, b))
}

/// What the process player does to play `scenario` on `profile` with `backend`, in
/// order of time, or why it cannot.
pub(crate) fn plan(
    scenario: &Scenario,
    profile: &Profile,
    backend: Backend,
) -> Result<Vec<Timed>, PlayError> {
    let refuse = |why: String| Err(PlayError::Unsupported(why));
    match backend {
        Backend::Local if !profile.is_unshaped() => {
            return refuse(format!(
                "`{}` shapes its links, and --local gives clear links only",
                profile.name
            ));
        }
        _ => {}
    }
    let mut timed = Vec::new();
    for step in scenario.timeline(profile) {
        let act = match step.action {
            Action::Start(node) => Act::Start(node),
            Action::Stop(node) => Act::Stop(node),
            Action::Command { node, command } => Act::Command { node, command },
            Action::Range { a, b, in_range } if is_link(scenario, a, b) => {
                if backend == Backend::Local {
                    return refuse(format!(
                        "at {} ms n{a} and n{b} go {} range, and --local cannot take a link out of range",
                        step.at,
                        if in_range { "into" } else { "out of" }
                    ));
                }
                Act::Range { a, b, in_range }
            }
            Action::Range {
                a,
                b,
                in_range: false,
            } => Act::Unlinked { a, b },
            Action::Range { a, b, .. } => {
                return refuse(format!(
                    "at {} ms n{a} and n{b} come into range, and there is no link between them",
                    step.at
                ));
            }
        };
        timed.push(Timed { at: step.at, act });
    }
    for stall in stalls(scenario, profile) {
        let (from, to, length) = (stall.from, stall.to, stall.length);
        timed.push(Timed {
            at: stall.at,
            act: Act::Stall { from, to, length },
        });
        timed.push(Timed {
            at: stall.at + length,
            act: Act::Unstall { from, to },
        });
    }
    timed.sort_by_key(|t| t.at);
    Ok(timed)
}

/// Where the nodes listen with `--local`: node `i` on 127.0.0.1, port `base + i`.
pub(crate) fn local_addresses(nodes: usize, base_port: u16) -> Result<Vec<SocketAddr>, String> {
    (0..nodes)
        .map(|node| {
            u16::try_from(node)
                .ok()
                .and_then(|n| base_port.checked_add(n))
                .map(|port| SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
                .ok_or_else(|| format!("base port {base_port} leaves no port for n{node}"))
        })
        .collect()
}

/// How one node process is started: the program and its arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Spawn {
    pub(crate) program: String,
    pub(crate) args: Vec<String>,
}

/// Where a node runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Place {
    /// In this namespace, listening on [`NETNS_PORT`], discovering its neighbours.
    Namespace(String),
    /// On loopback, at its index in these addresses, dialling the nodes it links to.
    Loopback(Vec<SocketAddr>),
}

/// How to start node `index` of `scenario` with key `seed` at `place`, logging from
/// `log` up.
pub(crate) fn spawn(
    node_program: &str,
    scenario: &Scenario,
    index: usize,
    members: &[MemberRecord],
    seed: [u8; 32],
    place: &Place,
    log: LevelFilter,
) -> Spawn {
    let members = members
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let mut args = vec![
        "node".to_owned(),
        "--index".to_owned(),
        index.to_string(),
        "--members".to_owned(),
        members,
        "--seed".to_owned(),
        hex(&seed),
        "--log".to_owned(),
        log.to_string(),
    ];
    match place {
        Place::Namespace(ns) => {
            args.push("--listen".to_owned());
            args.push(SocketAddr::from((Ipv6Addr::UNSPECIFIED, NETNS_PORT)).to_string());
            let mut command = vec![
                "netns".to_owned(),
                "exec".to_owned(),
                ns.clone(),
                node_program.to_owned(),
            ];
            command.extend(args);
            Spawn {
                program: "ip".to_owned(),
                args: command,
            }
        }
        Place::Loopback(addresses) => {
            let listen = addresses
                .get(index)
                .map(ToString::to_string)
                .unwrap_or_default();
            let dial: Vec<String> = scenario
                .links
                .iter()
                .filter(|&&(a, _)| a == index)
                .filter_map(|&(_, b)| addresses.get(b))
                .map(ToString::to_string)
                .collect();
            args.extend(["--listen".to_owned(), listen]);
            if !dial.is_empty() {
                args.extend(["--dial".to_owned(), dial.join(",")]);
            }
            args.push("--no-discover".to_owned());
            Spawn {
                program: node_program.to_owned(),
                args,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::profiles::{self, NETNS_ONLY};
    use super::super::scenario::{Contact, FAULT_AT, Fault, FaultKind, Shape, Stall};
    use super::*;

    fn shaped(name: &str) -> Profile {
        Profile {
            name: name.into(),
            forward: Shape {
                delay: 250,
                jitter: 50,
                stalls: vec![Stall {
                    at: 20_000,
                    length: 2_000,
                }],
                ..Shape::default()
            },
            back: Shape::default(),
            contact: Contact::Always,
        }
    }

    fn denied() -> Profile {
        Profile {
            name: "denied-120s".into(),
            contact: Contact::Gap {
                from: 30_000,
                length: 120_000,
            },
            ..Profile::clear()
        }
    }

    #[test]
    fn the_run_is_the_clear_control_and_the_restart_then_one_nominal_load_per_profile() {
        let (entries, missing) = matrix(3, &[], &[]);
        let played: Vec<(String, String)> = entries
            .iter()
            .map(|e| (e.scenario.name.clone(), e.profile.name.clone()))
            .collect();
        assert_eq!(played.first(), Some(&("nominal".into(), "clear".into())));
        assert_eq!(played.get(1), Some(&("restart".into(), "clear".into())));
        assert_eq!(played.len() + missing.len(), PROFILES.len() + 3);
        assert!(played.contains(&("light".into(), "limited-64k".into())));
        assert!(played.contains(&("nominal".into(), "limited-9k6".into())));
        assert!(played.contains(&("light".into(), "limited-9k6".into())));
        assert!(played.contains(&("nominal".into(), "lossy-100ms".into())));
        assert!(played.contains(&("nominal".into(), "beacon-loss-50".into())));
        assert!(entries.iter().all(|e| e.scenario.seed == 3));
        let (only, missing) = matrix(3, &["restart".into()], &["clear".into(), "bogus".into()]);
        assert_eq!(only.len(), 1);
        assert_eq!(
            only.first().map(|e| e.scenario.name.as_str()),
            Some("restart")
        );
        assert_eq!(missing, ["bogus"]);
    }

    fn cell(entry: &Entry) -> (String, String) {
        (entry.scenario.name.clone(), entry.profile.name.clone())
    }

    #[test]
    fn the_shares_of_the_run_deal_its_cells_out_in_turn_each_once_in_order() {
        let (cells, _) = matrix(1, &[], &[]);
        let cells: Vec<(String, String)> = cells.iter().map(cell).collect();
        assert!(cells.len() > 4);
        for n in 1..=cells.len() + 2 {
            let shares: Vec<Vec<(String, String)>> = (1..=n)
                .map(|k| {
                    let dealt = share(cells.clone(), Partition::new(k, n).unwrap());
                    assert_eq!(dealt.is_err(), k > cells.len(), "{k}/{n}");
                    dealt.unwrap_or_default()
                })
                .collect();
            assert_eq!(shares.iter().map(Vec::len).sum::<usize>(), cells.len());
            for (i, played) in cells.iter().enumerate() {
                assert_eq!(shares[i % n].get(i / n), Some(played), "{i} in {n} shares");
                let holding = shares.iter().filter(|s| s.contains(played)).count();
                assert_eq!(holding, 1, "{played:?} in {n} shares");
            }
        }
    }

    #[test]
    fn a_share_of_the_cells_the_filters_select_is_never_empty() {
        let (clear, _) = matrix(1, &[], &["clear".into()]);
        let second = share(clear.clone(), Partition::new(2, 2).unwrap()).unwrap();
        assert_eq!(
            second.iter().map(cell).collect::<Vec<_>>(),
            [("restart".to_owned(), "clear".to_owned())]
        );
        let empty = share(clear, Partition::new(3, 4).unwrap());
        assert!(
            matches!(&empty, Err(why) if why.contains("3/4") && why.contains("2 cells")),
            "{empty:?}"
        );
        let (none, _) = matrix(1, &["restart".into()], &["limited-64k".into()]);
        assert!(share(none, Partition::new(1, 1).unwrap()).is_err());
        let (all, _) = matrix(1, &[], &[]);
        let past = all.len() + 1;
        assert!(share(all, Partition::new(past, past).unwrap()).is_err());
    }

    #[test]
    fn a_partition_is_k_of_n_from_one() {
        assert_eq!(
            Partition::new(2, 4).map(|p| p.to_string()),
            Some("2/4".into())
        );
        assert_eq!(
            Partition::new(1, 1).map(|p| p.to_string()),
            Some("1/1".into())
        );
        for (k, n) in [(0, 4), (5, 4), (0, 0), (1, 0)] {
            assert_eq!(Partition::new(k, n), None, "{k}/{n}");
        }
    }

    #[test]
    fn every_profile_of_the_run_is_a_shared_one_and_lasts_past_its_faults() {
        for name in PROFILES {
            assert!(
                profiles::PROFILES.contains(&name) || NETNS_ONLY.contains(&name),
                "{name}"
            );
        }
        let duration = |profile: &Profile| {
            scenario("nominal", profile, 1).map(|entry| entry.scenario.duration)
        };
        assert_eq!(duration(&Profile::clear()), Some(120_000));
        assert_eq!(duration(&denied()), Some(150_000 + profiles::AFTER));
        assert!(scenario("bogus", &Profile::clear(), 1).is_none());
    }

    #[test]
    fn the_plan_starts_every_node_marks_the_unlinked_pairs_and_ends_with_final_samples() {
        let scenario = Scenario::nominal("n", 1, 60_000);
        let plan = plan(&scenario, &Profile::clear(), Backend::Local).unwrap();
        let starts: Vec<usize> = plan
            .iter()
            .filter_map(|t| match t.act {
                Act::Start(node) if t.at == 0 => Some(node),
                _ => None,
            })
            .collect();
        assert_eq!(starts, [0, 1, 2, 3, 4]);
        let unlinked = plan
            .iter()
            .filter(|t| matches!(t.act, Act::Unlinked { .. }))
            .count();
        assert_eq!(unlinked, 6);
        let last: Vec<&Act> = plan.iter().rev().take(5).map(|t| &t.act).collect();
        assert!(last.iter().all(|act| matches!(
            act,
            Act::Command {
                command: Command::Final,
                ..
            }
        )));
        assert!(plan.windows(2).all(|w| w.iter().map(|t| t.at).is_sorted()));
    }

    #[test]
    fn local_refuses_a_shape_and_a_link_out_of_range_and_netns_plays_both() {
        let scenario = Scenario::nominal("n", 1, 200_000);
        assert!(matches!(
            plan(&scenario, &shaped("disrupted-250ms"), Backend::Local),
            Err(PlayError::Unsupported(why)) if why.contains("disrupted-250ms")
        ));
        assert!(matches!(
            plan(&scenario, &denied(), Backend::Local),
            Err(PlayError::Unsupported(why)) if why.contains("out of range")
        ));
        let gap = plan(&scenario, &denied(), Backend::Netns).unwrap();
        let ranges: Vec<(Millis, usize, usize, bool)> = gap
            .iter()
            .filter_map(|t| match t.act {
                Act::Range { a, b, in_range } => Some((t.at, a, b, in_range)),
                _ => None,
            })
            .collect();
        assert_eq!(ranges.len(), 8);
        assert!(ranges.contains(&(30_000 + FAULT_AT, 0, 1, false)));
        assert!(ranges.contains(&(150_000 + FAULT_AT, 3, 4, true)));
        let stalls: Vec<(Millis, usize, usize, bool)> =
            plan(&scenario, &shaped("s"), Backend::Netns)
                .unwrap()
                .iter()
                .filter_map(|t| match t.act {
                    Act::Stall { from, to, .. } => Some((t.at, from, to, true)),
                    Act::Unstall { from, to } => Some((t.at, from, to, false)),
                    _ => None,
                })
                .collect();
        assert_eq!(stalls.len(), 8, "only the forward direction stalls");
        assert!(stalls.contains(&(20_000 + FAULT_AT, 0, 1, true)));
        assert!(stalls.contains(&(22_000 + FAULT_AT, 3, 4, false)));
        let mut lossy = Profile::clear();
        lossy.back.beacon_loss_permille = 100;
        assert!(plan(&scenario, &lossy, Backend::Netns).is_ok());
        assert!(plan(&scenario, &lossy, Backend::Local).is_err());
        let mut extra = scenario.clone();
        extra.faults.push(Fault {
            at: 10_000,
            kind: FaultKind::InRange(0, 4),
        });
        assert!(plan(&extra, &Profile::clear(), Backend::Netns).is_err());
    }

    #[test]
    fn a_node_is_started_in_its_namespace_or_on_loopback_dialling_its_links() {
        let scenario = Scenario::nominal("n", 1, 60_000);
        let members = super::super::player::members(&[[1; 32], [2; 32]]).unwrap();
        let seed = [0xee; 32];
        let netns = spawn(
            "/t/ddil_node",
            &scenario,
            1,
            &members,
            seed,
            &Place::Namespace("mddil-1-n1".into()),
            LevelFilter::TRACE,
        );
        assert_eq!(netns.program, "ip");
        assert_eq!(
            netns.args.join(" "),
            format!(
                "netns exec mddil-1-n1 /t/ddil_node node --index 1 --members {},{} --seed {} --log trace --listen [::]:7300",
                members[0],
                members[1],
                "ee".repeat(32)
            )
        );
        let addresses = local_addresses(5, 47_300).unwrap();
        let local = spawn(
            "/t/ddil_node",
            &scenario,
            1,
            &members,
            seed,
            &Place::Loopback(addresses),
            LevelFilter::INFO,
        );
        assert_eq!(local.program, "/t/ddil_node");
        let tail = local
            .args
            .iter()
            .skip(7)
            .cloned()
            .collect::<Vec<_>>()
            .join(" ");
        assert_eq!(
            tail,
            "--log info --listen 127.0.0.1:47301 --dial 127.0.0.1:47302 --no-discover"
        );
        assert!(local_addresses(3, u16::MAX - 1).is_err());
    }
}
