//! The namespaces, links and shapes of the netns run, as `ip` and `tc` invocations
//! built by pure functions, and [`execute`], the one place that runs them.
//!
//! Every node gets a namespace `<tag>-n<i>`, where the tag is [`PREFIX`] and the
//! harness's process id. Every link of the scenario is one veth pair made straight
//! into the two namespaces, so only linked nodes share a segment, and each end is
//! named `ddil<peer>`. IPv6 is on and duplicate address detection off, so the
//! link-local address that discovery uses (docs/adr/0007) is there as soon as the
//! link is up. A direction is shaped by a netem qdisc on the egress of its sender's
//! end. Beacons are lost by an nftables rule on the input of the receiver's
//! namespace that drops a share of the UDP datagrams to the beacon port arriving on
//! the end of that link, chosen at random (`numgen random`): netem on a whole link
//! cannot tell a beacon from a QUIC packet. Deleting a namespace deletes its ends of
//! the links and its rules.

use std::fmt;
use std::process::Command;

use messaging_node::{DEFAULT_BEACON_PORT, DEFAULT_SEND_WINDOW};

use super::scenario::{Profile, Shape};

/// The start of every namespace the run makes, so `--cleanup` finds them.
pub(crate) const PREFIX: &str = "mddil-";

/// The size netem's packet limit is counted in, for a queue given in bytes.
const PACKET_BYTES: usize = 1_500;

/// The smallest packet QUIC sends with something in it: a short header, one small
/// frame and the tag of its seal. Counting the send window in packets this small
/// gives a limit no sender of the run reaches (docs/adr/0031).
const SMALLEST_PACKET_BYTES: u64 = 64;

/// The netem limit of a direction with a rate, in packets. The radio of the
/// in-process run never drops what a link carries: a sender whose bytes fill its
/// buffer waits (docs/adr/0023). netem cannot make a sender wait; it drops what
/// passes its limit, and QUIC then sends it again and slows down, which the radio
/// never does. What QUIC may have unacknowledged on a link is its send window
/// (docs/adr/0026, L17), so a limit that holds the send window in the smallest
/// packets drops nothing a node sends, and the bytes wait in quinn, as they wait in
/// the writer above the radio. The radio's own buffer (`queue_bytes`) is a figure of
/// its model, not of the link, and is kept only as a floor.
pub(crate) fn limit(queue_bytes: usize) -> u64 {
    let radio = u64::try_from(queue_bytes.div_ceil(PACKET_BYTES)).unwrap_or(u64::MAX);
    radio
        .max(DEFAULT_SEND_WINDOW.div_ceil(SMALLEST_PACKET_BYTES))
        .max(1)
}

/// What the profiles of a run need of the system beyond namespaces and veth pairs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Needs {
    /// A netem qdisc: a delay, a rate, a loss or a stall.
    pub(crate) netem: bool,
    /// nftables: beacons lost.
    pub(crate) nft: bool,
}

/// Whether `profile` puts a netem qdisc on some direction: a shape other than lost
/// beacons, or a stall.
pub(crate) fn shapes(profile: &Profile) -> bool {
    [&profile.forward, &profile.back].iter().any(|shape| {
        let beacons_aside = Shape {
            beacon_loss_permille: 0,
            ..(*shape).clone()
        };
        netem(&beacons_aside, false).is_some()
    })
}

/// Whether `profile` loses beacons on some direction.
pub(crate) fn loses_beacons(profile: &Profile) -> bool {
    profile.forward.beacon_loss_permille > 0 || profile.back.beacon_loss_permille > 0
}

/// The table and the input chain of the beacon rules in `node`'s namespace.
pub(crate) fn beacon_filter(names: &Names, node: usize) -> Vec<Invocation> {
    let ns = names.namespace(node);
    vec![
        Invocation::ip(&["netns", "exec", &ns, "nft", "add", "table", "inet", "ddil"]),
        Invocation::ip(&[
            "netns",
            "exec",
            &ns,
            "nft",
            "add",
            "chain",
            "inet",
            "ddil",
            "beacons",
            "{ type filter hook input priority 0; policy accept; }",
        ]),
    ]
}

/// Drops `permille` of the beacons `from` sends to `to`, at random: a rule in the
/// chain of [`beacon_filter`] in `to`'s namespace, on the end of their link.
pub(crate) fn beacon_drop(names: &Names, from: usize, to: usize, permille: u16) -> Invocation {
    let port = DEFAULT_BEACON_PORT.to_string();
    let share = permille.to_string();
    let end = Names::interface(from);
    Invocation::ip(&[
        "netns",
        "exec",
        &names.namespace(to),
        "nft",
        "add",
        "rule",
        "inet",
        "ddil",
        "beacons",
        "iifname",
        &end,
        "udp",
        "dport",
        &port,
        "numgen",
        "random",
        "mod",
        "1000",
        "<",
        &share,
        "drop",
    ])
}

/// One program and its arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Invocation {
    pub(crate) program: &'static str,
    pub(crate) args: Vec<String>,
}

impl Invocation {
    pub(crate) fn new(program: &'static str, args: &[&str]) -> Self {
        Self {
            program,
            args: args.iter().map(|&a| a.to_owned()).collect(),
        }
    }

    fn ip(args: &[&str]) -> Self {
        Self::new("ip", args)
    }

    fn with(mut self, args: impl IntoIterator<Item = String>) -> Self {
        self.args.extend(args);
        self
    }
}

impl fmt::Display for Invocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.program)?;
        self.args.iter().try_for_each(|a| write!(f, " {a}"))
    }
}

/// The names of one run's namespaces and interfaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Names {
    tag: String,
}

impl Names {
    /// The names of the run of the harness with process id `pid`.
    pub(crate) fn of_process(pid: u32) -> Self {
        Self {
            tag: format!("{PREFIX}{pid}"),
        }
    }

    pub(crate) fn namespace(&self, node: usize) -> String {
        format!("{}-n{node}", self.tag)
    }

    /// The namespace the environment check makes and deletes.
    pub(crate) fn probe(&self) -> String {
        format!("{}-probe", self.tag)
    }

    /// The end, in `node`'s namespace, of its link to `peer`.
    pub(crate) fn interface(peer: usize) -> String {
        format!("ddil{peer}")
    }
}

/// Makes the namespaces of `nodes` nodes, with IPv6 on and no duplicate address
/// detection, and one veth pair per link, up.
pub(crate) fn setup(names: &Names, nodes: usize, links: &[(usize, usize)]) -> Vec<Invocation> {
    let mut calls = Vec::new();
    for node in 0..nodes {
        let ns = names.namespace(node);
        calls.push(Invocation::ip(&["netns", "add", &ns]));
        calls.push(Invocation::ip(&[
            "netns",
            "exec",
            &ns,
            "sysctl",
            "-qw",
            "net.ipv6.conf.all.disable_ipv6=0",
            "net.ipv6.conf.default.disable_ipv6=0",
            "net.ipv6.conf.all.accept_dad=0",
            "net.ipv6.conf.default.accept_dad=0",
        ]));
        calls.push(Invocation::ip(&["-n", &ns, "link", "set", "lo", "up"]));
    }
    for &(a, b) in links {
        let (ns_a, ns_b) = (names.namespace(a), names.namespace(b));
        let (end_a, end_b) = (Names::interface(b), Names::interface(a));
        calls.push(Invocation::ip(&[
            "link", "add", &end_a, "netns", &ns_a, "type", "veth", "peer", "name", &end_b, "netns",
            &ns_b,
        ]));
    }
    for &(a, b) in links {
        calls.extend(link(names, a, b, true));
    }
    calls
}

/// Sets both ends of the link between `a` and `b` up or down: in and out of range.
pub(crate) fn link(names: &Names, a: usize, b: usize, up: bool) -> Vec<Invocation> {
    let state = if up { "up" } else { "down" };
    [(a, b), (b, a)]
        .iter()
        .map(|&(at, peer)| {
            Invocation::ip(&[
                "-n",
                &names.namespace(at),
                "link",
                "set",
                "dev",
                &Names::interface(peer),
                state,
            ])
        })
        .collect()
}

/// Lists the link-local IPv6 addresses of `node`'s end of its link to `peer`: empty
/// until the address is there.
pub(crate) fn link_local(names: &Names, node: usize, peer: usize) -> Invocation {
    Invocation::ip(&[
        "-n",
        &names.namespace(node),
        "-6",
        "-o",
        "addr",
        "show",
        "dev",
        &Names::interface(peer),
        "scope",
        "link",
    ])
}

/// The netem options of a direction with `shape`, stalled or not; `None` when the
/// direction needs no qdisc. A stall is a loss of every packet for its time, which a
/// QUIC sender retransmits after it; the rate is netem's own, its packet limit is
/// [`limit`], and a loss is netem's random loss of that share of the packets. Lost
/// beacons are not netem's ([`beacon_drop`]).
pub(crate) fn netem(shape: &Shape, stalled: bool) -> Option<Vec<String>> {
    let beacons_aside = Shape {
        beacon_loss_permille: 0,
        ..shape.clone()
    };
    if beacons_aside.is_clear() && !stalled {
        return None;
    }
    let mut options = Vec::new();
    if shape.delay > 0 || shape.jitter > 0 {
        options.push("delay".to_owned());
        options.push(format!("{}ms", shape.delay));
        if shape.jitter > 0 {
            options.push(format!("{}ms", shape.jitter));
        }
    }
    if let Some(rate) = shape.rate_bps {
        options.push("rate".to_owned());
        options.push(format!("{rate}bit"));
    }
    if let Some(bytes) = shape.queue_bytes {
        options.push("limit".to_owned());
        options.push(limit(bytes).to_string());
    }
    if stalled {
        options.push("loss".to_owned());
        options.push("100%".to_owned());
    } else if shape.loss_permille > 0 {
        options.push("loss".to_owned());
        options.push(format!(
            "{}.{}%",
            shape.loss_permille / 10,
            shape.loss_permille % 10
        ));
    }
    Some(options)
}

/// Shapes the direction from `from` to `to`: a netem qdisc on the egress of `from`'s
/// end, replaced whole each time; `None` when the direction stays clear.
pub(crate) fn shape(
    names: &Names,
    from: usize,
    to: usize,
    shape: &Shape,
    stalled: bool,
) -> Option<Invocation> {
    let options = netem(shape, stalled)?;
    Some(
        Invocation::new("tc", &["-n", &names.namespace(from), "qdisc", "replace"])
            .with(["dev".to_owned(), Names::interface(to)])
            .with(["root".to_owned(), "netem".to_owned()])
            .with(options),
    )
}

/// Lists the processes still in a namespace.
pub(crate) fn pids(namespace: &str) -> Invocation {
    Invocation::ip(&["netns", "pids", namespace])
}

/// Kills the processes [`pids`] listed; `None` when there is none.
pub(crate) fn kill(pids_output: &str) -> Option<Invocation> {
    let pids: Vec<String> = pids_output
        .split_whitespace()
        .filter(|p| p.chars().all(|c| c.is_ascii_digit()))
        .map(str::to_owned)
        .collect();
    (!pids.is_empty()).then(|| Invocation::new("kill", &["-KILL"]).with(pids))
}

/// Deletes a namespace and with it its ends of the links.
pub(crate) fn delete(namespace: &str) -> Invocation {
    Invocation::ip(&["netns", "del", namespace])
}

/// Lists every namespace.
pub(crate) fn list() -> Invocation {
    Invocation::ip(&["netns", "list"])
}

/// The namespaces of `ip netns list` that a run of this harness made.
pub(crate) fn ours(list_output: &str) -> Vec<String> {
    list_output
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|name| name.starts_with(PREFIX))
        .map(str::to_owned)
        .collect()
}

/// What the environment check tries, in order, each with what to do when it fails:
/// the tools, a namespace and a veth pair always, netem and nftables when `needs`
/// says so.
pub(crate) fn probe(names: &Names, needs: Needs) -> Vec<(Invocation, &'static str)> {
    let ns = names.probe();
    let mut steps = vec![
        (
            Invocation::ip(&["-V"]),
            "`ip` is missing: install iproute2 (`sudo apt-get install -y iproute2`)",
        ),
        (
            Invocation::new("tc", &["-V"]),
            "`tc` is missing: install iproute2 (`sudo apt-get install -y iproute2`)",
        ),
        (
            Invocation::ip(&["netns", "add", &ns]),
            "cannot make a network namespace: run as root (`sudo -E`), or in a container \
             started with `--privileged`; CAP_NET_ADMIN alone is not enough for \
             `ip netns add`, which also needs CAP_SYS_ADMIN",
        ),
        (
            Invocation::ip(&[
                "link", "add", "probe0", "netns", &ns, "type", "veth", "peer", "name", "probe1",
                "netns", &ns,
            ]),
            "cannot make a veth pair: the kernel lacks the `veth` module \
             (`sudo modprobe veth`)",
        ),
    ];
    if needs.netem {
        steps.push((
            Invocation::new(
                "tc",
                &[
                    "-n", &ns, "qdisc", "add", "dev", "probe0", "root", "netem", "delay", "1ms",
                    "rate", "64000bit",
                ],
            ),
            "cannot add a netem qdisc: the kernel module `sch_netem` is missing. \
             `sudo modprobe sch_netem`; on a GitHub runner or another Ubuntu host it is in \
             the extra modules: `sudo apt-get install -y linux-modules-extra-$(uname -r) \
             && sudo modprobe sch_netem`; in a container, the host's kernel needs it",
        ));
    }
    if needs.nft {
        steps.push((
            Invocation::ip(&["netns", "exec", &ns, "nft", "add", "table", "inet", "ddil"]),
            "cannot add an nftables table, which loses beacons: install nftables \
             (`sudo apt-get install -y nftables`) and load `nf_tables` \
             (`sudo modprobe nf_tables`)",
        ));
    }
    steps
}

/// Why an invocation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Failed {
    pub(crate) invocation: String,
    pub(crate) why: String,
    /// The program does not exist.
    pub(crate) missing: bool,
}

impl fmt::Display for Failed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "`{}`: {}", self.invocation, self.why)
    }
}

/// Runs one invocation to its end and returns its stdout.
pub(crate) fn execute(call: &Invocation) -> Result<String, Failed> {
    let failed = |why: String, missing: bool| Failed {
        invocation: call.to_string(),
        why,
        missing,
    };
    let output = Command::new(call.program)
        .args(&call.args)
        .output()
        .map_err(|e| failed(e.to_string(), e.kind() == std::io::ErrorKind::NotFound))?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(failed(
            format!(
                "{}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr).trim()
            ),
            false,
        ))
    }
}

/// Removes namespaces: kills what still runs in each, then deletes it. Returns what
/// failed; a namespace already gone is not a failure.
pub(crate) fn remove(namespaces: &[String]) -> Vec<Failed> {
    let mut failures = Vec::new();
    for ns in namespaces {
        if let Some(killing) = execute(&pids(ns)).ok().as_deref().and_then(kill) {
            let _ = execute(&killing);
        }
        if let Err(failed) = execute(&delete(ns))
            && !failed.why.contains("No such file")
        {
            failures.push(failed);
        }
    }
    failures
}

#[cfg(test)]
mod tests {
    use super::super::scenario::Stall;
    use super::*;

    fn lines(calls: &[Invocation]) -> Vec<String> {
        calls.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn setup_makes_a_namespace_per_node_and_a_veth_pair_per_link() {
        let names = Names::of_process(42);
        let calls = lines(&setup(&names, 3, &[(0, 1), (1, 2)]));
        assert_eq!(
            calls,
            [
                "ip netns add mddil-42-n0",
                "ip netns exec mddil-42-n0 sysctl -qw net.ipv6.conf.all.disable_ipv6=0 net.ipv6.conf.default.disable_ipv6=0 net.ipv6.conf.all.accept_dad=0 net.ipv6.conf.default.accept_dad=0",
                "ip -n mddil-42-n0 link set lo up",
                "ip netns add mddil-42-n1",
                "ip netns exec mddil-42-n1 sysctl -qw net.ipv6.conf.all.disable_ipv6=0 net.ipv6.conf.default.disable_ipv6=0 net.ipv6.conf.all.accept_dad=0 net.ipv6.conf.default.accept_dad=0",
                "ip -n mddil-42-n1 link set lo up",
                "ip netns add mddil-42-n2",
                "ip netns exec mddil-42-n2 sysctl -qw net.ipv6.conf.all.disable_ipv6=0 net.ipv6.conf.default.disable_ipv6=0 net.ipv6.conf.all.accept_dad=0 net.ipv6.conf.default.accept_dad=0",
                "ip -n mddil-42-n2 link set lo up",
                "ip link add ddil1 netns mddil-42-n0 type veth peer name ddil0 netns mddil-42-n1",
                "ip link add ddil2 netns mddil-42-n1 type veth peer name ddil1 netns mddil-42-n2",
                "ip -n mddil-42-n0 link set dev ddil1 up",
                "ip -n mddil-42-n1 link set dev ddil0 up",
                "ip -n mddil-42-n1 link set dev ddil2 up",
                "ip -n mddil-42-n2 link set dev ddil1 up",
            ]
        );
        assert!(
            calls
                .iter()
                .flat_map(|c| c.split_whitespace())
                .filter(|w| w.starts_with("ddil"))
                .all(|w| w.len() <= 15),
            "an interface name fits IFNAMSIZ"
        );
    }

    #[test]
    fn out_of_range_sets_both_ends_down() {
        let names = Names::of_process(7);
        assert_eq!(
            lines(&link(&names, 2, 3, false)),
            [
                "ip -n mddil-7-n2 link set dev ddil3 down",
                "ip -n mddil-7-n3 link set dev ddil2 down",
            ]
        );
        assert_eq!(
            link_local(&names, 0, 1).to_string(),
            "ip -n mddil-7-n0 -6 -o addr show dev ddil1 scope link"
        );
    }

    #[test]
    fn each_shape_becomes_one_netem_qdisc_on_the_senders_end() {
        let names = Names::of_process(7);
        assert_eq!(shape(&names, 0, 1, &Shape::default(), false), None);
        let disrupted = Shape {
            delay: 250,
            jitter: 50,
            stalls: vec![Stall {
                at: 20_000,
                length: 2_000,
            }],
            ..Shape::default()
        };
        assert_eq!(
            shape(&names, 0, 1, &disrupted, false).map(|c| c.to_string()),
            Some("tc -n mddil-7-n0 qdisc replace dev ddil1 root netem delay 250ms 50ms".into())
        );
        assert_eq!(
            shape(&names, 1, 0, &disrupted, true).map(|c| c.to_string()),
            Some(
                "tc -n mddil-7-n1 qdisc replace dev ddil0 root netem delay 250ms 50ms loss 100%"
                    .into()
            )
        );
        let limited = Shape {
            rate_bps: Some(64_000),
            queue_bytes: Some(16_000),
            ..Shape::default()
        };
        assert_eq!(
            netem(&limited, false),
            Some(
                ["rate", "64000bit", "limit", "256"]
                    .map(String::from)
                    .to_vec()
            )
        );
        let lossy = Shape {
            delay: 100,
            jitter: 20,
            loss_permille: 105,
            beacon_loss_permille: 500,
            ..Shape::default()
        };
        assert_eq!(
            netem(&lossy, false),
            Some(
                ["delay", "100ms", "20ms", "loss", "10.5%"]
                    .map(String::from)
                    .to_vec()
            )
        );
        let beacons_only = Shape {
            beacon_loss_permille: 500,
            ..Shape::default()
        };
        assert_eq!(netem(&beacons_only, false), None);
        let delayed = Shape {
            delay: 5,
            ..Shape::default()
        };
        assert_eq!(
            netem(&delayed, false),
            Some(["delay", "5ms"].map(String::from).to_vec())
        );
        assert_eq!(
            netem(&Shape::default(), true),
            Some(["loss", "100%"].map(String::from).to_vec())
        );
        let stalls_only = Shape {
            stalls: disrupted.stalls.clone(),
            ..Shape::default()
        };
        assert_eq!(netem(&stalls_only, false), Some(Vec::new()));
    }

    #[test]
    fn the_limit_holds_the_send_window_in_the_smallest_packets_at_every_rate() {
        assert_eq!(DEFAULT_SEND_WINDOW, 16 * 1_024);
        assert_eq!(limit(1_200), 256, "limited-9k6: the radio holds one packet");
        assert_eq!(limit(8_000), 256, "limited-64k");
        assert_eq!(
            limit(1_500 * 1_000),
            1_000,
            "a radio that holds more keeps its own"
        );
    }

    #[test]
    fn lost_beacons_are_an_nftables_rule_on_the_input_of_the_receiver() {
        let names = Names::of_process(7);
        assert_eq!(
            lines(&beacon_filter(&names, 1)),
            [
                "ip netns exec mddil-7-n1 nft add table inet ddil",
                "ip netns exec mddil-7-n1 nft add chain inet ddil beacons { type filter hook input priority 0; policy accept; }",
            ]
        );
        assert_eq!(
            beacon_drop(&names, 0, 1, 500).to_string(),
            format!(
                "ip netns exec mddil-7-n1 nft add rule inet ddil beacons iifname ddil0 udp dport {DEFAULT_BEACON_PORT} numgen random mod 1000 < 500 drop"
            )
        );
        let beacons = super::super::profiles::named("beacon-loss-50").unwrap();
        assert!(loses_beacons(&beacons) && !shapes(&beacons));
        let lossy = super::super::profiles::named("lossy-100ms").unwrap();
        assert!(shapes(&lossy) && !loses_beacons(&lossy));
        let clear = super::super::profiles::named("clear").unwrap();
        assert!(!shapes(&clear) && !loses_beacons(&clear));
        let stalled = super::super::profiles::named("disrupted-250ms").unwrap();
        assert!(shapes(&stalled));
    }

    #[test]
    fn cleanup_finds_only_its_namespaces_and_kills_what_runs_in_them() {
        assert_eq!(
            ours("mddil-12-n0 (id: 3)\nother\nmddil-12-n1\n\nmddil-9-probe (id: 0)\n"),
            ["mddil-12-n0", "mddil-12-n1", "mddil-9-probe"]
        );
        assert_eq!(kill("\n"), None);
        assert_eq!(
            kill("123\n456\n").map(|c| c.to_string()),
            Some("kill -KILL 123 456".into())
        );
        assert_eq!(delete("mddil-1-n0").to_string(), "ip netns del mddil-1-n0");
        assert_eq!(pids("mddil-1-n0").to_string(), "ip netns pids mddil-1-n0");
        assert_eq!(list().to_string(), "ip netns list");
    }

    #[test]
    fn the_check_tries_the_tools_a_namespace_a_veth_pair_and_netem_in_that_order() {
        let netem = Needs {
            netem: true,
            nft: false,
        };
        let steps = probe(&Names::of_process(5), netem);
        let calls: Vec<String> = steps.iter().map(|(c, _)| c.to_string()).collect();
        assert_eq!(
            calls,
            [
                "ip -V",
                "tc -V",
                "ip netns add mddil-5-probe",
                "ip link add probe0 netns mddil-5-probe type veth peer name probe1 netns mddil-5-probe",
                "tc -n mddil-5-probe qdisc add dev probe0 root netem delay 1ms rate 64000bit",
            ]
        );
        assert!(steps.iter().any(|(_, hint)| hint.contains("sch_netem")));
        let clear = probe(&Names::of_process(5), Needs::default());
        assert_eq!(clear.len(), 4, "clear links need no netem");
        let beacons = probe(
            &Names::of_process(5),
            Needs {
                netem: false,
                nft: true,
            },
        );
        assert_eq!(
            beacons.last().map(|(c, _)| c.to_string()).as_deref(),
            Some("ip netns exec mddil-5-probe nft add table inet ddil")
        );
    }

    #[test]
    fn a_missing_program_is_told_apart() {
        let failed = execute(&Invocation::new("ddil-no-such-program", &[])).unwrap_err();
        assert!(failed.missing, "{failed}");
    }
}
