use std::fmt;
use std::net::Ipv6Addr;
use std::process::Command;

use messaging_node::{DEFAULT_BEACON_PORT, DEFAULT_SEND_WINDOW};

use coordination_ddil::scenario::{Profile, Shape};

pub(crate) const PREFIX: &str = "mddil-";

const PACKET_BYTES: usize = 1_500;

const SMALLEST_PACKET_BYTES: u64 = 64;

pub(crate) fn limit(queue_bytes: usize) -> u64 {
    let radio = u64::try_from(queue_bytes.div_ceil(PACKET_BYTES)).unwrap_or(u64::MAX);
    radio
        .max(DEFAULT_SEND_WINDOW.get().div_ceil(SMALLEST_PACKET_BYTES))
        .max(1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Needs {
    pub(crate) netem: bool,
    pub(crate) nft: bool,
}

pub(crate) fn shapes(profile: &Profile) -> bool {
    [&profile.forward, &profile.back].iter().any(|shape| {
        let beacons_aside = Shape {
            beacon_loss_permille: 0,
            ..(*shape).clone()
        };
        netem(&beacons_aside, false).is_some()
    })
}

pub(crate) fn loses_beacons(profile: &Profile) -> bool {
    profile.forward.beacon_loss_permille > 0 || profile.back.beacon_loss_permille > 0
}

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

    pub(crate) fn ip(args: &[&str]) -> Self {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Names {
    tag: String,
}

impl Names {
    pub(crate) fn of_process(pid: u32) -> Self {
        Self {
            tag: format!("{PREFIX}{pid}"),
        }
    }

    pub(crate) fn namespace(&self, node: usize) -> String {
        format!("{}-n{node}", self.tag)
    }

    pub(crate) fn switch(&self) -> String {
        format!("{}-sw", self.tag)
    }

    pub(crate) fn probe(&self) -> String {
        format!("{}-probe", self.tag)
    }

    pub(crate) fn interface(peer: usize) -> String {
        format!("ddil{peer}")
    }
}

pub(crate) fn mac(node: usize, peer: usize) -> [u8; 6] {
    let [.., node_high, node_low] = node.to_be_bytes();
    let [.., peer_high, peer_low] = peer.to_be_bytes();
    [0x02, 0x00, node_high, node_low, peer_high, peer_low]
}

pub(crate) fn link_local_of(mac: [u8; 6]) -> Ipv6Addr {
    let [m0, m1, m2, m3, m4, m5] = mac;
    Ipv6Addr::from([
        0xfe,
        0x80,
        0,
        0,
        0,
        0,
        0,
        0,
        m0 ^ 0x02,
        m1,
        m2,
        0xff,
        0xfe,
        m3,
        m4,
        m5,
    ])
}

pub(crate) fn address(node: usize, peer: usize) -> Ipv6Addr {
    link_local_of(mac(node, peer))
}

fn written(mac: [u8; 6]) -> String {
    mac.map(|byte| format!("{byte:02x}")).join(":")
}

pub(crate) fn neighbour(names: &Names, at: usize, peer: usize) -> Invocation {
    Invocation::ip(&[
        "-n",
        &names.namespace(at),
        "-6",
        "neigh",
        "replace",
        &address(peer, at).to_string(),
        "lladdr",
        &written(mac(peer, at)),
        "dev",
        &Names::interface(peer),
        "nud",
        "permanent",
    ])
}

pub(crate) fn host(ns: &str) -> [Invocation; 3] {
    [
        Invocation::ip(&["netns", "add", ns]),
        Invocation::ip(&[
            "netns",
            "exec",
            ns,
            "sysctl",
            "-qw",
            "net.ipv6.conf.all.disable_ipv6=0",
            "net.ipv6.conf.default.disable_ipv6=0",
            "net.ipv6.conf.all.accept_dad=0",
            "net.ipv6.conf.default.accept_dad=0",
            "net.ipv6.conf.default.addr_gen_mode=0",
        ]),
        Invocation::ip(&["-n", ns, "link", "set", "lo", "up"]),
    ]
}

pub(crate) fn setup(names: &Names, nodes: usize, links: &[(usize, usize)]) -> Vec<Invocation> {
    let mut calls = Vec::new();
    for node in 0..nodes {
        calls.extend(host(&names.namespace(node)));
    }
    for &(a, b) in links {
        let (ns_a, ns_b) = (names.namespace(a), names.namespace(b));
        let (end_a, end_b) = (Names::interface(b), Names::interface(a));
        let (mac_a, mac_b) = (written(mac(a, b)), written(mac(b, a)));
        calls.push(Invocation::ip(&[
            "link", "add", &end_a, "address", &mac_a, "netns", &ns_a, "type", "veth", "peer",
            "name", &end_b, "address", &mac_b, "netns", &ns_b,
        ]));
    }
    for &(a, b) in links {
        calls.extend(link(names, a, b, true));
    }
    calls
}

pub(crate) fn link(names: &Names, a: usize, b: usize, up: bool) -> Vec<Invocation> {
    let state = if up { "up" } else { "down" };
    let ends = [(a, b), (b, a)];
    let entries = ends
        .iter()
        .filter(|_| up)
        .map(|&(at, peer)| neighbour(names, at, peer));
    let states = ends.iter().map(|&(at, peer)| {
        Invocation::ip(&[
            "-n",
            &names.namespace(at),
            "link",
            "set",
            "dev",
            &Names::interface(peer),
            state,
        ])
    });
    entries.chain(states).collect()
}

pub(crate) fn link_local(names: &Names, node: usize, peer: usize) -> Invocation {
    let derived = format!("{}/128", address(node, peer));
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
        "to",
        &derived,
    ])
}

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

pub(crate) fn shape(
    names: &Names,
    from: usize,
    to: usize,
    shape: &Shape,
    stalled: bool,
) -> Option<Invocation> {
    shape_of(
        &names.namespace(from),
        &Names::interface(to),
        shape,
        stalled,
    )
}

pub(crate) fn shape_of(
    ns: &str,
    interface: &str,
    shape: &Shape,
    stalled: bool,
) -> Option<Invocation> {
    let options = netem(shape, stalled)?;
    Some(
        Invocation::new("tc", &["-n", ns, "qdisc", "replace"])
            .with(["dev".to_owned(), interface.to_owned()])
            .with(["root".to_owned(), "netem".to_owned()])
            .with(options),
    )
}

pub(crate) fn pids(namespace: &str) -> Invocation {
    Invocation::ip(&["netns", "pids", namespace])
}

pub(crate) fn kill(pids_output: &str) -> Option<Invocation> {
    let pids: Vec<String> = pids_output
        .split_whitespace()
        .filter(|p| p.chars().all(|c| c.is_ascii_digit()))
        .map(str::to_owned)
        .collect();
    (!pids.is_empty()).then(|| Invocation::new("kill", &["-KILL"]).with(pids))
}

pub(crate) fn delete(namespace: &str) -> Invocation {
    Invocation::ip(&["netns", "del", namespace])
}

pub(crate) fn list() -> Invocation {
    Invocation::ip(&["netns", "list"])
}

pub(crate) fn ours(list_output: &str) -> Vec<String> {
    list_output
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|name| name.starts_with(PREFIX))
        .map(str::to_owned)
        .collect()
}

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

pub(crate) fn probe_bridge(names: &Names) -> (Invocation, &'static str) {
    (
        Invocation::ip(&["-n", &names.probe(), "link", "add", "br0", "type", "bridge"]),
        "cannot make a bridge: the kernel lacks the `bridge` module (`sudo modprobe bridge`)",
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Failed {
    pub(crate) invocation: String,
    pub(crate) why: String,
    pub(crate) missing: bool,
}

impl fmt::Display for Failed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "`{}`: {}", self.invocation, self.why)
    }
}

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
    use coordination_ddil::scenario::Stall;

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
                "ip netns exec mddil-42-n0 sysctl -qw net.ipv6.conf.all.disable_ipv6=0 net.ipv6.conf.default.disable_ipv6=0 net.ipv6.conf.all.accept_dad=0 net.ipv6.conf.default.accept_dad=0 net.ipv6.conf.default.addr_gen_mode=0",
                "ip -n mddil-42-n0 link set lo up",
                "ip netns add mddil-42-n1",
                "ip netns exec mddil-42-n1 sysctl -qw net.ipv6.conf.all.disable_ipv6=0 net.ipv6.conf.default.disable_ipv6=0 net.ipv6.conf.all.accept_dad=0 net.ipv6.conf.default.accept_dad=0 net.ipv6.conf.default.addr_gen_mode=0",
                "ip -n mddil-42-n1 link set lo up",
                "ip netns add mddil-42-n2",
                "ip netns exec mddil-42-n2 sysctl -qw net.ipv6.conf.all.disable_ipv6=0 net.ipv6.conf.default.disable_ipv6=0 net.ipv6.conf.all.accept_dad=0 net.ipv6.conf.default.accept_dad=0 net.ipv6.conf.default.addr_gen_mode=0",
                "ip -n mddil-42-n2 link set lo up",
                "ip link add ddil1 address 02:00:00:00:00:01 netns mddil-42-n0 type veth peer name ddil0 address 02:00:00:01:00:00 netns mddil-42-n1",
                "ip link add ddil2 address 02:00:00:01:00:02 netns mddil-42-n1 type veth peer name ddil1 address 02:00:00:02:00:01 netns mddil-42-n2",
                "ip -n mddil-42-n0 -6 neigh replace fe80::ff:fe01:0 lladdr 02:00:00:01:00:00 dev ddil1 nud permanent",
                "ip -n mddil-42-n1 -6 neigh replace fe80::ff:fe00:1 lladdr 02:00:00:00:00:01 dev ddil0 nud permanent",
                "ip -n mddil-42-n0 link set dev ddil1 up",
                "ip -n mddil-42-n1 link set dev ddil0 up",
                "ip -n mddil-42-n1 -6 neigh replace fe80::ff:fe02:1 lladdr 02:00:00:02:00:01 dev ddil2 nud permanent",
                "ip -n mddil-42-n2 -6 neigh replace fe80::ff:fe01:2 lladdr 02:00:00:01:00:02 dev ddil1 nud permanent",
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
            "ip -n mddil-7-n0 -6 -o addr show dev ddil1 scope link to fe80::ff:fe00:1/128"
        );
    }

    #[test]
    fn back_in_range_both_ends_hold_the_entry_for_the_other_again_before_they_are_up() {
        let names = Names::of_process(7);
        assert_eq!(
            lines(&link(&names, 2, 3, true)),
            [
                "ip -n mddil-7-n2 -6 neigh replace fe80::ff:fe03:2 lladdr 02:00:00:03:00:02 dev ddil3 nud permanent",
                "ip -n mddil-7-n3 -6 neigh replace fe80::ff:fe02:3 lladdr 02:00:00:02:00:03 dev ddil2 nud permanent",
                "ip -n mddil-7-n2 link set dev ddil3 up",
                "ip -n mddil-7-n3 link set dev ddil2 up",
            ]
        );
    }

    fn macs_made(calls: &[String]) -> std::collections::BTreeMap<(String, String), String> {
        let mut made = std::collections::BTreeMap::new();
        for call in calls.iter().filter(|c| c.starts_with("ip link add ")) {
            let words: Vec<&str> = call.split_whitespace().collect();
            let [
                "ip",
                "link",
                "add",
                end,
                "address",
                end_mac,
                "netns",
                end_ns,
                "type",
                "veth",
                "peer",
                "name",
                peer,
                "address",
                peer_mac,
                "netns",
                peer_ns,
            ] = words.as_slice()
            else {
                panic!("a veth pair with no MAC of the run's own: {call}");
            };
            for (ns, interface, mac) in [(end_ns, end, end_mac), (peer_ns, peer, peer_mac)] {
                let before = made.insert(
                    ((*ns).to_owned(), (*interface).to_owned()),
                    (*mac).to_owned(),
                );
                assert_eq!(before, None, "{call}");
            }
        }
        made
    }

    #[test]
    fn both_ends_of_every_link_of_a_line_hold_a_permanent_entry_for_the_other() {
        let names = Names::of_process(9);
        let links = coordination_ddil::scenario::Scenario::line(5);
        let calls = lines(&setup(&names, 5, &links));
        let made = macs_made(&calls);
        assert_eq!(made.len(), 2 * links.len());
        let distinct: std::collections::BTreeSet<&String> = made.values().collect();
        assert_eq!(distinct.len(), made.len(), "every end has a MAC of its own");
        let position = |line: &str| calls.iter().position(|c| c == line);
        for &(a, b) in &links {
            for (at, peer) in [(a, b), (b, a)] {
                let (ns, end) = (names.namespace(at), Names::interface(peer));
                let peers_mac = made
                    .get(&(names.namespace(peer), Names::interface(at)))
                    .unwrap_or_else(|| panic!("n{peer} has no end to n{at}"));
                let octets: Vec<u8> = peers_mac
                    .split(':')
                    .map(|octet| u8::from_str_radix(octet, 16).unwrap())
                    .collect();
                let peers_address = link_local_of(octets.clone().try_into().unwrap());
                let entry = format!(
                    "ip -n {ns} -6 neigh replace {peers_address} lladdr {peers_mac} dev {end} nud permanent"
                );
                let pinned = position(&entry).unwrap_or_else(|| panic!("missing: {entry}"));
                let up = position(&format!("ip -n {ns} link set dev {end} up")).unwrap();
                assert!(pinned < up, "{entry} before the end is up");
                assert_eq!(
                    octets.first().map(|first| first & 0b11),
                    Some(0b10),
                    "{peers_mac} is locally administered and unicast"
                );
            }
        }
        let entries = calls.iter().filter(|c| c.contains(" neigh ")).count();
        assert_eq!(entries, 2 * links.len(), "one entry per end, no other");
    }

    #[test]
    fn the_link_local_address_of_a_mac_is_its_modified_eui_64() {
        assert_eq!(
            link_local_of([0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde]).to_string(),
            "fe80::3656:78ff:fe9a:bcde",
            "RFC 2464, section 4"
        );
        assert_eq!(
            link_local_of([0x52, 0x54, 0x00, 0x12, 0x34, 0x56]).to_string(),
            "fe80::5054:ff:fe12:3456"
        );
        assert_eq!(
            link_local_of([0x00, 0x1b, 0x21, 0x0a, 0x0b, 0x0c]).to_string(),
            "fe80::21b:21ff:fe0a:b0c",
            "a universal MAC gets the bit set"
        );
        assert_eq!(mac(0, 1), [0x02, 0, 0, 0, 0, 0x01]);
        assert_eq!(mac(1, 0), [0x02, 0, 0, 0x01, 0, 0]);
        assert_eq!(mac(300, 4), [0x02, 0, 0x01, 0x2c, 0, 0x04]);
        assert_eq!(written(mac(3, 4)), "02:00:00:03:00:04");
        assert_eq!(address(0, 1).to_string(), "fe80::ff:fe00:1");
        assert_eq!(address(1, 0).to_string(), "fe80::ff:fe01:0");
        assert_eq!(address(300, 4).to_string(), "fe80::1ff:fe2c:4");
        assert!(address(4, 3).is_unicast_link_local());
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
                ["rate", "64000bit", "limit", "16384"]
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
        assert_eq!(DEFAULT_SEND_WINDOW.get(), 1_024 * 1_024);
        assert_eq!(
            limit(1_200),
            16_384,
            "limited-9k6: the radio holds one packet"
        );
        assert_eq!(limit(8_000), 16_384, "limited-64k");
        assert_eq!(
            limit(1_500 * 20_000),
            20_000,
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
        let beacons = coordination_ddil::profiles::named("beacon-loss-50").unwrap();
        assert!(loses_beacons(&beacons) && !shapes(&beacons));
        let lossy = coordination_ddil::profiles::named("lossy-100ms").unwrap();
        assert!(shapes(&lossy) && !loses_beacons(&lossy));
        let clear = coordination_ddil::profiles::named("clear").unwrap();
        assert!(!shapes(&clear) && !loses_beacons(&clear));
        let stalled = coordination_ddil::profiles::named("disrupted-250ms").unwrap();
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
