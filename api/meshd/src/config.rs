use std::fmt::Display;
use std::net::{SocketAddr, SocketAddrV6};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use coordination_node::{
    Discovery, ExtraCost, InterfacePattern, InterfaceRule, MemberRecord, MeshId, PeeringConfig,
    ProtocolConfig, QuicConfig, RuntimeConfig, Topology, Unheard,
};
use serde::Deserialize;
use serde::de::{Deserializer, Error as _};

use crate::Failure;
use crate::cli::{RunArgs, usage};
use crate::settings::{Layer, LogFilter, LogFormat, MetricsListen, Run, SocketConfig};
use crate::text::bytes32;

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct File {
    node: NodeSection,
    interface: Vec<InterfaceSection>,
    admin: AdminSection,
    discovery: DiscoverySection,
    protocol: ProtocolSection,
    link: LinkSection,
    log: LogSection,
    metrics: MetricsSection,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct NodeSection {
    seed_file: Option<PathBuf>,
    listen: Option<SocketAddr>,
    socket: Option<PathBuf>,
    socket_group: Option<String>,
    #[serde(deserialize_with = "mesh_id")]
    mesh: Option<MeshId>,
    #[serde(deserialize_with = "public_key")]
    issuer: Option<[u8; 32]>,
    #[serde(deserialize_with = "records")]
    members: Vec<MemberRecord>,
    members_files: Vec<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct InterfaceSection {
    #[serde(deserialize_with = "interface_pattern")]
    name: InterfacePattern,
    #[serde(default = "used", rename = "use")]
    used: bool,
    #[serde(default, deserialize_with = "extra_cost")]
    extra_cost: ExtraCost,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct AdminSection {
    socket: Option<PathBuf>,
    group: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct DiscoverySection {
    enabled: Option<bool>,
    #[serde(deserialize_with = "seeds")]
    seeds: Option<Vec<SocketAddr>>,
    topology: Option<FileTopology>,
    max_neighbors: Option<usize>,
    announce_interval_ms: Option<u64>,
    startup_announces: Option<u8>,
    startup_interval_ms: Option<u64>,
    expiry_ms: Option<u64>,
    backoff_min_ms: Option<u64>,
    backoff_max_ms: Option<u64>,
    probe_max_ms: Option<u64>,
    select_hold_ms: Option<u64>,
    stable_link_ms: Option<u64>,
    interface_poll_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct ProtocolSection {
    hello_interval_ms: Option<u64>,
    dead_interval_ms: Option<u64>,
    lsa_refresh_ms: Option<u64>,
    lsa_lifetime_ms: Option<u32>,
    hop_decrement_ms: Option<u32>,
    lsa_holddown_ms: Option<u64>,
    default_ttl: Option<u8>,
    link_message_bytes: Option<usize>,
    link_publish_bytes: Option<usize>,
    fast_contacts: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct LinkSection {
    send_window: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct LogSection {
    filter: Option<String>,
    format: Option<FileLogFormat>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct MetricsSection {
    #[serde(deserialize_with = "metrics_listen")]
    listen: Option<MetricsListen>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum FileTopology {
    Fixed,
    Adaptive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum FileLogFormat {
    Text,
    Json,
}

fn mesh_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<MeshId>, D::Error> {
    let text = String::deserialize(deserializer)?;
    text.parse()
        .map(Some)
        .map_err(|e| D::Error::custom(format!("{text:?} is not a mesh id: {e}")))
}

fn public_key<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<[u8; 32]>, D::Error> {
    let text = String::deserialize(deserializer)?;
    bytes32(&text)
        .map(Some)
        .ok_or_else(|| D::Error::custom(format!("{text:?} is not a public key: 64 hex digits")))
}

fn metrics_listen<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<MetricsListen>, D::Error> {
    String::deserialize(deserializer)?
        .parse()
        .map(Some)
        .map_err(D::Error::custom)
}

fn records<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<MemberRecord>, D::Error> {
    Vec::<String>::deserialize(deserializer)?
        .iter()
        .map(|text| {
            text.parse()
                .map_err(|e| D::Error::custom(format!("{text:?} is not a member record: {e}")))
        })
        .collect()
}

fn seeds<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Vec<SocketAddr>>, D::Error> {
    let seeds = Vec::<SocketAddr>::deserialize(deserializer)?;
    let of_this_machine = seeds.iter().find_map(|seed| match seed {
        SocketAddr::V6(seed) if seed.scope_id() != 0 => Some(seed),
        _ => None,
    });
    match of_this_machine {
        None => Ok(Some(seeds)),
        Some(seed) => Err(D::Error::custom(format!(
            "the seed {seed} names an interface by its number, which differs from machine to \
             machine: write {}, which is dialed from every interface",
            SocketAddrV6::new(*seed.ip(), seed.port(), 0, 0)
        ))),
    }
}

fn used() -> bool {
    true
}

fn interface_pattern<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<InterfacePattern, D::Error> {
    let text = String::deserialize(deserializer)?;
    text.parse().map_err(D::Error::custom)
}

fn extra_cost<'de, D: Deserializer<'de>>(deserializer: D) -> Result<ExtraCost, D::Error> {
    let raw = u16::deserialize(deserializer)?;
    ExtraCost::new(raw).map_err(D::Error::custom)
}

fn set<T>(slot: &mut T, value: Option<T>) {
    if let Some(value) = value {
        *slot = value;
    }
}

impl File {
    pub fn parse(text: &str) -> Result<Self, Failure> {
        toml::from_str(text).map_err(|e| Failure::new(e.to_string().trim_end().to_owned()))
    }

    #[must_use]
    pub fn admin_socket(&self) -> Option<PathBuf> {
        self.admin.socket.clone()
    }

    fn layer(self) -> Layer {
        let NodeSection {
            seed_file,
            listen,
            socket,
            socket_group,
            mesh,
            issuer,
            members,
            members_files,
        } = self.node;
        Layer {
            seed_file,
            listen,
            socket,
            socket_group,
            admin_socket: self.admin.socket,
            admin_group: self.admin.group,
            mesh,
            issuer,
            members,
            members_files,
            seeds: self.discovery.seeds.unwrap_or_default(),
            discover: self.discovery.enabled,
            log_filter: self.log.filter.map(|directives| LogFilter {
                said_by: "filter under [log] in the configuration file",
                directives,
            }),
            log_format: self.log.format.map(|format| match format {
                FileLogFormat::Text => LogFormat::Text,
                FileLogFormat::Json => LogFormat::Json,
            }),
            metrics: self.metrics.listen,
        }
    }

    fn neighbours(&self) -> PeeringConfig {
        let mut neighbours = PeeringConfig::default();
        let discovery = &self.discovery;
        let PeeringConfig {
            announce_interval_ms,
            startup_announces,
            startup_interval_ms,
            expiry_ms,
            backoff_min_ms,
            backoff_max_ms,
            probe_max_ms,
            select_hold_ms,
            topology,
            max_neighbors,
            stable_link_ms,
        } = &mut neighbours;
        let chosen = discovery.topology.map(|name| match name {
            FileTopology::Fixed => Topology::Fixed,
            FileTopology::Adaptive => Topology::Adaptive,
        });
        set(topology, chosen);
        set(max_neighbors, discovery.max_neighbors);
        set(announce_interval_ms, discovery.announce_interval_ms);
        set(startup_announces, discovery.startup_announces);
        set(startup_interval_ms, discovery.startup_interval_ms);
        set(expiry_ms, discovery.expiry_ms);
        set(backoff_min_ms, discovery.backoff_min_ms);
        set(backoff_max_ms, discovery.backoff_max_ms);
        let within_backoffs = (*probe_max_ms).max(*backoff_min_ms).min(*backoff_max_ms);
        *probe_max_ms = discovery.probe_max_ms.unwrap_or(within_backoffs);
        set(select_hold_ms, discovery.select_hold_ms);
        set(stable_link_ms, discovery.stable_link_ms);
        neighbours
    }

    fn protocol(&self) -> ProtocolConfig {
        let mut config = ProtocolConfig::default();
        let ProtocolConfig {
            hello_interval_ms,
            dead_interval_ms,
            lsa_refresh_ms,
            lsa_lifetime_ms,
            hop_decrement_ms,
            lsa_holddown_ms,
            default_ttl,
            link_message_bytes,
            link_publish_bytes,
            fast_contacts,
        } = &mut config;
        let protocol = &self.protocol;
        set(hello_interval_ms, protocol.hello_interval_ms);
        set(dead_interval_ms, protocol.dead_interval_ms);
        set(lsa_refresh_ms, protocol.lsa_refresh_ms);
        set(lsa_lifetime_ms, protocol.lsa_lifetime_ms);
        set(hop_decrement_ms, protocol.hop_decrement_ms);
        set(lsa_holddown_ms, protocol.lsa_holddown_ms);
        set(default_ttl, protocol.default_ttl);
        set(link_message_bytes, protocol.link_message_bytes);
        set(link_publish_bytes, protocol.link_publish_bytes);
        set(fast_contacts, protocol.fast_contacts);
        config
    }

    fn runtime(&self) -> RuntimeConfig {
        let mut runtime = RuntimeConfig::default();
        set(
            &mut runtime.interface_poll_ms,
            self.discovery.interface_poll_ms,
        );
        runtime
    }
}

pub fn read(path: &Path) -> Result<File, Failure> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Failure::new(format!("cannot read {}: {e}", path.display())))?;
    File::parse(&text).map_err(|e| Failure::new(format!("{}: {e}", path.display())))
}

pub fn load(args: RunArgs, rust_log: Option<&str>) -> Result<Run, Failure> {
    match &args.config {
        Some(path) => {
            let file = read(path)?;
            resolve(args.flags, rust_log, Some((path, file)))
        }
        None => resolve(args.flags, rust_log, None),
    }
}

pub fn resolve(
    flags: Layer,
    rust_log: Option<&str>,
    file: Option<(&Path, File)>,
) -> Result<Run, Failure> {
    let (place, mut file) = match file {
        Some((path, file)) => (Some(path.display().to_string()), file),
        None => (None, File::default()),
    };
    let missing = |what: &str, flag: &str, key: &str| match &place {
        Some(path) => Failure::new(format!("no {what}: give {flag}, or {key} in {path}")),
        None => usage(&format!("{flag} is required without --config")),
    };
    let refused = |reason: &dyn Display| {
        Failure::new(match &place {
            Some(path) => format!("{path}: {reason}"),
            None => reason.to_string(),
        })
    };
    let (neighbours, protocol, runtime) = (file.neighbours(), file.protocol(), file.runtime());
    protocol.validate().map_err(|e| refused(&e))?;
    neighbours.validate().map_err(|e| refused(&e))?;
    let send_window = file
        .link
        .send_window
        .map(|bytes| {
            NonZeroU64::new(bytes)
                .ok_or_else(|| refused(&"invalid link config: link_send_window must be positive"))
        })
        .transpose()?;
    let interfaces = std::mem::take(&mut file.interface);
    let layer = flags.over(Layer::rust_log(rust_log)).over(file.layer());
    let seed_file = layer
        .seed_file
        .ok_or_else(|| missing("seed file", "--seed-file", "seed_file under [node]"))?;
    let mut quic = QuicConfig::new(
        layer
            .listen
            .ok_or_else(|| missing("listen address", "--listen", "listen under [node]"))?,
    );
    set(&mut quic.send_window, send_window);
    quic.interfaces = rules(interfaces).map_err(|e| refused(&e))?;
    quic.validate(&layer.seeds).map_err(|e| {
        refused(&format_args!(
            "{e}: each entry of seeds under [discovery], and each --dial, is the address and port \
             of one node, such as 10.20.0.1:7300"
        ))
    })?;
    let discovery = discovery(layer.discover, quic.listen).map_err(|e| refused(&e))?;
    let socket = SocketConfig {
        path: layer
            .socket
            .ok_or_else(|| missing("socket", "--socket", "socket under [node]"))?,
        group: layer.socket_group,
    };
    let admin = SocketConfig {
        path: layer
            .admin_socket
            .ok_or_else(|| missing("admin socket", "--admin-socket", "socket under [admin]"))?,
        group: layer.admin_group,
    };
    if socket.path == admin.path {
        return Err(refused(&format_args!(
            "{} is both the socket and the admin socket: give each its own path",
            socket.path.display()
        )));
    }
    if one_file(&socket.path, &admin.path) {
        return Err(refused(&format_args!(
            "{} and {} are one file, both the socket and the admin socket: give each its own path",
            socket.path.display(),
            admin.path.display()
        )));
    }
    Ok(Run {
        seed_file,
        socket,
        admin,
        mesh: layer
            .mesh
            .ok_or_else(|| missing("mesh id", "--mesh", "mesh under [node]"))?,
        issuer: layer
            .issuer
            .ok_or_else(|| missing("issuer's public key", "--issuer", "issuer under [node]"))?,
        members: layer.members,
        members_files: layer.members_files,
        log_filter: layer.log_filter.unwrap_or_else(|| LogFilter {
            said_by: "the default filter",
            directives: "info".to_owned(),
        }),
        log_format: layer.log_format.unwrap_or_default(),
        metrics: layer.metrics.and_then(MetricsListen::address),
        quic,
        seeds: layer.seeds,
        discovery,
        neighbours,
        protocol,
        runtime,
    })
}

fn discovery(asked: Option<bool>, listen: SocketAddr) -> Result<Discovery, String> {
    let discovery = match asked {
        Some(false) => Discovery::None,
        Some(true) | None => Discovery::LINK_LOCAL,
    };
    match Unheard::on(listen, &discovery) {
        Some(unheard) if asked == Some(true) => Err(format!(
            "{unheard}: enabled = false and seeds under [discovery], or --no-discover and --dial"
        )),
        _ => Ok(discovery),
    }
}

fn rules(interfaces: Vec<InterfaceSection>) -> Result<Vec<InterfaceRule>, String> {
    let mut rules: Vec<InterfaceRule> = Vec::with_capacity(interfaces.len());
    for InterfaceSection {
        name,
        used,
        extra_cost,
    } in interfaces
    {
        if rules.iter().any(|rule| rule.pattern == name) {
            return Err(format!(
                "two [[interface]] are named {name}: only the first counts, so write one"
            ));
        }
        let mut rule = InterfaceRule::new(name);
        rule.used = used;
        rule.extra_cost = extra_cost;
        rules.push(rule);
    }
    let of_every_name =
        |rule: &InterfaceRule| rule.pattern.to_string().trim_matches('*').is_empty();
    let reached = rules.iter().take_while(|rule| !rule.used);
    if let Some(every) = reached.into_iter().find(|rule| of_every_name(rule)) {
        return Err(format!(
            "the [[interface]] named {} leaves out every interface, and none before it is used: \
             the node could link to no one",
            every.pattern
        ));
    }
    Ok(rules)
}

fn one_file(a: &Path, b: &Path) -> bool {
    let (Some(a), Some(b)) = (canonical(a), canonical(b)) else {
        return false;
    };
    a == b
        || (a.parent() == b.parent()
            && a.file_name()
                .map(|name| name.to_string_lossy().to_lowercase())
                == b.file_name()
                    .map(|name| name.to_string_lossy().to_lowercase()))
}

fn canonical(path: &Path) -> Option<PathBuf> {
    let mut path = path.to_path_buf();
    for _ in 0..40 {
        let name = path.file_name()?.to_owned();
        let parent = match path.parent()? {
            parent if parent.as_os_str().is_empty() => Path::new("."),
            parent => parent,
        };
        let parent = parent.canonicalize().ok()?;
        match std::fs::read_link(parent.join(&name)) {
            Ok(target) => path = parent.join(target),
            Err(_) => return Some(parent.join(name)),
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use messaging_testkit::MESH;

    use super::*;
    use crate::cli::{Command, parse};
    use crate::fixture::issued;

    const EXAMPLE: &str = include_str!("../examples/meshd.toml");

    fn file(text: &str) -> File {
        File::parse(text).unwrap()
    }

    fn resolved(flags: Layer, text: &str) -> Result<Run, Failure> {
        resolve(
            flags,
            None,
            Some((Path::new("/etc/meshd/meshd.toml"), file(text))),
        )
    }

    const NODE: &str = "[admin]\nsocket = \"/admin.sock\"\n[node]\nseed_file = \"/s\"\nlisten = \"[::]:7300\"\nsocket = \"/m.sock\"\nmesh = \"4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d\"\nissuer = \"d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a\"\n";

    fn issuer_key() -> [u8; 32] {
        bytes32("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a").unwrap()
    }

    #[test]
    fn the_topology_is_adaptive_unless_the_file_says_fixed() {
        let chosen = |line: &str| {
            resolved(Layer::default(), &format!("{NODE}[discovery]\n{line}\n"))
                .map(|run| run.neighbours.topology)
        };
        assert_eq!(chosen("").unwrap(), Topology::Adaptive);
        assert_eq!(chosen("topology = 'fixed'").unwrap(), Topology::Fixed);
        assert_eq!(chosen("topology = 'adaptive'").unwrap(), Topology::Adaptive);
        assert!(File::parse("[discovery]\ntopology = 'mesh'").is_err());
    }

    #[test]
    fn fast_contacts_are_off_until_asked_for() {
        let asked = format!("{NODE}[protocol]\nfast_contacts = true\n");
        assert!(
            !resolved(Layer::default(), NODE)
                .unwrap()
                .protocol
                .fast_contacts
        );
        assert!(
            resolved(Layer::default(), &asked)
                .unwrap()
                .protocol
                .fast_contacts
        );
    }

    #[test]
    fn the_example_file_holds_every_key_at_its_default() {
        let run = resolved(Layer::default(), EXAMPLE).unwrap();
        assert_eq!(
            run,
            Run {
                seed_file: "/var/lib/meshd/seed".into(),
                socket: SocketConfig {
                    path: "/run/meshd/meshd.sock".into(),
                    group: None,
                },
                admin: SocketConfig {
                    path: "/run/meshd/admin.sock".into(),
                    group: None,
                },
                mesh: MESH,
                issuer: issuer_key(),
                members: vec![],
                members_files: vec![],
                log_filter: LogFilter {
                    said_by: "filter under [log] in the configuration file",
                    directives: "info".to_owned(),
                },
                log_format: LogFormat::Text,
                metrics: None,
                quic: QuicConfig::new("[::]:7300".parse().unwrap()),
                seeds: Vec::new(),
                discovery: Discovery::LINK_LOCAL,
                neighbours: PeeringConfig::default(),
                protocol: ProtocolConfig::default(),
                runtime: RuntimeConfig::default(),
            }
        );
        let example = file(EXAMPLE);
        assert_eq!(
            (&example.node.socket_group, &example.admin.group),
            (&None, &None),
            "a socket's group has no default to write: the example names one in a comment"
        );
        let every_key_is_written = [
            format!(
                "{:?}",
                NodeSection {
                    socket_group: Some(String::new()),
                    ..example.node.clone()
                }
            ),
            format!(
                "{:?}",
                AdminSection {
                    group: Some(String::new()),
                    ..example.admin.clone()
                }
            ),
            format!("{:?}", example.discovery),
            format!("{:?}", example.protocol),
            format!("{:?}", example.link),
            format!("{:?}", example.log),
            format!("{:?}", example.metrics),
        ];
        for section in every_key_is_written {
            assert!(!section.contains("None"), "{section}");
        }
    }

    fn shown_interfaces() -> String {
        EXAMPLE
            .lines()
            .skip_while(|line| *line != "#   [[interface]]")
            .map_while(|line| line.strip_prefix("#   "))
            .fold(String::new(), |text, line| text + line + "\n")
    }

    #[test]
    fn the_interfaces_the_example_shows_are_taken_and_hold_every_key() {
        let shown = shown_interfaces();
        let run = resolved(Layer::default(), &format!("{NODE}{shown}")).unwrap();
        assert_eq!(
            run.quic.interfaces,
            [unused("docker*"), unused("veth*"), costing("wwan*", 50)]
        );
        for key in ["name", "use", "extra_cost"] {
            assert!(shown.contains(&format!("{key} = ")), "{key}: {shown}");
        }
    }

    fn at(text: &str) -> SocketAddr {
        text.parse().unwrap()
    }

    fn costing(name: &str, extra: u16) -> InterfaceRule {
        let mut rule = InterfaceRule::new(name.parse().unwrap());
        rule.extra_cost = ExtraCost::new(extra).unwrap();
        rule
    }

    fn unused(name: &str) -> InterfaceRule {
        let mut rule = costing(name, 0);
        rule.used = false;
        rule
    }

    fn refused_text(text: &str) -> String {
        File::parse(text)
            .and_then(|file| {
                let path = Path::new("/etc/meshd/meshd.toml");
                resolve(node_flags(), None, Some((path, file)))
            })
            .expect_err(text)
            .to_string()
    }

    fn node_flags() -> Layer {
        file(NODE).layer()
    }

    #[test]
    fn an_interface_that_says_little_is_used_at_the_cost_measured() {
        let run = resolved(
            Layer::default(),
            &format!("{NODE}[[interface]]\nname = \"eth0\"\n"),
        )
        .unwrap();
        assert_eq!(run.quic.interfaces, [costing("eth0", 0)]);
        assert_eq!(run.discovery, Discovery::LINK_LOCAL);
    }

    #[test]
    fn an_interface_or_a_seed_that_cannot_be_is_refused_with_its_name_or_its_line() {
        let one = |line: &str| format!("[[interface]]\nname = \"eth0\"\n{line}\n");
        let seeds = |seed: &str| format!("[discovery]\nseeds = [\"10.0.0.2:7300\", \"{seed}\"]\n");
        for (text, needles) in [
            (one("extra_cost = -1"), &["line 3", "extra_cost"][..]),
            (one("extra_cost = 1001"), &["line 3", "extra_cost", "1000"]),
            (one("extra_cost = \"low\""), &["line 3"]),
            (one("use = \"no\""), &["line 3", "use"]),
            (one("cost = 10"), &["unknown field `cost`"]),
            (seeds("10.0.0.1"), &["line 2", "seeds"]),
            (
                seeds("10.0.0.1:0"),
                &["10.0.0.1:0", "has no port", "seeds under [discovery]"],
            ),
            (
                seeds("255.255.255.255:7300"),
                &["255.255.255.255:7300", "no address of a node"],
            ),
            (
                seeds("[::ffff:0.0.0.0]:7300"),
                &["[::ffff:0.0.0.0]:7300", "no address of a node"],
            ),
            (
                seeds("[fe80::1%2]:7300"),
                &[
                    "line 2",
                    "[fe80::1%2]:7300",
                    "machine",
                    "write [fe80::1]:7300",
                ],
            ),
            (
                "[[interface]]\nname = \"eth 0\"\n".to_owned(),
                &["line 2", "\"eth 0\" cannot name an interface"],
            ),
            (
                "[[interface]]\nuse = false\n".to_owned(),
                &["missing field `name`"],
            ),
            (
                one("") + &one("use = false"),
                &["two [[interface]] are named eth0"],
            ),
        ] {
            let reason = refused_text(&text);
            for needle in needles {
                assert!(reason.contains(needle), "{text}: {needle}: {reason}");
            }
        }
    }

    #[test]
    fn rules_that_leave_out_every_interface_are_refused() {
        let of = |rules: &[(&str, bool)]| {
            let rules = rules
                .iter()
                .map(|(name, used)| format!("[[interface]]\nname = \"{name}\"\nuse = {used}\n"));
            format!("{NODE}{}", rules.collect::<String>())
        };
        for rules in [
            &[("*", false)][..],
            &[("**", false)],
            &[("eth0", false), ("*", false), ("wlan0", true)],
        ] {
            let refused = resolved(Layer::default(), &of(rules)).unwrap_err();
            let refused = refused.to_string();
            assert!(refused.contains("leaves out every interface"), "{refused}");
        }
        for rules in [&[("eth0", true), ("*", false)][..], &[("eth*", false)]] {
            assert!(resolved(Layer::default(), &of(rules)).is_ok(), "{rules:?}");
        }
    }

    #[test]
    fn interfaces_are_ruled_where_the_node_listens_on_one_address() {
        let text = format!("{NODE}[[interface]]\nname = \"eth0\"\nextra_cost = 50\n");
        let flags = Layer {
            listen: Some(at("10.0.0.7:7300")),
            ..Layer::default()
        };
        let run = resolved(flags, &text).unwrap();
        assert_eq!(run.quic.listen, at("10.0.0.7:7300"));
        assert_eq!(run.quic.interfaces, [costing("eth0", 50)]);
    }

    #[test]
    fn link_local_discovery_asked_for_of_a_node_that_listens_on_ipv4_alone_is_refused() {
        let asking = |listen: &str, discover: Option<bool>, discovery: &str| {
            let flags = Layer {
                listen: Some(at(listen)),
                discover,
                ..Layer::default()
            };
            resolved(flags, &format!("{NODE}[discovery]\n{discovery}\n"))
        };
        for (discover, discovery) in [
            (None, "enabled = true"),
            (Some(true), ""),
            (Some(true), "enabled = false"),
        ] {
            let refused = asking("0.0.0.0:7400", discover, discovery).unwrap_err();
            let refused = refused.to_string();
            for needle in [
                "/etc/meshd/meshd.toml: ",
                "0.0.0.0:7400",
                "listen on [::]:7400,",
                "enabled = false and seeds under [discovery]",
                "--no-discover and --dial",
            ] {
                assert!(refused.contains(needle), "{needle}: {refused}");
            }
        }
        for (listen, discover, discovery, unheard) in [
            ("[::]:7400", None, "enabled = true", false),
            ("0.0.0.0:7400", None, "", true),
            ("0.0.0.0:7400", None, "enabled = false", false),
            ("0.0.0.0:7400", Some(false), "enabled = true", false),
            ("[2001:db8::1]:7400", None, "", true),
            ("[fe80::1%5]:7400", None, "enabled = true", false),
        ] {
            let run = asking(listen, discover, discovery).unwrap();
            let said = run.unheard().is_some();
            assert_eq!(said, unheard, "{listen}, {discover:?}, {discovery}");
        }
    }

    #[test]
    fn a_seed_of_a_flag_comes_after_the_seeds_of_the_file_and_once() {
        let text = format!("{NODE}[discovery]\nseeds = [\"10.0.0.1:7300\"]\n");
        let dialing = |seeds: &[&str]| Layer {
            seeds: seeds.iter().map(|seed| at(seed)).collect(),
            ..Layer::default()
        };
        let run = resolved(dialing(&["10.0.0.2:7300", "10.0.0.1:7300"]), &text).unwrap();
        assert_eq!(run.seeds, ["10.0.0.1:7300", "10.0.0.2:7300"].map(at));
        assert_eq!(run.discovery, Discovery::LINK_LOCAL);

        let run = resolved(dialing(&["10.0.0.2:7300"]), NODE).unwrap();
        assert_eq!(run.quic.interfaces, []);
        assert_eq!(run.discovery, Discovery::LINK_LOCAL);
        assert_eq!(run.seeds, [at("10.0.0.2:7300")]);

        let run = resolved(dialing(&["[fe80::1%2]:7300"]), NODE).unwrap();
        assert_eq!(
            run.seeds,
            [at("[fe80::1%2]:7300")],
            "a flag is of one machine"
        );

        let refused = resolved(dialing(&["0.0.0.0:0"]), NODE).unwrap_err();
        let refused = refused.to_string();
        for needle in ["the seed 0.0.0.0:0 has no port", "each --dial"] {
            assert!(refused.contains(needle), "{needle}: {refused}");
        }
    }

    #[test]
    fn discovery_turned_off_is_off_and_a_flag_turns_it_on_again() {
        let text = format!("{NODE}[discovery]\nenabled = false\n");
        let discovery = |discover| {
            let flags = Layer {
                discover,
                ..Layer::default()
            };
            resolved(flags, &text).unwrap().discovery
        };
        assert_eq!(discovery(None), Discovery::None);
        assert_eq!(discovery(Some(true)), Discovery::LINK_LOCAL);
    }

    #[test]
    fn a_file_with_seeds_alone_discovers_too_and_uses_every_interface() {
        let text =
            format!("{NODE}[discovery]\nseeds = [\"10.20.0.1:7300\", \"[2001:db8::1]:7300\"]\n");
        let run = resolved(Layer::default(), &text).unwrap();
        assert_eq!(run.seeds, ["10.20.0.1:7300", "[2001:db8::1]:7300"].map(at));
        assert_eq!(run.discovery, Discovery::LINK_LOCAL);
        assert_eq!(run.quic, QuicConfig::new(at("[::]:7300")));
    }

    #[test]
    fn a_file_alone_says_what_the_flags_say_and_what_tunes_the_node() {
        let a = issued(1, 1, 1);
        let text = format!(
            "{NODE}members = [\"{a}\"]\nmembers_files = [\"/members\"]\n\
             [discovery]\nenabled = false\nmax_neighbors = 3\nexpiry_ms = 20000\ninterface_poll_ms = 500\n\
             backoff_min_ms = 250\nbackoff_max_ms = 9000\nprobe_max_ms = 1000\n\
             [protocol]\nhello_interval_ms = 200\ndead_interval_ms = 900\nlsa_refresh_ms = 20000\n\
             [link]\nsend_window = 4096\n\
             [log]\nfilter = \"meshd=debug,warn\"\nformat = \"json\"\n"
        );
        let run = resolved(Layer::default(), &text).unwrap();
        assert_eq!(run.seed_file, PathBuf::from("/s"));
        assert_eq!(run.quic.listen, "[::]:7300".parse().unwrap());
        assert_eq!(run.socket.path, PathBuf::from("/m.sock"));
        assert_eq!(run.admin.path, PathBuf::from("/admin.sock"));
        assert_eq!(run.mesh, MESH);
        assert_eq!(run.issuer, issuer_key());
        assert_eq!(run.members, vec![a]);
        assert_eq!(run.members_files, vec![PathBuf::from("/members")]);
        assert_eq!(run.quic.interfaces, []);
        assert_eq!(run.seeds, []);
        assert_eq!(run.discovery, Discovery::None);
        assert_eq!(
            run.log_filter,
            LogFilter {
                said_by: "filter under [log] in the configuration file",
                directives: "meshd=debug,warn".to_owned()
            }
        );
        assert_eq!(run.log_format, LogFormat::Json);

        let mut neighbours = PeeringConfig::default();
        let mut protocol = ProtocolConfig::default();
        let mut runtime = RuntimeConfig::default();
        neighbours.max_neighbors = 3;
        runtime.interface_poll_ms = 500;
        protocol.hello_interval_ms = 200;
        protocol.dead_interval_ms = 900;
        neighbours.backoff_min_ms = 250;
        neighbours.expiry_ms = 20_000;
        protocol.lsa_refresh_ms = 20_000;
        neighbours.backoff_max_ms = 9_000;
        neighbours.probe_max_ms = 1_000;
        assert_eq!(
            (run.neighbours, run.protocol, run.runtime),
            (neighbours, protocol, runtime)
        );
        assert_eq!(run.quic.send_window.get(), 4096);
    }

    #[test]
    fn each_key_that_tunes_the_node_sets_the_one_value_it_names() {
        let text = format!(
            "{NODE}[discovery]\nmax_neighbors = 11\nannounce_interval_ms = 5001\nstartup_announces = 4\n\
             startup_interval_ms = 251\nexpiry_ms = 15001\nbackoff_min_ms = 501\nbackoff_max_ms = 30001\n\
             probe_max_ms = 2001\nselect_hold_ms = 1001\nstable_link_ms = 10001\ninterface_poll_ms = 2002\n\
             [protocol]\nhello_interval_ms = 1003\ndead_interval_ms = 4001\nlsa_refresh_ms = 30002\n\
             lsa_lifetime_ms = 120001\nhop_decrement_ms = 101\nlsa_holddown_ms = 1004\ndefault_ttl = 63\n\
             link_message_bytes = 4194305\nlink_publish_bytes = 1048577\n\
             [link]\nsend_window = 1048578\n"
        );
        let mut tuned = resolved(Layer::default(), NODE).unwrap();
        let neighbours = &mut tuned.neighbours;
        neighbours.max_neighbors = 11;
        neighbours.announce_interval_ms = 5_001;
        neighbours.startup_announces = 4;
        neighbours.startup_interval_ms = 251;
        neighbours.expiry_ms = 15_001;
        neighbours.backoff_min_ms = 501;
        neighbours.backoff_max_ms = 30_001;
        neighbours.probe_max_ms = 2_001;
        neighbours.select_hold_ms = 1_001;
        neighbours.stable_link_ms = 10_001;
        tuned.runtime.interface_poll_ms = 2_002;
        let protocol = &mut tuned.protocol;
        protocol.hello_interval_ms = 1_003;
        protocol.dead_interval_ms = 4_001;
        protocol.lsa_refresh_ms = 30_002;
        protocol.lsa_lifetime_ms = 120_001;
        protocol.hop_decrement_ms = 101;
        protocol.lsa_holddown_ms = 1_004;
        protocol.default_ttl = 63;
        protocol.link_message_bytes = 4_194_305;
        protocol.link_publish_bytes = 1_048_577;
        tuned.quic.send_window = NonZeroU64::new(1_048_578).unwrap();
        assert_eq!(resolved(Layer::default(), &text), Ok(tuned));
    }

    #[test]
    fn a_flag_wins_over_the_file_and_members_and_dial_add_to_its_lists() {
        let (a, b) = (issued(1, 1, 1), issued(2, 2, 1));
        let node = NODE.replacen(
            "socket = \"/admin.sock\"\n",
            "socket = \"/admin.sock\"\ngroup = \"wheel\"\n",
            1,
        );
        let text = format!(
            "{node}socket_group = \"operators\"\nmembers = [\"{a}\"]\nmembers_files = [\"/members\"]\n\
             [discovery]\nenabled = false\n[log]\nfilter = \"warn\"\nformat = \"json\"\n\
             [metrics]\nlisten = \"127.0.0.1:9464\"\n"
        );
        let flags = Layer {
            seed_file: Some("/other".into()),
            listen: Some("[::]:7400".parse().unwrap()),
            socket: Some("/other.sock".into()),
            socket_group: Some("apps".to_owned()),
            admin_socket: Some("/other-admin.sock".into()),
            admin_group: Some("0".to_owned()),
            mesh: Some(MeshId::from_bytes([0x11; 16])),
            issuer: Some([0x22; 32]),
            members: vec![b, a],
            members_files: vec!["/more".into(), "/members".into()],
            seeds: vec![
                "10.0.0.2:7300".parse().unwrap(),
                "10.0.0.1:7300".parse().unwrap(),
            ],
            discover: Some(true),
            log_filter: Some(LogFilter {
                said_by: "--log-filter",
                directives: "debug".to_owned(),
            }),
            log_format: Some(LogFormat::Text),
            metrics: Some(MetricsListen::Off),
        };
        let run = resolved(flags, &text).unwrap();
        assert_eq!(run.seed_file, PathBuf::from("/other"));
        assert_eq!(run.quic.listen, "[::]:7400".parse().unwrap());
        assert_eq!(
            run.socket,
            SocketConfig {
                path: "/other.sock".into(),
                group: Some("apps".to_owned())
            }
        );
        assert_eq!(
            run.admin,
            SocketConfig {
                path: "/other-admin.sock".into(),
                group: Some("0".to_owned())
            }
        );
        assert_eq!(run.mesh, MeshId::from_bytes([0x11; 16]));
        assert_eq!(run.issuer, [0x22; 32]);
        assert_eq!(
            run.members,
            vec![a, b],
            "the file's entries first, and a record given twice once"
        );
        assert_eq!(
            run.members_files,
            vec![PathBuf::from("/members"), PathBuf::from("/more")]
        );
        assert_eq!(
            run.seeds,
            vec![
                "10.0.0.2:7300".parse().unwrap(),
                "10.0.0.1:7300".parse().unwrap()
            ]
        );
        assert_eq!(run.quic.interfaces, []);
        assert_eq!(run.discovery, Discovery::LINK_LOCAL);
        assert_eq!(
            run.log_filter,
            LogFilter {
                said_by: "--log-filter",
                directives: "debug".to_owned()
            }
        );
        assert_eq!(run.log_format, LogFormat::Text);
        assert_eq!(run.metrics, None, "--metrics-listen off wins over the file");
    }

    #[test]
    fn metrics_are_off_unless_the_flag_or_the_file_gives_an_address_and_the_flag_wins() {
        let at = |text: &str| -> std::net::SocketAddr { text.parse().unwrap() };
        assert_eq!(resolved(Layer::default(), NODE).unwrap().metrics, None);
        let file = format!("{NODE}[metrics]\nlisten = \"127.0.0.1:9464\"\n");
        assert_eq!(
            resolved(Layer::default(), &file).unwrap().metrics,
            Some(at("127.0.0.1:9464"))
        );
        let flag = |listen| Layer {
            metrics: Some(listen),
            ..Layer::default()
        };
        assert_eq!(
            resolved(flag(MetricsListen::At(at("[::1]:9465"))), &file)
                .unwrap()
                .metrics,
            Some(at("[::1]:9465"))
        );
        assert_eq!(
            resolved(flag(MetricsListen::At(at("[::1]:9465"))), NODE)
                .unwrap()
                .metrics,
            Some(at("[::1]:9465"))
        );
        let off = format!("{NODE}[metrics]\nlisten = \"off\"\n");
        assert_eq!(resolved(Layer::default(), &off).unwrap().metrics, None);
        let refused = File::parse(&format!("{NODE}[metrics]\nlisten = \"9464\"\n"))
            .unwrap_err()
            .to_string();
        assert!(
            refused.contains("\"9464\" is neither off nor a socket address"),
            "{refused}"
        );
    }

    #[test]
    fn the_flag_says_what_to_log_then_rust_log_then_the_file_then_info() {
        let said = |flag: &str, rust_log: Option<&str>, log: &str| {
            let line = format!("run --config /etc/meshd/meshd.toml {flag}");
            let Ok(Command::Run(args)) = parse(line.split_whitespace().map(String::from)) else {
                panic!("{line}");
            };
            let path = Path::new("/etc/meshd/meshd.toml");
            let run = resolve(
                args.flags,
                rust_log,
                Some((path, file(&format!("{NODE}{log}")))),
            );
            run.map(|run| (run.log_filter.said_by, run.log_filter.directives))
                .unwrap()
        };
        let warn = "[log]\nfilter = \"warn\"\n";
        assert_eq!(
            said("", None, ""),
            ("the default filter", "info".to_owned())
        );
        assert_eq!(said("", Some("  "), "").1, "info");
        assert_eq!(
            said("", None, warn),
            (
                "filter under [log] in the configuration file",
                "warn".to_owned()
            )
        );
        assert_eq!(said("", Some(" "), warn).1, "warn");
        assert_eq!(
            said("", Some("debug"), warn),
            ("RUST_LOG", "debug".to_owned())
        );
        assert_eq!(
            said("--log-filter error", Some("debug"), warn),
            ("--log-filter", "error".to_owned())
        );
    }

    #[test]
    fn a_key_absent_from_the_file_keeps_its_default() {
        let run = resolved(Layer::default(), NODE).unwrap();
        assert_eq!(run.quic, QuicConfig::new("[::]:7300".parse().unwrap()));
        assert!(run.seeds.is_empty());
        assert_eq!(run.discovery, Discovery::LINK_LOCAL);
        assert!(run.members.is_empty());
        assert!(run.members_files.is_empty());
        assert_eq!(
            run.log_filter,
            LogFilter {
                said_by: "the default filter",
                directives: "info".to_owned()
            }
        );
        assert_eq!(run.log_format, LogFormat::Text);
        assert_eq!(
            (run.neighbours, run.protocol, run.runtime),
            (
                PeeringConfig::default(),
                ProtocolConfig::default(),
                RuntimeConfig::default()
            )
        );
    }

    #[test]
    fn a_key_or_a_section_the_file_may_not_hold_is_refused_with_its_name() {
        for (text, name) in [
            ("[node]\nseedfile = \"/s\"\n", "seedfile"),
            ("[discovery]\nmax_neighbours = 4\n", "max_neighbours"),
            ("[protocol]\nhello_interval = 200\n", "hello_interval"),
            ("[link]\nwindow = 1\n", "window"),
            ("[link]\nredial_after_ms = 1000\n", "redial_after_ms"),
            ("[log]\nlevel = \"info\"\n", "level"),
            ("[admin]\nmode = 432\n", "mode"),
            ("[node]\nadmin_socket = \"/a.sock\"\n", "admin_socket"),
            ("[runtime]\nredial_after_ms = 1\n", "runtime"),
            ("listen = \"[::]:7300\"\n", "listen"),
        ] {
            let reason = File::parse(text).expect_err(text).to_string();
            assert!(reason.contains("unknown field"), "{text}: {reason}");
            assert!(reason.contains(&format!("`{name}`")), "{text}: {reason}");
        }
    }

    #[test]
    fn a_value_of_the_wrong_kind_is_refused_with_its_line() {
        for (text, needle) in [
            ("[node]\nlisten = \"nowhere\"\n", "line 2"),
            ("[node]\nmembers = [\"abcd\"]\n", "is not a member record"),
            ("[node]\nmesh = \"4d4d\"\n", "is not a mesh id"),
            ("[node]\nissuer = \"abcd\"\n", "is not a public key"),
            ("[node]\ntrust = []\n", "unknown field `trust`"),
            ("[node]\ndial = []\n", "unknown field `dial`"),
            ("[discovery]\nenabled = \"yes\"\n", "line 2"),
            ("[discovery]\nmax_neighbors = -1\n", "line 2"),
            ("[protocol]\ndefault_ttl = 300\n", "line 2"),
            ("[log]\nformat = \"yaml\"\n", "`text`"),
            ("[node\n", "line 1"),
        ] {
            let reason = File::parse(text).expect_err(text).to_string();
            assert!(reason.contains(needle), "{text}: {reason}");
        }
    }

    #[test]
    fn tuning_that_cannot_work_is_refused_with_the_file_and_the_message_of_the_part_that_refuses_it()
     {
        let refused = resolved(
            Layer::default(),
            &format!("{NODE}[protocol]\ndead_interval_ms = 500\n"),
        );
        assert_eq!(
            refused.map_err(|e| e.to_string()),
            Err(
                "/etc/meshd/meshd.toml: invalid config: dead_interval_ms must exceed hello_interval_ms"
                    .to_owned()
            )
        );
    }

    #[test]
    fn a_send_window_of_zero_is_refused_with_the_file_and_the_key() {
        let refused = resolved(
            Layer::default(),
            &format!("{NODE}[link]\nsend_window = 0\n"),
        );
        assert_eq!(
            refused.map_err(|e| e.to_string()),
            Err(
                "/etc/meshd/meshd.toml: invalid link config: link_send_window must be positive"
                    .to_owned()
            )
        );
    }

    #[test]
    fn a_probe_max_ms_the_file_leaves_out_is_its_default_brought_within_the_backoffs_it_writes() {
        for (discovery, probe_max_ms) in [
            ("backoff_max_ms = 1000\n", 1_000),
            ("backoff_min_ms = 3000\n", 3_000),
            ("backoff_min_ms = 100\nbackoff_max_ms = 900\n", 900),
            ("backoff_max_ms = 5000\n", 2_000),
        ] {
            let run = resolved(Layer::default(), &format!("{NODE}[discovery]\n{discovery}"));
            assert_eq!(
                run.map(|run| run.neighbours.probe_max_ms)
                    .map_err(|e| e.to_string()),
                Ok(probe_max_ms),
                "{discovery}"
            );
        }
    }

    #[test]
    fn a_probe_max_ms_the_file_writes_outside_its_backoffs_is_refused() {
        for (discovery, reason) in [
            (
                "backoff_max_ms = 1000\nprobe_max_ms = 2000\n",
                "probe_max_ms must lie between backoff_min_ms and backoff_max_ms",
            ),
            (
                "backoff_min_ms = 3000\nprobe_max_ms = 2000\n",
                "probe_max_ms must lie between backoff_min_ms and backoff_max_ms",
            ),
            (
                "backoff_min_ms = 3000\nbackoff_max_ms = 1000\n",
                "backoff_max_ms must be at least backoff_min_ms",
            ),
        ] {
            let refused = resolved(Layer::default(), &format!("{NODE}[discovery]\n{discovery}"));
            assert_eq!(
                refused.map_err(|e| e.to_string()),
                Err(format!(
                    "/etc/meshd/meshd.toml: invalid peering config: {reason}"
                )),
                "{discovery}"
            );
        }
    }

    #[test]
    fn flags_alone_make_a_run_with_every_default() {
        let a = issued(1, 1, 1);
        let flags = Layer {
            seed_file: Some("/s".into()),
            listen: Some("[::]:7300".parse().unwrap()),
            socket: Some("/m.sock".into()),
            admin_socket: Some("/admin.sock".into()),
            mesh: Some(MESH),
            issuer: Some(issuer_key()),
            members: vec![a, a],
            ..Layer::default()
        };
        assert_eq!(
            resolve(flags, None, None),
            Ok(Run {
                seed_file: "/s".into(),
                socket: SocketConfig {
                    path: "/m.sock".into(),
                    group: None,
                },
                admin: SocketConfig {
                    path: "/admin.sock".into(),
                    group: None,
                },
                mesh: MESH,
                issuer: issuer_key(),
                members: vec![a],
                members_files: Vec::new(),
                log_filter: LogFilter {
                    said_by: "the default filter",
                    directives: "info".to_owned(),
                },
                log_format: LogFormat::Text,
                metrics: None,
                quic: QuicConfig::new("[::]:7300".parse().unwrap()),
                seeds: Vec::new(),
                discovery: Discovery::LINK_LOCAL,
                neighbours: PeeringConfig::default(),
                protocol: ProtocolConfig::default(),
                runtime: RuntimeConfig::default(),
            })
        );
    }

    #[test]
    fn what_neither_the_flags_nor_the_file_give_is_named_with_both_places() {
        let without_issuer = NODE.split_inclusive('\n').take(7).collect::<String>();
        let refused = resolved(Layer::default(), &without_issuer);
        assert_eq!(
            refused.map_err(|e| e.to_string()),
            Err(
                "no issuer's public key: give --issuer, or issuer under [node] in /etc/meshd/meshd.toml"
                    .to_owned()
            )
        );
        let refused = resolved(Layer::default(), "[node]\nseed_file = \"/s\"\n");
        assert_eq!(
            refused.map_err(|e| e.to_string()),
            Err(
                "no listen address: give --listen, or listen under [node] in /etc/meshd/meshd.toml"
                    .to_owned()
            )
        );
        let flags = Layer {
            listen: Some("[::]:1".parse().unwrap()),
            ..Layer::default()
        };
        let refused = resolved(flags, "[node]\nseed_file = \"/s\"\n");
        assert!(refused.is_err_and(|e| e.to_string().starts_with("no socket: give --socket")));
        let refused = resolve(Layer::default(), None, None);
        assert_eq!(
            refused.map_err(|e| e.to_string()),
            Err(format!(
                "--seed-file is required without --config\n\n{}",
                crate::cli::USAGE
            ))
        );
    }

    #[test]
    fn the_file_gives_the_admin_socket_under_admin_and_a_group_for_each_socket() {
        let text = NODE.replacen(
            "[admin]\nsocket = \"/admin.sock\"\n",
            "[admin]\nsocket = \"/run/meshd/admin.sock\"\ngroup = \"20\"\n",
            1,
        ) + "socket_group = \"apps\"\n";
        let run = resolved(Layer::default(), &text).unwrap();
        assert_eq!(
            (run.socket, run.admin),
            (
                SocketConfig {
                    path: "/m.sock".into(),
                    group: Some("apps".to_owned())
                },
                SocketConfig {
                    path: "/run/meshd/admin.sock".into(),
                    group: Some("20".to_owned())
                }
            )
        );
        let unset = resolved(Layer::default(), NODE).unwrap();
        assert_eq!((unset.socket.group, unset.admin.group), (None, None));
        assert_eq!(
            file(&text).admin_socket(),
            Some(PathBuf::from("/run/meshd/admin.sock"))
        );
    }

    #[test]
    fn a_run_without_an_admin_socket_says_where_to_give_one() {
        let without_admin = NODE.replacen("[admin]\nsocket = \"/admin.sock\"\n", "", 1);
        assert_eq!(
            resolved(Layer::default(), &without_admin).map_err(|e| e.to_string()),
            Err(
                "no admin socket: give --admin-socket, or socket under [admin] in /etc/meshd/meshd.toml"
                    .to_owned()
            )
        );
        let flags = Layer {
            seed_file: Some("/s".into()),
            listen: Some("[::]:7300".parse().unwrap()),
            socket: Some("/m.sock".into()),
            mesh: Some(MESH),
            issuer: Some(issuer_key()),
            ..Layer::default()
        };
        assert_eq!(
            resolve(flags, None, None).map_err(|e| e.to_string()),
            Err(format!(
                "--admin-socket is required without --config\n\n{}",
                crate::cli::USAGE
            ))
        );
    }

    #[test]
    fn one_path_for_the_socket_and_the_admin_socket_is_refused() {
        let flags = Layer {
            admin_socket: Some("/m.sock".into()),
            ..Layer::default()
        };
        assert_eq!(
            resolved(flags, NODE).map_err(|e| e.to_string()),
            Err(
                "/etc/meshd/meshd.toml: /m.sock is both the socket and the admin socket: give each its own path"
                    .to_owned()
            )
        );
    }
}
