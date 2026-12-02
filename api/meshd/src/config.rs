//! The configuration file of `meshd run` (docs/adr/0045): TOML that says what the
//! flags say and what tunes the node. A flag wins over the file and the file over
//! the defaults; `--member`, `--members-file` and `--dial` add to the file's lists. A key the file
//! may not hold is an error, so a misspelt one is not silently a default.
//! `examples/meshd.toml` holds every key at its default.
//!
//! ```
//! use meshd::cli::RunArgs;
//! use meshd::config::{File, resolve};
//!
//! let file = File::parse(
//!     r#"
//!     [node]
//!     seed_file = "/var/lib/meshd/seed"
//!     listen = "[::]:7300"
//!     socket = "/run/meshd/meshd.sock"
//!     mesh = "4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d"
//!     issuer = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
//!     members_files = ["/etc/meshd/members"]
//!
//!     [discovery]
//!     max_neighbors = 4
//!     "#,
//! )?;
//! let args = RunArgs {
//!     listen: Some("[::]:7400".parse()?),
//!     ..RunArgs::default()
//! };
//! let run = resolve(args, Some(("meshd.toml".as_ref(), file)))?;
//! assert_eq!(run.listen, "[::]:7400".parse()?);
//! assert_eq!(run.tuning.neighbours.max_neighbors, 4);
//! assert_eq!(run.tuning.protocol.hello_interval_ms, 1_000);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use coordination_node::{MemberRecord, MeshId, Tuning};
use serde::Deserialize;
use serde::de::{Deserializer, Error as _};

use crate::Failure;
use crate::cli::RunArgs;
use crate::settings::{LogFormat, Run};
use crate::text::bytes32;

/// A configuration file as it was read: every key is optional.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct File {
    node: NodeSection,
    discovery: DiscoverySection,
    protocol: ProtocolSection,
    link: LinkSection,
    log: LogSection,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct NodeSection {
    seed_file: Option<PathBuf>,
    listen: Option<SocketAddr>,
    socket: Option<PathBuf>,
    #[serde(deserialize_with = "mesh_id")]
    mesh: Option<MeshId>,
    #[serde(deserialize_with = "public_key")]
    issuer: Option<[u8; 32]>,
    #[serde(deserialize_with = "records")]
    members: Vec<MemberRecord>,
    members_files: Vec<PathBuf>,
    dial: Vec<SocketAddr>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct DiscoverySection {
    enabled: Option<bool>,
    max_neighbors: Option<usize>,
    announce_interval_ms: Option<u64>,
    startup_announces: Option<u8>,
    startup_interval_ms: Option<u64>,
    expiry_ms: Option<u64>,
    backoff_min_ms: Option<u64>,
    backoff_max_ms: Option<u64>,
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
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct LinkSection {
    send_window: Option<u64>,
    redial_after_ms: Option<u64>,
    redial_max_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct LogSection {
    filter: Option<String>,
    format: Option<FileLogFormat>,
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

fn records<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<MemberRecord>, D::Error> {
    Vec::<String>::deserialize(deserializer)?
        .iter()
        .map(|text| {
            text.parse()
                .map_err(|e| D::Error::custom(format!("{text:?} is not a member record: {e}")))
        })
        .collect()
}

fn set<T>(slot: &mut T, value: Option<T>) {
    if let Some(value) = value {
        *slot = value;
    }
}

impl File {
    /// Reads the text of a configuration file.
    ///
    /// ```
    /// use meshd::config::File;
    ///
    /// assert!(File::parse("[discovery]\nenabled = false\n").is_ok());
    /// let misspelt = File::parse("[discovery]\nmax_neighbours = 4\n").map_err(|e| e.to_string());
    /// assert!(misspelt.is_err_and(|reason| reason.contains("unknown field `max_neighbours`")));
    /// ```
    ///
    /// # Errors
    ///
    /// A [`Failure`] that names the line and the key: text that is not TOML, a key
    /// or a section the file may not hold, or a value of the wrong type.
    pub fn parse(text: &str) -> Result<Self, Failure> {
        toml::from_str(text).map_err(|e| Failure::new(e.to_string().trim_end().to_owned()))
    }

    /// The socket the file names, if it names one: where `meshd status` finds the
    /// meshd that runs on this file.
    #[must_use]
    pub fn socket(&self) -> Option<PathBuf> {
        self.node.socket.clone()
    }

    fn tuning(&self) -> Tuning {
        let mut tuning = Tuning::default();
        let neighbours = &mut tuning.neighbours;
        let discovery = &self.discovery;
        set(&mut neighbours.max_neighbors, discovery.max_neighbors);
        set(
            &mut neighbours.announce_interval_ms,
            discovery.announce_interval_ms,
        );
        set(
            &mut neighbours.startup_announces,
            discovery.startup_announces,
        );
        set(
            &mut neighbours.startup_interval_ms,
            discovery.startup_interval_ms,
        );
        set(&mut neighbours.expiry_ms, discovery.expiry_ms);
        set(&mut neighbours.backoff_min_ms, discovery.backoff_min_ms);
        set(&mut neighbours.backoff_max_ms, discovery.backoff_max_ms);
        set(&mut neighbours.select_hold_ms, discovery.select_hold_ms);
        set(&mut neighbours.stable_link_ms, discovery.stable_link_ms);
        let protocol = &mut tuning.protocol;
        let file = &self.protocol;
        set(&mut protocol.hello_interval_ms, file.hello_interval_ms);
        set(&mut protocol.dead_interval_ms, file.dead_interval_ms);
        set(&mut protocol.lsa_refresh_ms, file.lsa_refresh_ms);
        set(&mut protocol.lsa_lifetime_ms, file.lsa_lifetime_ms);
        set(&mut protocol.hop_decrement_ms, file.hop_decrement_ms);
        set(&mut protocol.lsa_holddown_ms, file.lsa_holddown_ms);
        set(&mut protocol.default_ttl, file.default_ttl);
        set(&mut protocol.link_message_bytes, file.link_message_bytes);
        set(&mut protocol.link_publish_bytes, file.link_publish_bytes);
        let runtime = &mut tuning.runtime;
        set(&mut runtime.interface_poll_ms, discovery.interface_poll_ms);
        set(&mut runtime.redial_after_ms, self.link.redial_after_ms);
        set(&mut runtime.redial_max_ms, self.link.redial_max_ms);
        set(&mut tuning.link_send_window, self.link.send_window);
        tuning
    }
}

/// Reads the file at `path`.
///
/// # Errors
///
/// A [`Failure`] that starts with the path: the file cannot be read, or
/// [`File::parse`] refuses it.
pub fn read(path: &Path) -> Result<File, Failure> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Failure::new(format!("cannot read {}: {e}", path.display())))?;
    File::parse(&text).map_err(|e| Failure::new(format!("{}: {e}", path.display())))
}

/// What `meshd run` does when its command line says `args`: reads the
/// configuration file `--config` names, if any, and [`resolve`]s the two.
///
/// # Errors
///
/// The [`Failure`] of [`read`] or of [`resolve`].
pub fn load(args: RunArgs) -> Result<Run, Failure> {
    match args.config.clone() {
        Some(path) => {
            let file = read(&path)?;
            resolve(args, Some((&path, file)))
        }
        None => resolve(args, None),
    }
}

fn append<T: PartialEq>(file: Vec<T>, flags: Vec<T>) -> Vec<T> {
    let mut all = Vec::with_capacity(file.len().saturating_add(flags.len()));
    for item in file.into_iter().chain(flags) {
        if !all.contains(&item) {
            all.push(item);
        }
    }
    all
}

/// Puts the command line over the file over the defaults. A value the command
/// line gives wins; `--member`, `--members-file` and `--dial` add to the file's
/// lists, the file's entries first; what neither gives keeps its default. A path is used as it is
/// written, so a relative one is relative to where meshd runs.
///
/// # Errors
///
/// A [`Failure`] that names the file, if there is one: no seed file, listen
/// address, socket, mesh or issuer in either place, or tuning that cannot work, with the
/// message coordination-node's `Tuning::validate` gives.
pub fn resolve(args: RunArgs, file: Option<(&Path, File)>) -> Result<Run, Failure> {
    let (place, file) = match file {
        Some((path, file)) => (Some(path.display().to_string()), file),
        None => (None, File::default()),
    };
    let missing = |what: &str, flag: &str, key: &str| {
        Failure::new(match &place {
            Some(path) => format!("no {what}: give {flag}, or {key} under [node] in {path}"),
            None => format!("no {what}: give {flag}"),
        })
    };
    let tuning = file.tuning();
    tuning.validate().map_err(|e| {
        Failure::new(match &place {
            Some(path) => format!("{path}: {e}"),
            None => e.to_string(),
        })
    })?;
    let node = file.node;
    let file_format = file.log.format.map(|format| match format {
        FileLogFormat::Text => LogFormat::Text,
        FileLogFormat::Json => LogFormat::Json,
    });
    Ok(Run {
        seed_file: args
            .seed_file
            .or(node.seed_file)
            .ok_or_else(|| missing("seed file", "--seed-file", "seed_file"))?,
        listen: args
            .listen
            .or(node.listen)
            .ok_or_else(|| missing("listen address", "--listen", "listen"))?,
        socket: args
            .socket
            .or(node.socket)
            .ok_or_else(|| missing("socket", "--socket", "socket"))?,
        mesh: args
            .mesh
            .or(node.mesh)
            .ok_or_else(|| missing("mesh id", "--mesh", "mesh"))?,
        issuer: args
            .issuer
            .or(node.issuer)
            .ok_or_else(|| missing("issuer's public key", "--issuer", "issuer"))?,
        members: append(node.members, args.members),
        members_files: append(node.members_files, args.members_files),
        dial: append(node.dial, args.dial),
        discover: args.discover.or(file.discovery.enabled).unwrap_or(true),
        log_filter: args.log_filter,
        file_log_filter: file.log.filter,
        log_format: args.log_format.or(file_format).unwrap_or_default(),
        tuning,
    })
}

#[cfg(test)]
mod tests {
    use coordination_node::{Issuer, NodeId};

    use super::*;

    const EXAMPLE: &str = include_str!("../examples/meshd.toml");

    fn file(text: &str) -> File {
        File::parse(text).unwrap()
    }

    fn resolved(args: RunArgs, text: &str) -> Result<Run, Failure> {
        resolve(args, Some((Path::new("/etc/meshd/meshd.toml"), file(text))))
    }

    const NODE: &str = "[node]\nseed_file = \"/s\"\nlisten = \"[::]:7300\"\nsocket = \"/m.sock\"\nmesh = \"4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d\"\nissuer = \"d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a\"\n";
    const ISSUER_SEED: [u8; 32] = [0xee; 32];

    fn mesh_id() -> MeshId {
        MeshId::from_bytes([0x4d; 16])
    }

    fn issuer_key() -> [u8; 32] {
        bytes32("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a").unwrap()
    }

    fn issued(node: u16, seed: u8) -> MemberRecord {
        Issuer::from_seed(ISSUER_SEED)
            .issue(
                mesh_id(),
                NodeId::from_raw(node),
                coordination_node::public_key([seed; 32]),
                1,
            )
            .unwrap()
    }

    #[test]
    fn the_example_file_holds_every_key_at_its_default() {
        let run = resolved(RunArgs::default(), EXAMPLE).unwrap();
        assert_eq!(
            run,
            Run {
                seed_file: "/var/lib/meshd/seed".into(),
                listen: "[::]:7300".parse().unwrap(),
                socket: "/run/meshd/meshd.sock".into(),
                mesh: mesh_id(),
                issuer: issuer_key(),
                members: vec![],
                members_files: vec![],
                dial: vec![],
                discover: true,
                log_filter: None,
                file_log_filter: Some("info".to_owned()),
                log_format: LogFormat::Text,
                tuning: Tuning::default(),
            }
        );
        let example = file(EXAMPLE);
        let every_key_is_written = [
            format!("{:?}", example.node),
            format!("{:?}", example.discovery),
            format!("{:?}", example.protocol),
            format!("{:?}", example.link),
            format!("{:?}", example.log),
        ];
        for section in every_key_is_written {
            assert!(!section.contains("None"), "{section}");
        }
    }

    #[test]
    fn a_file_alone_says_what_the_flags_say_and_what_tunes_the_node() {
        let a = issued(1, 1);
        let text = format!(
            "{NODE}members = [\"{a}\"]\nmembers_files = [\"/members\"]\ndial = [\"10.0.0.1:7300\"]\n\
             [discovery]\nenabled = false\nmax_neighbors = 3\nexpiry_ms = 20000\ninterface_poll_ms = 500\n\
             [protocol]\nhello_interval_ms = 200\ndead_interval_ms = 900\nlsa_refresh_ms = 20000\n\
             [link]\nsend_window = 4096\nredial_after_ms = 250\nredial_max_ms = 9000\n\
             [log]\nfilter = \"meshd=debug,warn\"\nformat = \"json\"\n"
        );
        let run = resolved(RunArgs::default(), &text).unwrap();
        assert_eq!(run.seed_file, PathBuf::from("/s"));
        assert_eq!(run.listen, "[::]:7300".parse().unwrap());
        assert_eq!(run.socket, PathBuf::from("/m.sock"));
        assert_eq!(run.mesh, mesh_id());
        assert_eq!(run.issuer, issuer_key());
        assert_eq!(run.members, vec![a]);
        assert_eq!(run.members_files, vec![PathBuf::from("/members")]);
        assert_eq!(run.dial, vec!["10.0.0.1:7300".parse().unwrap()]);
        assert!(!run.discover);
        assert_eq!(run.log_filter, None);
        assert_eq!(run.file_log_filter.as_deref(), Some("meshd=debug,warn"));
        assert_eq!(run.log_format, LogFormat::Json);

        let mut tuning = Tuning::default();
        tuning.neighbours.max_neighbors = 3;
        tuning.runtime.interface_poll_ms = 500;
        tuning.protocol.hello_interval_ms = 200;
        tuning.protocol.dead_interval_ms = 900;
        tuning.link_send_window = 4096;
        tuning.runtime.redial_after_ms = 250;
        tuning.neighbours.expiry_ms = 20_000;
        tuning.protocol.lsa_refresh_ms = 20_000;
        tuning.runtime.redial_max_ms = 9_000;
        assert_eq!(run.tuning, tuning);
    }

    #[test]
    fn a_flag_wins_over_the_file_and_members_and_dial_add_to_its_lists() {
        let (a, b) = (issued(1, 1), issued(2, 2));
        let text = format!(
            "{NODE}members = [\"{a}\"]\nmembers_files = [\"/members\"]\ndial = [\"10.0.0.1:7300\"]\n\
             [discovery]\nenabled = false\n[log]\nfilter = \"warn\"\nformat = \"json\"\n"
        );
        let args = RunArgs {
            config: Some("/etc/meshd/meshd.toml".into()),
            seed_file: Some("/other".into()),
            listen: Some("[::]:7400".parse().unwrap()),
            socket: Some("/other.sock".into()),
            mesh: Some(MeshId::from_bytes([0x11; 16])),
            issuer: Some([0x22; 32]),
            members: vec![b, a],
            members_files: vec!["/more".into(), "/members".into()],
            dial: vec!["10.0.0.2:7300".parse().unwrap()],
            discover: Some(true),
            log_filter: Some("debug".to_owned()),
            log_format: Some(LogFormat::Text),
        };
        let run = resolved(args, &text).unwrap();
        assert_eq!(run.seed_file, PathBuf::from("/other"));
        assert_eq!(run.listen, "[::]:7400".parse().unwrap());
        assert_eq!(run.socket, PathBuf::from("/other.sock"));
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
            run.dial,
            vec![
                "10.0.0.1:7300".parse().unwrap(),
                "10.0.0.2:7300".parse().unwrap()
            ]
        );
        assert!(run.discover);
        assert_eq!(run.log_filter.as_deref(), Some("debug"));
        assert_eq!(run.file_log_filter.as_deref(), Some("warn"));
        assert_eq!(run.log_format, LogFormat::Text);
    }

    #[test]
    fn a_key_absent_from_the_file_keeps_its_default() {
        let run = resolved(RunArgs::default(), NODE).unwrap();
        assert!(run.discover);
        assert!(run.members.is_empty());
        assert!(run.members_files.is_empty());
        assert_eq!(run.file_log_filter, None);
        assert_eq!(run.log_format, LogFormat::Text);
        assert_eq!(run.tuning, Tuning::default());
    }

    #[test]
    fn a_key_or_a_section_the_file_may_not_hold_is_refused_with_its_name() {
        for (text, name) in [
            ("[node]\nseedfile = \"/s\"\n", "seedfile"),
            ("[discovery]\nmax_neighbours = 4\n", "max_neighbours"),
            ("[protocol]\nhello_interval = 200\n", "hello_interval"),
            ("[link]\nwindow = 1\n", "window"),
            ("[log]\nlevel = \"info\"\n", "level"),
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
            ("[node]\ndial = \"10.0.0.1:7300\"\n", "line 2"),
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
            RunArgs::default(),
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
    fn flags_alone_make_a_run_with_every_default() {
        let a = issued(1, 1);
        let args = RunArgs {
            seed_file: Some("/s".into()),
            listen: Some("[::]:7300".parse().unwrap()),
            socket: Some("/m.sock".into()),
            mesh: Some(mesh_id()),
            issuer: Some(issuer_key()),
            members: vec![a, a],
            ..RunArgs::default()
        };
        assert_eq!(
            resolve(args, None),
            Ok(Run {
                seed_file: "/s".into(),
                listen: "[::]:7300".parse().unwrap(),
                socket: "/m.sock".into(),
                mesh: mesh_id(),
                issuer: issuer_key(),
                members: vec![a],
                members_files: Vec::new(),
                dial: Vec::new(),
                discover: true,
                log_filter: None,
                file_log_filter: None,
                log_format: LogFormat::Text,
                tuning: Tuning::default(),
            })
        );
    }

    #[test]
    fn what_neither_the_flags_nor_the_file_give_is_named_with_both_places() {
        let without_issuer = NODE.split_inclusive('\n').take(5).collect::<String>();
        let refused = resolved(RunArgs::default(), &without_issuer);
        assert_eq!(
            refused.map_err(|e| e.to_string()),
            Err(
                "no issuer's public key: give --issuer, or issuer under [node] in /etc/meshd/meshd.toml"
                    .to_owned()
            )
        );
        let refused = resolved(RunArgs::default(), "[node]\nseed_file = \"/s\"\n");
        assert_eq!(
            refused.map_err(|e| e.to_string()),
            Err(
                "no listen address: give --listen, or listen under [node] in /etc/meshd/meshd.toml"
                    .to_owned()
            )
        );
        let args = RunArgs {
            listen: Some("[::]:1".parse().unwrap()),
            ..RunArgs::default()
        };
        let refused = resolved(args, "[node]\nseed_file = \"/s\"\n");
        assert!(refused.is_err_and(|e| e.to_string().starts_with("no socket: give --socket")));
        let refused = resolve(RunArgs::default(), None);
        assert_eq!(
            refused.map_err(|e| e.to_string()),
            Err("no seed file: give --seed-file".to_owned())
        );
    }
}
