use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;

use coordination_node::{
    Discovery, MemberRecord, MeshId, PeeringConfig, ProtocolConfig, QuicConfig, RuntimeConfig,
    Unheard, public_key,
};

use crate::{Failure, Group, keys, members};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Layer {
    pub seed_file: Option<PathBuf>,
    pub listen: Option<SocketAddr>,
    pub socket: Option<PathBuf>,
    pub socket_group: Option<String>,
    pub admin_socket: Option<PathBuf>,
    pub admin_group: Option<String>,
    pub mesh: Option<MeshId>,
    pub issuer: Option<[u8; 32]>,
    pub members: Vec<MemberRecord>,
    pub members_files: Vec<PathBuf>,
    pub seeds: Vec<SocketAddr>,
    pub discover: Option<bool>,
    pub log_filter: Option<LogFilter>,
    pub log_format: Option<LogFormat>,
    pub metrics: Option<MetricsListen>,
}

impl Layer {
    #[must_use]
    pub fn rust_log(value: Option<&str>) -> Self {
        Self {
            log_filter: value
                .filter(|directives| !directives.trim().is_empty())
                .map(|directives| LogFilter {
                    said_by: "RUST_LOG",
                    directives: directives.to_owned(),
                }),
            ..Self::default()
        }
    }

    #[must_use]
    pub fn over(self, below: Self) -> Self {
        Self {
            seed_file: self.seed_file.or(below.seed_file),
            listen: self.listen.or(below.listen),
            socket: self.socket.or(below.socket),
            socket_group: self.socket_group.or(below.socket_group),
            admin_socket: self.admin_socket.or(below.admin_socket),
            admin_group: self.admin_group.or(below.admin_group),
            mesh: self.mesh.or(below.mesh),
            issuer: self.issuer.or(below.issuer),
            members: append(below.members, self.members),
            members_files: append(below.members_files, self.members_files),
            seeds: append(below.seeds, self.seeds),
            discover: self.discover.or(below.discover),
            log_filter: self.log_filter.or(below.log_filter),
            log_format: self.log_format.or(below.log_format),
            metrics: self.metrics.or(below.metrics),
        }
    }
}

fn append<T: PartialEq>(below: Vec<T>, above: Vec<T>) -> Vec<T> {
    let mut all = Vec::with_capacity(below.len().saturating_add(above.len()));
    for item in below.into_iter().chain(above) {
        if !all.contains(&item) {
            all.push(item);
        }
    }
    all
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    pub seed_file: PathBuf,
    pub socket: SocketConfig,
    pub admin: SocketConfig,
    pub mesh: MeshId,
    pub issuer: [u8; 32],
    pub members: Vec<MemberRecord>,
    pub members_files: Vec<PathBuf>,
    pub log_filter: LogFilter,
    pub log_format: LogFormat,
    pub metrics: Option<SocketAddr>,
    pub quic: QuicConfig,
    pub seeds: Vec<SocketAddr>,
    pub discovery: Discovery,
    pub neighbours: PeeringConfig,
    pub protocol: ProtocolConfig,
    pub runtime: RuntimeConfig,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SocketConfig {
    pub path: PathBuf,
    pub group: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogFilter {
    pub said_by: &'static str,
    pub directives: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricsListen {
    Off,
    At(SocketAddr),
}

impl FromStr for MetricsListen {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text == "off" {
            return Ok(Self::Off);
        }
        text.parse().map(Self::At).map_err(|e| {
            format!("{text:?} is neither off nor a socket address such as 127.0.0.1:9464: {e}")
        })
    }
}

impl MetricsListen {
    #[must_use]
    pub fn address(self) -> Option<SocketAddr> {
        match self {
            Self::Off => None,
            Self::At(address) => Some(address),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Loaded {
    pub seed: [u8; 32],
    pub seed_exposed: Option<u32>,
    pub members: Vec<MemberRecord>,
}

impl SocketConfig {
    pub fn find_group(&self) -> Result<Option<Group>, Failure> {
        self.group
            .as_deref()
            .map(|said| {
                Group::find(said).map_err(|e| {
                    Failure::new(format!(
                        "cannot give {} to the group {said}: {e}",
                        self.path.display()
                    ))
                })
            })
            .transpose()
    }
}

impl Run {
    #[must_use]
    pub fn unheard(&self) -> Option<Unheard> {
        Unheard::on(self.quic.listen, &self.discovery)
    }

    pub fn seed(&self) -> Result<([u8; 32], Option<u32>), Failure> {
        let seed = keys::read_seed(&self.seed_file)?;
        Ok((seed, keys::exposed(&self.seed_file)))
    }

    pub fn members(&self) -> Result<Vec<MemberRecord>, Failure> {
        let mut members = self.members.clone();
        for file in &self.members_files {
            members.extend(members::read_members(file)?);
        }
        Ok(members)
    }

    pub fn load(&self) -> Result<Loaded, Failure> {
        let (seed, seed_exposed) = self.seed()?;
        Ok(Loaded {
            seed,
            seed_exposed,
            members: self.members()?,
        })
    }
}

impl Loaded {
    #[must_use]
    pub fn own(&self, run: &Run) -> Option<&MemberRecord> {
        let key = public_key(self.seed);
        self.members
            .iter()
            .filter(|record| record.mesh == run.mesh && record.public_key == key)
            .max_by_key(|record| record.revision)
    }
}

impl fmt::Debug for Loaded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            seed: _,
            seed_exposed,
            members,
        } = self;
        f.debug_struct("Loaded")
            .field("seed_exposed", seed_exposed)
            .field("members", members)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use coordination_node::{Issuer, NodeId};
    use messaging_testkit::MESH;

    use super::*;

    const SEED: [u8; 32] = [7; 32];

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("meshd-settings-{}-{name}", std::process::id()));
        drop(std::fs::remove_dir_all(&dir));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn run(dir: &std::path::Path, mesh: MeshId, issuer: &Issuer) -> Run {
        Run {
            seed_file: dir.join("seed"),
            socket: SocketConfig {
                path: dir.join("m.sock"),
                group: None,
            },
            admin: SocketConfig {
                path: dir.join("admin.sock"),
                group: None,
            },
            mesh,
            issuer: issuer.public_key(),
            members: Vec::new(),
            members_files: vec![dir.join("members")],
            log_filter: LogFilter {
                said_by: "the default filter",
                directives: "info".to_owned(),
            },
            log_format: LogFormat::Text,
            metrics: None,
            quic: QuicConfig::new("127.0.0.1:0".parse().unwrap()),
            seeds: Vec::new(),
            discovery: Discovery::None,
            neighbours: PeeringConfig::default(),
            protocol: ProtocolConfig::default(),
            runtime: RuntimeConfig::default(),
        }
    }

    #[test]
    fn a_run_loads_its_seed_and_its_records_and_finds_its_own_at_the_highest_revision() {
        let dir = scratch("load");
        let mesh = MESH;
        let issuer = messaging_testkit::issuer();
        let issue = |node: u16, seed: [u8; 32], revision: u64| {
            issuer
                .issue(mesh, NodeId::from_raw(node), public_key(seed), revision)
                .unwrap()
        };
        let mut run = run(&dir, mesh, &issuer);
        std::fs::write(&run.seed_file, format!("{}\n", "07".repeat(32))).unwrap();
        std::fs::write(
            &run.members_files[0],
            format!("{}\n{}\n", issue(2, [8; 32], 1), issue(1, SEED, 2)),
        )
        .unwrap();
        run.members = vec![issue(1, SEED, 1)];

        let loaded = run.load().unwrap();
        assert_eq!(loaded.seed, SEED);
        assert_eq!(loaded.members.len(), 3);
        assert_eq!(loaded.members[0], run.members[0]);
        assert_eq!(loaded.own(&run).map(|own| own.revision), Some(2));

        run.mesh = MeshId::from_bytes([0x4e; 16]);
        assert_eq!(loaded.own(&run), None);
    }

    #[test]
    fn a_run_that_cannot_read_a_file_names_it() {
        let dir = scratch("unreadable");
        let issuer = messaging_testkit::issuer();
        let run = run(&dir, MESH, &issuer);
        let refused = run.load().unwrap_err().to_string();
        assert!(refused.contains("seed"), "{refused}");

        std::fs::write(&run.seed_file, "07".repeat(32)).unwrap();
        let refused = run.load().unwrap_err().to_string();
        assert!(refused.contains("members"), "{refused}");
    }

    #[test]
    fn what_a_run_loaded_shows_all_but_its_seed() {
        let seed: [u8; 32] = std::array::from_fn(|i| 0xa1 + u8::try_from(i).unwrap());
        let record = messaging_testkit::issuer()
            .issue(MESH, NodeId::from_raw(1), public_key(seed), 1)
            .unwrap();
        let loaded = Loaded {
            seed,
            seed_exposed: Some(0o644),
            members: vec![record],
        };

        let decimal = seed.map(|byte| byte.to_string()).concat();
        for shown in [
            format!("{loaded:?}"),
            format!("{loaded:#?}"),
            format!("{loaded:02x?}"),
            format!("{loaded:02X?}"),
        ] {
            let run_together = shown.replace([',', ' ', '\n'], "").to_lowercase();
            assert!(!run_together.contains(&decimal), "{shown}");
            assert!(!run_together.contains(&crate::text::hex(&seed)), "{shown}");
        }

        let shown = format!("{loaded:?}");
        for field in [
            format!("seed_exposed: {:?}", loaded.seed_exposed),
            format!("members: {:?}", loaded.members),
        ] {
            assert!(shown.contains(&field), "no {field} in {shown}");
        }
    }
}
