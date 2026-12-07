use std::net::SocketAddr;
use std::path::PathBuf;

use coordination_node::{
    MemberRecord, MeshConfig, MeshId, PeeringConfig, ProtocolConfig, QuicConfig, RuntimeConfig,
};

use crate::{Failure, keys, members};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Layer {
    pub seed_file: Option<PathBuf>,
    pub listen: Option<SocketAddr>,
    pub socket: Option<PathBuf>,
    pub mesh: Option<MeshId>,
    pub issuer: Option<[u8; 32]>,
    pub members: Vec<MemberRecord>,
    pub members_files: Vec<PathBuf>,
    pub dial: Vec<SocketAddr>,
    pub discover: Option<bool>,
    pub log_filter: Option<LogFilter>,
    pub log_format: Option<LogFormat>,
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
            mesh: self.mesh.or(below.mesh),
            issuer: self.issuer.or(below.issuer),
            members: append(below.members, self.members),
            members_files: append(below.members_files, self.members_files),
            dial: append(below.dial, self.dial),
            discover: self.discover.or(below.discover),
            log_filter: self.log_filter.or(below.log_filter),
            log_format: self.log_format.or(below.log_format),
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
    pub socket: PathBuf,
    pub mesh: MeshId,
    pub issuer: [u8; 32],
    pub members: Vec<MemberRecord>,
    pub members_files: Vec<PathBuf>,
    pub log_filter: LogFilter,
    pub log_format: LogFormat,
    pub quic: QuicConfig,
    pub neighbours: PeeringConfig,
    pub protocol: ProtocolConfig,
    pub runtime: RuntimeConfig,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogFilter {
    pub said_by: &'static str,
    pub directives: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

impl Run {
    pub fn seed(&self) -> Result<([u8; 32], Option<u32>), Failure> {
        let seed = keys::read_seed(&self.seed_file)?;
        Ok((seed, keys::exposed(&self.seed_file)))
    }

    pub fn mesh_config(&self, seed: [u8; 32]) -> Result<MeshConfig, Failure> {
        let mut members = self.members.clone();
        for file in &self.members_files {
            members.extend(members::read_members(file)?);
        }
        let mut mesh = MeshConfig::new(seed, self.mesh, self.issuer, members);
        mesh.neighbours = self.neighbours;
        mesh.protocol = self.protocol;
        mesh.runtime = self.runtime;
        Ok(mesh)
    }
}

#[cfg(test)]
mod tests {
    use coordination_node::{Discovery, Issuer, NodeId, public_key};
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
        let mut quic = QuicConfig::new("127.0.0.1:0".parse().unwrap());
        quic.discovery = Discovery::Off;
        Run {
            seed_file: dir.join("seed"),
            socket: dir.join("m.sock"),
            mesh,
            issuer: issuer.public_key(),
            members: Vec::new(),
            members_files: vec![dir.join("members")],
            log_filter: LogFilter {
                said_by: "the default filter",
                directives: "info".to_owned(),
            },
            log_format: LogFormat::Text,
            quic,
            neighbours: PeeringConfig::default(),
            protocol: ProtocolConfig::default(),
            runtime: RuntimeConfig::default(),
        }
    }

    #[test]
    fn a_run_loads_the_mesh_config_it_starts_with_from_its_seed_records_and_tuning() {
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
        run.protocol.hello_interval_ms = 250;

        assert_eq!(run.seed().unwrap().0, SEED);
        let loaded = run.mesh_config(SEED).unwrap();
        assert_eq!(loaded.seed, SEED);
        assert_eq!(loaded.mesh, mesh);
        assert_eq!(loaded.issuer, issuer.public_key());
        assert_eq!(
            loaded.members,
            vec![run.members[0], issue(2, [8; 32], 1), issue(1, SEED, 2)]
        );
        assert_eq!(loaded.protocol, run.protocol);
        assert_eq!(loaded.neighbours, run.neighbours);
        assert_eq!(loaded.runtime, run.runtime);
    }

    #[test]
    fn a_run_that_cannot_read_a_file_names_it() {
        let dir = scratch("unreadable");
        let issuer = messaging_testkit::issuer();
        let run = run(&dir, MESH, &issuer);
        let refused = run.seed().unwrap_err().to_string();
        assert!(refused.contains("seed"), "{refused}");

        let refused = run.mesh_config(SEED).unwrap_err().to_string();
        assert!(refused.contains("members"), "{refused}");
    }
}
