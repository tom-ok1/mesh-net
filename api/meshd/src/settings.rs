use std::net::SocketAddr;
use std::path::PathBuf;

use coordination_node::{MemberRecord, MeshId, Tuning, public_key};

use crate::{Failure, keys, members};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    pub seed_file: PathBuf,
    pub listen: SocketAddr,
    pub socket: PathBuf,
    pub mesh: MeshId,
    pub issuer: [u8; 32],
    pub members: Vec<MemberRecord>,
    pub members_files: Vec<PathBuf>,
    pub dial: Vec<SocketAddr>,
    pub discover: bool,
    pub log_filter: Option<String>,
    pub file_log_filter: Option<String>,
    pub log_format: LogFormat,
    pub tuning: Tuning,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Loaded {
    pub seed: [u8; 32],
    pub seed_exposed: Option<u32>,
    pub members: Vec<MemberRecord>,
}

impl Run {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogFilter<'a> {
    pub said_by: &'static str,
    pub directives: &'a str,
}

impl Run {
    #[must_use]
    pub fn log_filter<'a>(&'a self, rust_log: Option<&'a str>) -> LogFilter<'a> {
        let from = |said_by, directives| LogFilter {
            said_by,
            directives,
        };
        match (&self.log_filter, rust_log, &self.file_log_filter) {
            (Some(flag), _, _) => from("--log-filter", flag),
            (None, Some(env), _) if !env.trim().is_empty() => from("RUST_LOG", env),
            (None, _, Some(file)) => from("filter under [log] in the configuration file", file),
            (None, _, None) => from("the default filter", "info"),
        }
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

#[cfg(test)]
mod tests {
    use coordination_node::{Issuer, NodeId};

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
            listen: "127.0.0.1:0".parse().unwrap(),
            socket: dir.join("m.sock"),
            mesh,
            issuer: issuer.public_key(),
            members: Vec::new(),
            members_files: vec![dir.join("members")],
            dial: Vec::new(),
            discover: false,
            log_filter: None,
            file_log_filter: None,
            log_format: LogFormat::Text,
            tuning: Tuning::default(),
        }
    }

    #[test]
    fn a_run_loads_its_seed_and_its_records_and_finds_its_own_at_the_highest_revision() {
        let dir = scratch("load");
        let mesh = MeshId::from_bytes([0x4d; 16]);
        let issuer = Issuer::from_seed([0xee; 32]);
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
    fn the_flag_says_what_to_log_then_rust_log_then_the_file_then_info() {
        let issuer = Issuer::from_seed([0xee; 32]);
        let mut run = run(
            std::path::Path::new("/"),
            MeshId::from_bytes([0x4d; 16]),
            &issuer,
        );
        let said = |run: &Run, env| {
            let filter = run.log_filter(env);
            (filter.said_by, filter.directives.to_owned())
        };
        assert_eq!(said(&run, None).1, "info");
        assert_eq!(said(&run, Some("  ")).1, "info");
        run.file_log_filter = Some("warn".to_owned());
        assert_eq!(
            said(&run, None),
            (
                "filter under [log] in the configuration file",
                "warn".to_owned()
            )
        );
        assert_eq!(said(&run, Some(" ")).1, "warn");
        assert_eq!(said(&run, Some("debug")), ("RUST_LOG", "debug".to_owned()));
        run.log_filter = Some("error".to_owned());
        assert_eq!(
            said(&run, Some("debug")),
            ("--log-filter", "error".to_owned())
        );
    }

    #[test]
    fn a_run_that_cannot_read_a_file_names_it() {
        let dir = scratch("unreadable");
        let issuer = Issuer::from_seed([0xee; 32]);
        let run = run(&dir, MeshId::from_bytes([0x4d; 16]), &issuer);
        let refused = run.load().unwrap_err().to_string();
        assert!(refused.contains("seed"), "{refused}");

        std::fs::write(&run.seed_file, "07".repeat(32)).unwrap();
        let refused = run.load().unwrap_err().to_string();
        assert!(refused.contains("members"), "{refused}");
    }
}
