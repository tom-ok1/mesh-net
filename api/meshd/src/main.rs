//! The binary `meshd` (docs/adr/0027): `meshd run` starts one node and serves it
//! over gRPC on a Unix domain socket until it is interrupted or terminated, and logs
//! on stderr (docs/adr/0029); `meshd public-key` prints the public key of a seed and
//! `meshd issue` signs a member record and adds it to a ledger (docs/adr/0044). See
//! [`meshd::cli::USAGE`].

use std::error::Error;
use std::fmt::Display;
use std::io::{Read as _, Write as _};

use coordination_node::Config;
use meshd::cli::{self, Command, Failure, Issue, LogFormat, Run};
use meshd::{Socket, serve};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tracing_subscriber::EnvFilter;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    match cli::parse(std::env::args().skip(1))? {
        Command::Help => writeln!(std::io::stdout().lock(), "{}", cli::USAGE)?,
        Command::PublicKey { seed_file } => {
            let key = cli::public_key_text(cli::read_seed(&seed_file)?);
            writeln!(std::io::stdout().lock(), "{key}")?;
        }
        Command::Issue(issue) => {
            let record = self::issue(&issue)?;
            writeln!(std::io::stdout().lock(), "{record}")?;
        }
        Command::Run(run) => self::run(run, Stop::catch()?).await?,
    }
    Ok(())
}

/// SIGINT and SIGTERM, caught from the moment a `Stop` is made: one that arrives
/// while meshd starts is taken once it serves.
struct Stop {
    interrupt: Signal,
    terminate: Signal,
}

impl Stop {
    fn catch() -> Result<Self, Failure> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt()).map_err(|e| failed("SIGINT", &e))?,
            terminate: signal(SignalKind::terminate()).map_err(|e| failed("SIGTERM", &e))?,
        })
    }

    /// The name of the first of the two signals to arrive.
    async fn recv(&mut self) -> &'static str {
        tokio::select! {
            _ = self.interrupt.recv() => "SIGINT",
            _ = self.terminate.recv() => "SIGTERM",
        }
    }
}

/// Installs the subscriber that writes on stderr: `--log-filter`, else `RUST_LOG`,
/// else `info`.
fn install_logs(run: &Run) -> Result<(), Failure> {
    let filter = match (&run.log_filter, std::env::var("RUST_LOG")) {
        (Some(directives), _) => {
            EnvFilter::try_new(directives).map_err(|e| failed("--log-filter", &e))?
        }
        (None, Ok(directives)) if !directives.trim().is_empty() => {
            EnvFilter::try_new(directives).map_err(|e| failed("RUST_LOG", &e))?
        }
        (None, _) => EnvFilter::new("info"),
    };
    let logs = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    let installed = match run.log_format {
        LogFormat::Text => logs.try_init(),
        LogFormat::Json => logs.json().try_init(),
    };
    installed.map_err(|e| failed("cannot install the log subscriber", &e))
}

/// Signs the record `issue` asks for if the ledger allows it, and appends it to the
/// ledger, which is created if absent. The ledger is locked from the moment it is
/// read until the record is on disk, so two commands at once decide one after the
/// other, and a record is returned only once the ledger holds it.
fn issue(issue: &Issue) -> Result<coordination_node::MemberRecord, Failure> {
    let issuer_seed = cli::read_seed(&issue.issuer_seed_file)?;
    let at_ledger = |e: std::io::Error| failed(&issue.ledger.display().to_string(), &e);
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(&issue.ledger)
        .map_err(at_ledger)?;
    file.lock().map_err(at_ledger)?;
    let mut ledger = String::new();
    file.read_to_string(&mut ledger).map_err(at_ledger)?;
    let record = cli::issue_record(issue, issuer_seed, &ledger)?;
    let separator = if ledger.is_empty() || ledger.ends_with('\n') {
        ""
    } else {
        "\n"
    };
    file.write_all(format!("{separator}{record}\n").as_bytes())
        .map_err(at_ledger)?;
    file.sync_all().map_err(at_ledger)?;
    file.unlock().map_err(at_ledger)?;
    Ok(record)
}

/// Starts the node and serves it until `stop` takes SIGINT or SIGTERM. The socket's
/// file is removed on the way out.
async fn run(run: Run, mut stop: Stop) -> Result<(), Failure> {
    install_logs(&run)?;
    let seed = cli::read_seed(&run.seed_file)?;
    let mut members = run.members;
    for file in &run.members_files {
        members.extend(cli::read_members(file)?);
    }
    let socket = Socket::bind(&run.socket)
        .map_err(|e| Failure::new(format!("cannot bind {}: {e}", run.socket.display())))?;
    let mut config = Config::new(seed, run.listen, run.mesh, run.issuer, members);
    config.dial = run.dial;
    config.discover = run.discover;
    let node = coordination_node::start(config).map_err(|e| failed("cannot start the node", &e))?;
    tracing::info!(
        node_id = %node.node_id,
        listen = %node.local_addr,
        socket = %socket.path().display(),
        discover = run.discover,
        "meshd is serving"
    );
    let stopped = tokio::select! {
        ran = node.runner.run() => ran
            .map_err(|e| failed("the node failed", &e))
            .map(|()| "the node stopped"),
        served = serve(node.handle, socket, std::future::pending()) => served
            .map_err(|e| failed("the gRPC server failed", &e))
            .map(|()| "the gRPC server stopped"),
        caught = stop.recv() => Ok(caught),
    };
    match &stopped {
        Ok(reason) => tracing::info!(reason, "meshd is stopping"),
        Err(failure) => tracing::error!(%failure, "meshd is stopping"),
    }
    stopped.map(drop)
}

fn failed(what: &str, error: &dyn Display) -> Failure {
    Failure::new(format!("{what}: {error}"))
}
