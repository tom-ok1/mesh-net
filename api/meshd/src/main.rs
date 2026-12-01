//! The binary `meshd` (docs/adr/0027): `meshd run` starts one node and serves it
//! over gRPC on a Unix domain socket until it is interrupted or terminated, and logs
//! on stderr (docs/adr/0029); `meshd public-key` prints the public key of a seed and
//! `meshd issue` signs a member record and adds it to a ledger (docs/adr/0044).
//! Beside them (docs/adr/0045), `meshd check-config` says whether `run` would take
//! its configuration, `meshd keygen` makes a seed file and `meshd status` prints
//! what a running meshd reports. See [`meshd::cli::USAGE`].

use std::error::Error;
use std::fmt::Display;
use std::io::Write as _;

use coordination_node::{Config, MemberRecord, public_key};
use meshd::cli::{self, Command, Failure, Issue, LogFormat, Run};
use meshd::{Socket, config, keys, serve, status};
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
        Command::Keygen { out } => {
            let key = cli::key_text(&keys::generate(&out)?);
            writeln!(std::io::stdout().lock(), "{key}")?;
        }
        Command::CheckConfig(args) => check(&config::load(args)?)?,
        Command::Status { socket, config } => {
            let socket = match (socket, config) {
                (Some(socket), _) => socket,
                (None, Some(file)) => config::read(&file)?.socket().ok_or_else(|| {
                    Failure::new(format!("no socket under [node] in {}", file.display()))
                })?,
                (None, None) => {
                    return Err(Failure::new("status needs --socket or --config").into());
                }
            };
            let status = status::fetch(&socket).await?;
            write!(std::io::stdout().lock(), "{}", status::render(&status))?;
        }
        Command::Run(args) => self::run(config::load(args)?, Stop::catch()?).await?,
    }
    Ok(())
}

/// The member records `run` is given, on the command line and in the configuration
/// file first, then those of each file of records.
fn members(run: &Run) -> Result<Vec<MemberRecord>, Failure> {
    let mut members = run.members.clone();
    for file in &run.members_files {
        members.extend(cli::read_members(file)?);
    }
    Ok(members)
}

/// `meshd check-config`: reads the log filter, the seed and the member records
/// `run` would, starts nothing, and says on stdout what `run` would start. It finds the node's number
/// in the record of the mesh that holds the seed's key, at the highest revision,
/// and checks no signature: `run` does. A seed file others can read is a warning
/// on stderr.
fn check(run: &Run) -> Result<(), Box<dyn Error>> {
    log_filter(run)?;
    let key = public_key(cli::read_seed(&run.seed_file)?);
    let members = members(run)?;
    let own = members
        .iter()
        .filter(|record| record.mesh == run.mesh && record.public_key == key)
        .max_by_key(|record| record.revision)
        .ok_or_else(|| {
            Failure::new(format!(
                "no member record of the mesh {} holds the key {} of {}: `meshd issue --key` makes one",
                run.mesh,
                cli::key_text(&key),
                run.seed_file.display()
            ))
        })?;
    if let Some(mode) = keys::exposed(&run.seed_file) {
        writeln!(
            std::io::stderr().lock(),
            "warning: {} has mode {mode:04o}: others than its owner can read the node's key",
            run.seed_file.display()
        )?;
    }
    writeln!(
        std::io::stdout().lock(),
        "ok: node {} would listen on {} and serve on {}",
        own.node,
        run.listen,
        run.socket.display()
    )?;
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

/// What `run` logs: `--log-filter`, else `RUST_LOG`, else the configuration file's
/// filter, else `info`. `check-config` reads it too, so that it refuses what `run`
/// would.
fn log_filter(run: &Run) -> Result<EnvFilter, Failure> {
    match (&run.log_filter, std::env::var("RUST_LOG")) {
        (Some(directives), _) => {
            EnvFilter::try_new(directives).map_err(|e| failed("--log-filter", &e))
        }
        (None, Ok(directives)) if !directives.trim().is_empty() => {
            EnvFilter::try_new(directives).map_err(|e| failed("RUST_LOG", &e))
        }
        (None, _) => match &run.file_log_filter {
            Some(directives) => EnvFilter::try_new(directives)
                .map_err(|e| failed("filter under [log] in the configuration file", &e)),
            None => Ok(EnvFilter::new("info")),
        },
    }
}

/// Installs the subscriber that writes on stderr what [`log_filter`] lets through.
fn install_logs(run: &Run) -> Result<(), Failure> {
    let logs = tracing_subscriber::fmt()
        .with_env_filter(log_filter(run)?)
        .with_writer(std::io::stderr);
    let installed = match run.log_format {
        LogFormat::Text => logs.try_init(),
        LogFormat::Json => logs.json().try_init(),
    };
    installed.map_err(|e| failed("cannot install the log subscriber", &e))
}

/// Signs the record `issue` asks for if the ledger allows it, and appends it to the
/// ledger, which is created only then if absent. The record goes in one write and is
/// synced before it is returned.
fn issue(issue: &Issue) -> Result<coordination_node::MemberRecord, Failure> {
    let issuer_seed = cli::read_seed(&issue.issuer_seed_file)?;
    let at_ledger = |e: std::io::Error| failed(&issue.ledger.display().to_string(), &e);
    let ledger = match std::fs::read_to_string(&issue.ledger) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(at_ledger(e)),
    };
    let record = cli::issue_record(issue, issuer_seed, &ledger)?;
    let separator = if ledger.is_empty() || ledger.ends_with('\n') {
        ""
    } else {
        "\n"
    };
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&issue.ledger)
        .map_err(at_ledger)?;
    file.write_all(format!("{separator}{record}\n").as_bytes())
        .map_err(at_ledger)?;
    file.sync_all().map_err(at_ledger)?;
    Ok(record)
}

/// Starts the node and serves it until `stop` takes SIGINT or SIGTERM. The socket's
/// file is removed on the way out.
async fn run(run: Run, mut stop: Stop) -> Result<(), Failure> {
    install_logs(&run)?;
    let seed = cli::read_seed(&run.seed_file)?;
    if let Some(mode) = keys::exposed(&run.seed_file) {
        tracing::warn!(
            seed_file = %run.seed_file.display(),
            mode = %format_args!("{mode:04o}"),
            "others than its owner can read the node's key"
        );
    }
    let members = members(&run)?;
    let socket = Socket::bind(&run.socket)
        .map_err(|e| Failure::new(format!("cannot bind {}: {e}", run.socket.display())))?;
    let mut config = Config::new(seed, run.listen, run.mesh, run.issuer, members);
    config.dial = run.dial;
    config.discover = run.discover;
    config.tuning = run.tuning;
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
