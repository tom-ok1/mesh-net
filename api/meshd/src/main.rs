use std::convert::Infallible;
use std::error::Error;
use std::fmt::Display;
use std::io::Write as _;

use coordination_node::{Config, Notices};
use meshd::cli::{self, Command, Issue};
use meshd::settings::{LogFormat, Run};
use meshd::{Failure, Socket, config, keys, serve, status};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tracing_subscriber::EnvFilter;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    match cli::parse(std::env::args().skip(1))? {
        Command::Help => writeln!(std::io::stdout().lock(), "{}", cli::USAGE)?,
        Command::PublicKey { seed_file } => {
            let key = cli::public_key_text(keys::read_seed(&seed_file)?);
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

fn check(run: &Run) -> Result<(), Box<dyn Error>> {
    log_filter(run)?;
    let loaded = run.load()?;
    let own = loaded.own(run).ok_or_else(|| {
        Failure::new(format!(
            "no member record of the mesh {} holds the key {} of {}: `meshd issue --key` makes one",
            run.mesh,
            cli::key_text(&coordination_node::public_key(loaded.seed)),
            run.seed_file.display()
        ))
    })?;
    if let Some(mode) = loaded.seed_exposed {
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

    async fn recv(&mut self) -> &'static str {
        tokio::select! {
            _ = self.interrupt.recv() => "SIGINT",
            _ = self.terminate.recv() => "SIGTERM",
        }
    }
}

fn log_filter(run: &Run) -> Result<EnvFilter, Failure> {
    let rust_log = std::env::var("RUST_LOG").ok();
    let filter = run.log_filter(rust_log.as_deref());
    EnvFilter::try_new(filter.directives).map_err(|e| failed(filter.said_by, &e))
}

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

fn issue(issue: &Issue) -> Result<coordination_node::MemberRecord, Failure> {
    let issuer_seed = keys::read_seed(&issue.issuer_seed_file)?;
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

async fn run(run: Run, mut stop: Stop) -> Result<(), Failure> {
    install_logs(&run)?;
    let (seed, exposed) = run.seed()?;
    if let Some(mode) = exposed {
        tracing::warn!(
            seed_file = %run.seed_file.display(),
            mode = %format_args!("{mode:04o}"),
            "others than its owner can read the node's key"
        );
    }
    let members = run.members()?;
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
        never = drain(node.notices) => match never {},
        caught = stop.recv() => Ok(caught),
    };
    match &stopped {
        Ok(reason) => tracing::info!(reason, "meshd is stopping"),
        Err(failure) => tracing::error!(%failure, "meshd is stopping"),
    }
    stopped.map(drop)
}

async fn drain(mut notices: Notices) -> Infallible {
    while notices.next().await.is_some() {}
    std::future::pending().await
}

fn failed(what: &str, error: &dyn Display) -> Failure {
    Failure::new(format!("{what}: {error}"))
}
