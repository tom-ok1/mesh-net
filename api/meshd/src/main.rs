//! The binary `meshd` (docs/adr/0027): `meshd run` starts one node and serves it
//! over gRPC on a Unix domain socket until it is interrupted or terminated, and logs
//! on stderr (docs/adr/0029); `meshd node-id` prints the id of a seed. See
//! [`meshd::cli::USAGE`].

use std::error::Error;
use std::fmt::Display;
use std::io::Write as _;

use coordination_node::{Config, node_id};
use meshd::cli::{self, Command, Failure, LogFormat, Run};
use meshd::{Socket, serve};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tracing_subscriber::EnvFilter;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    match cli::parse(std::env::args().skip(1))? {
        Command::Help => writeln!(std::io::stdout().lock(), "{}", cli::USAGE)?,
        Command::NodeId { seed_file } => {
            let id = node_id(cli::read_seed(&seed_file)?);
            writeln!(std::io::stdout().lock(), "{id}")?;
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

/// Starts the node and serves it until `stop` takes SIGINT or SIGTERM. The socket's
/// file is removed on the way out.
async fn run(run: Run, mut stop: Stop) -> Result<(), Failure> {
    install_logs(&run)?;
    let seed = cli::read_seed(&run.seed_file)?;
    let socket = Socket::bind(&run.socket)
        .map_err(|e| Failure::new(format!("cannot bind {}: {e}", run.socket.display())))?;
    let mut config = Config::new(seed, run.listen, run.trust);
    config.names = run.names;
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
