//! The binary `meshd` (docs/adr/0027): `meshd run` starts one node and serves it
//! over gRPC on a Unix domain socket until it is interrupted or terminated;
//! `meshd node-id` prints the id of a seed. See [`meshd::cli::USAGE`].

use std::error::Error;
use std::fmt::Display;
use std::io::Write as _;

use coordination_node::{Config, node_id};
use meshd::cli::{self, Command, Failure, Run};
use meshd::{Socket, serve};
use tokio::signal::unix::{SignalKind, signal};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    match cli::parse(std::env::args().skip(1))? {
        Command::Help => writeln!(std::io::stdout().lock(), "{}", cli::USAGE)?,
        Command::NodeId { seed_file } => {
            let id = node_id(cli::read_seed(&seed_file)?);
            writeln!(std::io::stdout().lock(), "{id}")?;
        }
        Command::Run(run) => self::run(run).await?,
    }
    Ok(())
}

/// Starts the node and serves it until SIGINT or SIGTERM. The socket's file is
/// removed on the way out.
async fn run(run: Run) -> Result<(), Failure> {
    let seed = cli::read_seed(&run.seed_file)?;
    let socket = Socket::bind(&run.socket)
        .map_err(|e| Failure::new(format!("cannot bind {}: {e}", run.socket.display())))?;
    let mut config = Config::new(seed, run.listen, run.trust);
    config.dial = run.dial;
    config.discover = run.discover;
    let node = coordination_node::start(config).map_err(|e| failed("cannot start the node", &e))?;
    let mut terminate = signal(SignalKind::terminate()).map_err(|e| failed("SIGTERM", &e))?;
    tokio::select! {
        ran = node.runner.run() => ran.map_err(|e| failed("the node failed", &e))?,
        served = serve(node.handle, socket, std::future::pending()) => {
            served.map_err(|e| failed("the gRPC server failed", &e))?;
        }
        interrupted = tokio::signal::ctrl_c() => interrupted.map_err(|e| failed("SIGINT", &e))?,
        _ = terminate.recv() => {}
    }
    Ok(())
}

fn failed(what: &str, error: &dyn Display) -> Failure {
    Failure::new(format!("{what}: {error}"))
}
