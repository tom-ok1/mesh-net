use std::convert::Infallible;
use std::error::Error;
use std::fmt::Display;
use std::io::Write as _;

use coordination_node::{Discovery, Host as _, MeshConfig, Notices, ThisHost, Unheld, attach};
use meshd::cli::{self, Command, Issue};
use meshd::metrics::{Metrics, serve_metrics};
use meshd::settings::{LogFormat, Run, SocketConfig};
use meshd::tap::Tap;
use meshd::{Access, Failure, Refused, Socket, Sockets, config, inspect, keys, logs, serve};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

const TARGET: &str = "meshd";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let rust_log = std::env::var("RUST_LOG").ok();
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
        Command::CheckConfig(args) => check(&config::load(args, rust_log.as_deref())?)?,
        Command::Inspect { target, view } => {
            let answer = inspect::answer(target, view).await?;
            write!(std::io::stdout().lock(), "{answer}")?;
        }
        Command::Logs(watched) => logs::print(watched, &mut std::io::stdout().lock()).await?,
        Command::Run(args) => {
            self::run(config::load(args, rust_log.as_deref())?, Stop::catch()?).await?;
        }
    }
    Ok(())
}

fn check(run: &Run) -> Result<(), Box<dyn Error>> {
    log_filter(run)?;
    let loaded = run.load()?;
    run.socket.find_group()?;
    run.admin.find_group()?;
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
    if let Some(unheard) = run.unheard() {
        writeln!(std::io::stderr().lock(), "warning: {unheard}")?;
    }
    let metrics = match run.metrics {
        Some(address) => format!(", and /metrics on {address}"),
        None => String::new(),
    };
    writeln!(
        std::io::stdout().lock(),
        "ok: node {} would listen on {}, serve applications on {} and its operator on {}{metrics}{}",
        own.node,
        run.quic.listen,
        shown(&run.socket),
        shown(&run.admin),
        interfaces(run)?
    )?;
    Ok(())
}

fn interfaces(run: &Run) -> Result<String, Failure> {
    let here = ThisHost
        .interfaces()
        .map_err(|e| failed("cannot list the interfaces of this machine", &e))?;
    let used: Vec<String> = attach(&run.quic.interfaces, &here, run.quic.listen)
        .into_values()
        .map(|on| match on.extra_cost.as_raw() {
            0 => on.interface.name,
            extra => format!("{} (extra cost {extra})", on.interface.name),
        })
        .collect();
    let on = match used.as_slice() {
        _ if run.quic.interfaces.is_empty() => String::new(),
        [] => ", on no interface this machine has now".to_owned(),
        used => format!(", on the interfaces {}", used.join(", ")),
    };
    let refusal = match Unheld::on(run.quic.listen, used.len()) {
        Some(unheld) => {
            format!("; but on this machine, as it is now, run would refuse: {unheld}")
        }
        None => String::new(),
    };
    Ok(on + &refusal)
}

fn shown(socket: &SocketConfig) -> String {
    match &socket.group {
        Some(group) => format!("{} (group {group})", socket.path.display()),
        None => socket.path.display().to_string(),
    }
}

fn bind(socket: &SocketConfig, access: Access<'_>) -> Result<Socket, Failure> {
    let path = socket.path.display();
    Socket::bind(&socket.path, access).map_err(|refused| match (refused, access) {
        (Refused::Give(e), Access::Group(group)) => {
            Failure::new(format!("cannot give {path} to the group {group}: {e}"))
        }
        (Refused::Give(e), Access::Umask | Access::Owner) => {
            Failure::new(format!("cannot give {path} its mode: {e}"))
        }
        (Refused::Bind(e), _) => Failure::new(format!("cannot bind {path}: {e}")),
    })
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
    let filter = &run.log_filter;
    EnvFilter::try_new(&filter.directives).map_err(|e| failed(filter.said_by, &e))
}

fn install_logs(run: &Run, log: &Tap) -> Result<(), Failure> {
    let stderr = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    let stderr = match run.log_format {
        LogFormat::Text => stderr.boxed(),
        LogFormat::Json => stderr.json().boxed(),
    };
    tracing_subscriber::registry()
        .with(stderr.with_filter(log_filter(run)?))
        .with(log.layer())
        .try_init()
        .map_err(|e| failed("cannot install the log subscriber", &e))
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
    let log = Tap::default();
    install_logs(&run, &log)?;
    let (seed, exposed) = run.seed()?;
    if let Some(mode) = exposed {
        tracing::warn!(
            target: TARGET,
            seed_file = %run.seed_file.display(),
            mode = %format_args!("{mode:04o}"),
            "others than its owner can read the node's key"
        );
    }
    let members = run.members()?;
    let socket_group = run.socket.find_group()?;
    let admin_group = run.admin.find_group()?;
    let sockets = Sockets {
        mesh: bind(
            &run.socket,
            socket_group.as_ref().map_or(Access::Umask, Access::Group),
        )?,
        admin: bind(
            &run.admin,
            admin_group.as_ref().map_or(Access::Owner, Access::Group),
        )?,
    };
    let metrics = match run.metrics {
        Some(address) => Some(
            Metrics::bind(address)
                .await
                .map_err(|e| failed(&format!("cannot serve /metrics on {address}"), &e))?,
        ),
        None => None,
    };
    let metrics_at = match &metrics {
        Some(metrics) => metrics
            .local_addr()
            .map_err(|e| failed("cannot read the address of /metrics", &e))?
            .to_string(),
        None => "off".to_owned(),
    };
    let mut config = MeshConfig::new(seed, run.mesh, run.issuer, members);
    config.neighbours = run.neighbours;
    config.protocol = run.protocol;
    config.runtime = run.runtime;
    let discover = run.discovery != Discovery::None;
    let node = coordination_node::start(&config, run.quic, run.seeds, run.discovery)
        .map_err(|e| failed("cannot start the node", &e))?;
    tracing::info!(
        target: TARGET,
        node_id = %node.node_id,
        listen = %node.local_addr,
        socket = %sockets.mesh.path().display(),
        admin_socket = %sockets.admin.path().display(),
        metrics = %metrics_at,
        discover,
        "meshd is serving"
    );
    let counted = node.handle.clone();
    let metrics = async move {
        if let Some(metrics) = metrics {
            match serve_metrics(counted, metrics).await {
                Ok(never) => match never {},
                Err(error) => tracing::error!(target: TARGET, %error, "the metrics server stopped"),
            }
        }
        std::future::pending::<Infallible>().await
    };
    let stopped = tokio::select! {
        ran = node.runner.run() => ran
            .map_err(|e| failed("the node failed", &e))
            .map(|()| "the node stopped"),
        served = serve(node.handle, log, sockets) => served
            .map_err(|e| failed("the gRPC server failed", &e))
            .map(|()| "the gRPC server stopped"),
        never = metrics => match never {},
        never = drain(node.notices) => match never {},
        caught = stop.recv() => Ok(caught),
    };
    match &stopped {
        Ok(reason) => tracing::info!(target: TARGET, reason, "meshd is stopping"),
        Err(failure) => tracing::error!(target: TARGET, %failure, "meshd is stopping"),
    }
    node.sockets.close().await;
    stopped.map(drop)
}

async fn drain(mut notices: Notices) -> Infallible {
    while notices.next().await.is_some() {}
    std::future::pending().await
}

fn failed(what: &str, error: &dyn Display) -> Failure {
    Failure::new(format!("{what}: {error}"))
}
