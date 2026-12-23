use std::error::Error;

use api_grpc::mesh::admin::v1::{MessagingCounters, NodeStatus};
use coordination_node::{Discovery, Issuer, MeshConfig, MeshId, NodeId, QuicConfig, public_key};
use meshd::Failure;
use meshd::cli::{Command, parse};
use meshd::config::{File, resolve};
use meshd::settings::Layer;

async fn run_a_node_and_serve_it_on_a_socket() -> Result<(), Box<dyn Error>> {
    let issuer = Issuer::from_seed([9; 32]);
    let mesh = MeshId::from_bytes([1; 16]);
    let me = issuer.issue(mesh, NodeId::from_raw(1), public_key([7; 32]), 1)?;
    let config = MeshConfig::new([7; 32], mesh, issuer.public_key(), vec![me]);
    let node = coordination_node::start(
        &config,
        QuicConfig::new("[::]:7300".parse()?),
        Vec::new(),
        Discovery::default(),
    )?;
    let admins = meshd::Group::find("mesh-admin")?;
    let sockets = meshd::Sockets {
        mesh: meshd::Socket::bind("/run/meshd.sock", meshd::Access::Umask)?,
        admin: meshd::Socket::bind("/run/meshd-admin.sock", meshd::Access::Group(&admins))?,
    };
    tokio::select! {
        ran = node.runner.run() => ran?,
        served = meshd::serve(node.handle, meshd::tap::Tap::default(), sockets) => served?,
    }
    Ok(())
}

#[test]
fn a_node_runner_and_its_service_on_a_socket_run_side_by_side_type_checks() {
    drop(run_a_node_and_serve_it_on_a_socket());
}

#[test]
fn exposed_is_none_for_a_seed_file_that_does_not_exist() {
    assert_eq!(meshd::keys::exposed("/nonexistent/seed".as_ref()), None);
}

#[test]
fn parse_seed_reads_64_hex_digits_with_whitespace_around_them() -> Result<(), Failure> {
    let seed = meshd::keys::parse_seed(&format!("  {}\n", "0a".repeat(32)))?;
    assert_eq!(seed, [10; 32]);
    Ok(())
}

#[test]
fn parse_members_of_blank_lines_is_empty() -> Result<(), Failure> {
    let records = meshd::members::parse_members("\n  \n")?;
    assert!(records.is_empty());
    Ok(())
}

#[test]
fn a_flag_wins_over_the_config_file_and_the_file_over_the_defaults() -> Result<(), Box<dyn Error>> {
    let file = File::parse(
        r#"
    [node]
    seed_file = "/var/lib/meshd/seed"
    listen = "[::]:7300"
    socket = "/run/meshd/meshd.sock"
    socket_group = "mesh-apps"
    mesh = "4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d"
    issuer = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
    members_files = ["/etc/meshd/members"]

    [admin]
    socket = "/run/meshd/admin.sock"

    [discovery]
    max_neighbors = 4
    "#,
    )?;
    let flags = Layer {
        listen: Some("[::]:7400".parse()?),
        ..Layer::default()
    };
    let run = resolve(flags, None, Some(("meshd.toml".as_ref(), file)))?;
    assert_eq!(run.quic.listen, "[::]:7400".parse()?);
    assert_eq!(run.socket.group.as_deref(), Some("mesh-apps"));
    assert_eq!(
        run.admin.path,
        std::path::Path::new("/run/meshd/admin.sock")
    );
    assert_eq!(run.neighbours.max_neighbors, 4);
    assert_eq!(run.protocol.hello_interval_ms, 1_000);
    Ok(())
}

#[test]
fn config_file_accepts_a_known_key_and_names_a_misspelt_one() {
    assert!(File::parse("[discovery]\nenabled = false\n").is_ok());
    let misspelt = File::parse("[discovery]\nmax_neighbours = 4\n").map_err(|e| e.to_string());
    assert!(misspelt.is_err_and(|reason| reason.contains("unknown field `max_neighbours`")));
}

#[test]
fn status_renders_the_node_each_node_it_knows_of_and_the_counts_not_at_zero() {
    let status = NodeStatus {
        id: 1,
        adjacent: vec![2],
        reachable: vec![2, 300],
        known: vec![1, 2, 300],
        subscriptions: 2,
        messaging: Some(MessagingCounters {
            links_refused: 3,
            ..Default::default()
        }),
        link_state_digest: 12_345,
        ..NodeStatus::default()
    };
    assert_eq!(
        meshd::status::render(&status),
        "node 1\n\
         nodes: 1 adjacent, 2 reachable, 3 known, 0 discovered\n\
         \x20     2  adjacent  reachable\n\
         \x20   300  -         reachable\n\
         subscriptions 2, pending requests 0, open channels 0\n\
         link state digest 12345\n\
         counts since start, but those at zero:\n\
         \x20 messaging.links_refused  3\n"
    );
}

#[test]
fn parse_reads_public_key_and_its_seed_file() {
    let args = ["public-key", "--seed-file", "/var/lib/meshd/seed"].map(String::from);
    assert_eq!(
        parse(args),
        Ok(Command::PublicKey {
            seed_file: "/var/lib/meshd/seed".into()
        })
    );
}

#[test]
fn parse_reads_a_run_from_flags_alone_or_from_a_config_file_and_flags() {
    let mesh = "4d".repeat(16);
    let issuer = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a";
    let args = format!(
        "run --seed-file s --listen 127.0.0.1:7300 --socket m.sock --admin-socket a.sock --mesh {mesh} --issuer {issuer} --no-discover"
    );
    let Ok(Command::Run(run)) = parse(args.split(' ').map(String::from)) else {
        panic!("not a run");
    };
    assert_eq!(run.flags.discover, Some(false));
    assert_eq!(run.flags.admin_socket, Some("a.sock".into()));
    assert!(run.flags.members.is_empty());

    let args = "run --config /etc/meshd/meshd.toml --listen [::]:7400";
    let Ok(Command::Run(run)) = parse(args.split(' ').map(String::from)) else {
        panic!("not a run");
    };
    assert_eq!(run.config, Some("/etc/meshd/meshd.toml".into()));
    assert_eq!(run.flags.mesh, None);
}

#[test]
fn public_key_text_is_64_hex_digits() {
    let key = meshd::cli::public_key_text([0; 32]);
    assert_eq!(key.len(), 64);
}

#[test]
fn key_text_writes_each_byte_as_two_lowercase_hex_digits() {
    assert_eq!(meshd::cli::key_text(&[0xab; 32]), "ab".repeat(32));
}
