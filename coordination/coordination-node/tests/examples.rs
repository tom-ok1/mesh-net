use std::error::Error;
use std::time::Duration;

use coordination_node::{
    AgentEvent, CoordinationHandle, DEFAULT_SEND_WINDOW, Discovery, EntityId, EntityKind,
    MemberRecord, MeshConfig, MeshId, NewEntity, Outcome, QuicConfig, SeedError, TaskKind,
    TaskState,
};

async fn start_a_node_on_the_member_records_of_a_file_and_publish_an_entity()
-> Result<(), Box<dyn Error>> {
    let mesh: MeshId = "000102030405060708090a0b0c0d0e0f".parse()?;
    let issuer = [0x5e; 32];
    let records: Vec<MemberRecord> = std::fs::read_to_string("members")?
        .lines()
        .map(str::parse)
        .collect::<Result<_, _>>()?;
    let config = MeshConfig::new([7; 32], mesh, issuer, records);
    let node = coordination_node::start(
        &config,
        QuicConfig::new("[::]:7300".parse()?),
        Vec::new(),
        Discovery::default(),
    )?;
    let coordination = node.handle.clone();
    let running = node.runner.run();
    coordination
        .publish_entity_raw(NewEntity {
            id: EntityId::new("pump")?,
            kind: EntityKind::from_raw(1),
            lifetime: Duration::from_secs(10),
            accepts: vec![],
            live: true,
            body: b"on".to_vec(),
        })
        .await?;
    drop(running);
    Ok(())
}

#[test]
fn starting_a_node_from_a_config_and_publishing_an_entity_compiles() {
    let _: fn() -> _ = start_a_node_on_the_member_records_of_a_file_and_publish_an_entity;
}

#[test]
fn the_default_tuning_is_valid_and_a_dead_interval_equal_to_the_hello_interval_is_refused() {
    let mut config = MeshConfig::new([7; 32], MeshId::from_bytes([1; 16]), [9; 32], Vec::new());
    assert_eq!(config.neighbours.max_neighbors, 10);
    assert!(config.neighbours.validate().is_ok());
    assert!(config.protocol.validate().is_ok());

    config.protocol.dead_interval_ms = config.protocol.hello_interval_ms;
    let refused = config.protocol.validate().map_err(|e| e.to_string());
    assert_eq!(
        refused,
        Err("invalid config: dead_interval_ms must exceed hello_interval_ms".to_owned())
    );
}

#[test]
fn two_generated_seeds_differ() -> Result<(), SeedError> {
    let (one, other) = (
        coordination_node::generate_seed()?,
        coordination_node::generate_seed()?,
    );
    assert_ne!(one, other);
    Ok(())
}

#[test]
fn a_new_config_dials_nothing_discovers_and_has_the_default_tuning() -> Result<(), Box<dyn Error>> {
    let config = QuicConfig::new("[::]:7300".parse()?);
    assert_ne!(Discovery::default(), Discovery::Off);
    assert_eq!(config.send_window, DEFAULT_SEND_WINDOW);
    assert!(config.interface_preference.is_empty());
    Ok(())
}

async fn serve_an_entity_raw_and_end_each_offered_task_ok(
    node: CoordinationHandle,
) -> Result<(), Box<dyn Error>> {
    let id = EntityId::new("drone/7")?;
    let mut server = node
        .serve_raw(&id, vec![TaskKind::named("acme.GoTo")])
        .await?;
    server
        .publish(
            EntityKind::named("acme.Drone"),
            Duration::from_secs(10),
            Vec::new(),
        )
        .await?;
    while let Some(event) = server.next().await {
        if let AgentEvent::Start {
            task,
            reply: request,
        } = event
        {
            request.accept().await?;
            server
                .report(task.author, task.id, TaskState::Running, Vec::new())
                .await?;
            server
                .report(
                    task.author,
                    task.id,
                    TaskState::Done(Outcome::Ok),
                    Vec::new(),
                )
                .await?;
        }
    }
    Ok(())
}

#[test]
fn serving_an_entity_raw_and_ending_its_offered_tasks_compiles() {
    let _: fn(CoordinationHandle) -> _ = serve_an_entity_raw_and_end_each_offered_task_ok;
}
