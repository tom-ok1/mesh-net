use std::error::Error;
use std::time::Duration;

use coordination_proto::{EntityId, EntityKind, NewEntity, NewTask, Outcome, TaskKind, TaskState};
use coordination_sim::{Config, CoordinationSim, SentKind};

#[test]
fn a_subscriber_reads_an_entity_two_hops_away_and_its_task_ends_with_one_request_and_one_result()
-> Result<(), Box<dyn Error>> {
    let mut sim = CoordinationSim::new(1, 3, Config::default())?;
    sim.mesh_mut().connect(0, 1);
    sim.mesh_mut().connect(1, 2);
    sim.subscribe(0, "pu**".parse()?)?;
    sim.run_for(10_000)?;
    let id = EntityId::new("pump")?;
    sim.publish_entity(
        2,
        NewEntity {
            id: id.clone(),
            kind: EntityKind::from_raw(1),
            lifetime: Duration::from_mins(1),
            accepts: vec![TaskKind::from_raw(3)],
            live: true,
            body: b"on".to_vec(),
        },
    )?;
    sim.run_for(1_000)?;
    assert_eq!(sim.entity(0, &id).unwrap().owner, sim.id(2).unwrap());
    assert!(sim.entity(1, &id).is_none());

    let task = sim.create_task(
        0,
        NewTask {
            assignee: id,
            kind: TaskKind::from_raw(3),
            lifetime: Duration::from_secs(30),
            spec: b"start".to_vec(),
        },
    )?;
    sim.run_for(1_000)?;
    assert_eq!(sim.offered(2).len(), 1);
    sim.update_task(
        2,
        task.id,
        TaskState::Done(Outcome::Ok),
        b"started".to_vec(),
    )?;
    sim.run_for(1_000)?;
    assert_eq!(
        sim.task(0, &task.id).unwrap().state,
        TaskState::Done(Outcome::Ok)
    );
    let requests = sim
        .sent(0)
        .iter()
        .filter(|s| matches!(s.kind, SentKind::Request { .. }));
    assert_eq!(requests.count(), 1);
    assert_eq!(sim.results(0).len(), 1);
    Ok(())
}
