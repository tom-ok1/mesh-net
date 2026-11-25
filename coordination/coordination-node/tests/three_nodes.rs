//! ADR 0011: three coordination nodes in one process over QUIC on loopback, A - B - C.
//! C publishes an entity, A creates a task for it through the relay B, and C's agent
//! follows it to DONE, ok, which A sees.

use std::time::Duration;

use coordination_node::{
    BodyError, CoordinationHandle, EntityId, EntityKind, EntityType, Event, Outcome, Seen, Started,
    TaskKind, TaskState, TaskType, accepts,
};
use mesh_node::{Discovery, NodeConfig, node_id};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(45);

#[derive(Debug, Clone, PartialEq, Eq)]
struct Pump {
    on: bool,
}

impl EntityType for Pump {
    const KIND: EntityKind = EntityKind::from_raw(40);
    fn encode(&self) -> Vec<u8> {
        vec![u8::from(self.on)]
    }
    fn decode(body: &[u8]) -> Result<Self, BodyError> {
        match body {
            [0] => Ok(Pump { on: false }),
            [1] => Ok(Pump { on: true }),
            _ => Err(BodyError::new("not a pump")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Start {
    litres: u8,
}

impl TaskType for Start {
    const KIND: TaskKind = TaskKind::from_raw(41);
    fn encode(&self) -> Vec<u8> {
        vec![self.litres]
    }
    fn decode(spec: &[u8]) -> Result<Self, BodyError> {
        match spec {
            [litres] => Ok(Start { litres: *litres }),
            _ => Err(BodyError::new("not a start")),
        }
    }
}

accepts!(Pump: Start);

fn config(seed: [u8; 32], trust: &[[u8; 32]]) -> TestResult<NodeConfig> {
    let mut config = NodeConfig::new(
        seed,
        "127.0.0.1:0".parse()?,
        trust.iter().map(|s| node_id(*s)).collect(),
    );
    config.discovery = Discovery::Off;
    Ok(config)
}

fn start(config: NodeConfig) -> TestResult<(Started, std::net::SocketAddr)> {
    let mesh = mesh_node::start(config)?;
    let addr = mesh.local_addr;
    let (parts, _notices) = mesh.into_parts();
    let node = coordination_node::start(parts)?;
    Ok((node, addr))
}

async fn until_seen(
    at: &CoordinationHandle,
    owner: &CoordinationHandle,
    id: &EntityId,
) -> TestResult<Seen<Pump>> {
    let (_, mut watch) = at.watch_entities().await?;
    loop {
        owner
            .publish_entity(id, Duration::from_mins(1), &Pump { on: false })
            .await?;
        let heard = tokio::time::timeout(PROBE, watch.next()).await;
        let from_owner = matches!(
            heard,
            Ok(Some(Event::EntityChanged(ref r))) if &r.entity.id == id && r.owner == owner.node_id()
        );
        if from_owner && at.mesh_status().await?.reachable.contains(&owner.node_id()) {
            break;
        }
    }
    at.entities::<Pump>()
        .await?
        .into_iter()
        .find_map(|p| p.ok().filter(|p| &p.id == id))
        .ok_or_else(|| "the entity vanished".into())
}

#[tokio::test(flavor = "current_thread")]
async fn a_task_through_a_relay_is_followed_to_done() -> TestResult {
    let (sa, sb, sc) = ([31; 32], [32; 32], [33; 32]);
    let (c, c_addr) = start(config(sc, &[sa, sb])?)?;
    let mut b_config = config(sb, &[sa, sc])?;
    b_config.dial = vec![c_addr];
    let (b, b_addr) = start(b_config)?;
    let mut a_config = config(sa, &[sb, sc])?;
    a_config.dial = vec![b_addr];
    let (a, _) = start(a_config)?;

    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let keep_b = b.handle.clone();
    let runners = async {
        let (ra, rb, rc) = tokio::join!(a.runner.run(), b.runner.run(), c.runner.run());
        ra.and(rb).and(rc)
    };
    let driver = async {
        let id = EntityId::new("pump-c")?;
        let pump = until_seen(&ma, &mc, &id).await?;
        assert_eq!(pump.owner, node_id(sc));
        assert_eq!(pump.accepts, vec![Start::KIND]);

        let mut agent = mc.agent().await?;
        let (_, mut watch) = ma.watch_tasks().await?;
        let task = ma
            .create_task(&pump, Duration::from_secs(30), &Start { litres: 5 })
            .await?;
        let offered = agent.next().await.ok_or("agent stopped")?;
        assert_eq!(offered.id, task.view.id);
        assert_eq!(Start::decode(&offered.spec)?, Start { litres: 5 });
        mc.update_task(offered.id, TaskState::Running, b"filling".to_vec())
            .await?;
        mc.update_task(offered.id, TaskState::Done(Outcome::Ok), b"5 l".to_vec())
            .await?;
        loop {
            match watch.next().await.ok_or("watch closed")? {
                Event::TaskChanged(v) if v.id == task.view.id && v.state.is_done() => {
                    assert_eq!(v.state, TaskState::Done(Outcome::Ok));
                    assert_eq!(v.detail, b"5 l");
                    break;
                }
                _ => {}
            }
        }
        let held: Vec<_> = keep_b.tasks().await?;
        assert!(held.is_empty(), "the relay held a task: {held:?}");
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let outcome = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = runners => Err(format!("a node stopped: {r:?}").into()),
            r = driver => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

#[tokio::test(flavor = "current_thread")]
async fn two_starts_of_the_same_node_give_different_first_task_ids() -> TestResult {
    let seed = [34; 32];
    let mut ids = Vec::new();
    for _ in 0..2 {
        let (node, _) = start(config(seed, &[])?)?;
        let coordination = node.handle.clone();
        let runner = node.runner.run();
        let first = async {
            let id = EntityId::new("self")?;
            let pump = coordination
                .publish_entity(&id, Duration::from_mins(1), &Pump { on: true })
                .await?;
            let task = coordination
                .create_task(&pump, Duration::from_secs(1), &Start { litres: 1 })
                .await?;
            Ok::<_, Box<dyn std::error::Error>>(task.view.id)
        };
        let id = tokio::select! {
            r = runner => return Err(format!("stopped: {r:?}").into()),
            id = first => id?,
        };
        ids.push(id);
    }
    assert_ne!(ids.first(), ids.get(1));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_agent_that_falls_behind_is_still_handed_every_pending_task() -> TestResult {
    let (node, _) = start(config([51; 32], &[])?)?;
    let m = node.handle.clone();
    let runner = node.runner.run();
    let body = async {
        let id = EntityId::new("pump")?;
        let pump = m
            .publish_entity(&id, Duration::from_mins(10), &Pump { on: true })
            .await?;
        let mut agent = m.agent().await?;
        let task = m
            .create_task(&pump, Duration::from_mins(10), &Start { litres: 1 })
            .await?;
        for _ in 0..1_100 {
            m.publish_entity(&id, Duration::from_mins(10), &Pump { on: true })
                .await?;
        }
        let got = tokio::time::timeout(DEADLINE, agent.next()).await?;
        Ok::<_, Box<dyn std::error::Error>>((task.view.id, got.map(|t| t.id)))
    };
    let (want, got) = tokio::select! {
        r = runner => return Err(format!("stopped: {r:?}").into()),
        r = body => r?,
    };
    assert_eq!(got, Some(want));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_undecodable_record_is_returned_and_counted() -> TestResult {
    let (node, _) = start(config([53; 32], &[])?)?;
    let m = node.handle.clone();
    let runner = node.runner.run();
    let body = async {
        m.publish_entity_raw(coordination_node::NewEntity {
            id: EntityId::new("bad")?,
            kind: Pump::KIND,
            lifetime: Duration::from_mins(1),
            accepts: vec![],
            live: true,
            body: vec![9, 9],
        })
        .await?;
        let read = m.entities::<Pump>().await?;
        let counters = m.counters().await?;
        Ok::<_, Box<dyn std::error::Error>>((read, counters))
    };
    let (read, counters) = tokio::select! {
        r = runner => return Err(format!("stopped: {r:?}").into()),
        r = body => r?,
    };
    assert!(matches!(read.as_slice(), [Err(u)] if u.id.as_str() == "bad"));
    assert_eq!(counters.bodies_undecodable, 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_runner_stops_with_the_last_handle_even_if_a_mesh_handle_is_kept() -> TestResult {
    let mesh = mesh_node::start(config([63; 32], &[])?)?;
    let kept = mesh.handle.clone();
    let (parts, _notices) = mesh.into_parts();
    let node = coordination_node::start(parts)?;
    drop(node.handle);
    tokio::time::timeout(Duration::from_secs(5), node.runner.run()).await??;
    drop(kept);
    Ok(())
}
