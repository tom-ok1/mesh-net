//! What only coordination-node can show about a task whose owner is out of range or
//! was reachable before coordination started: it takes the routes its messaging
//! node already holds, and a Create the mesh refuses for want of a channel makes
//! the task lost at once. The rows themselves (T1, T4, T6, T7) are judged by the
//! in-process DDIL run in coordination-ddil's `tests/ddil.rs`, the engine rules in coordination-proto
//! and their multi-hop variants in coordination-sim. A is the author and C the
//! owner. Every node runs over messaging-link-memory under paused tokio time with
//! fast messaging timing, so a minute of grace costs no wall time.

mod members;
mod timing;

use std::future::Future;
use std::time::Duration;

use coordination_node::{
    Agent, CoordinationHandle, EntityId, EntityKind, EntityType, Event, NewEntity, Pattern, Seen,
    StartedOn, Subscription, TASK_LOST_GRACE_MS, TaskId, TaskKind, TaskState, TaskType, TaskView,
    Watch, accepts, encode_body,
};
use members::id as node_id;
use messaging_link_memory::Air;
use messaging_node::{MAX_OPEN_CHANNELS, Messaging, NodeId, start_with_static};
use timing::fast;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_mins(10);
const LONG: Duration = Duration::from_mins(10);
const GRACE: Duration = Duration::from_millis(TASK_LOST_GRACE_MS);

#[derive(Clone, PartialEq, Eq, prost::Message)]
struct Pump {
    #[prost(bool, tag = "1")]
    on: bool,
}

impl EntityType for Pump {
    const NAME: &'static str = "test.Pump";
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
struct Start {
    #[prost(uint32, tag = "1")]
    litres: u32,
}

impl TaskType for Start {
    const NAME: &'static str = "test.Start";
    type Feedback = u32;
    type Result = ();
}

accepts!(Pump: Start);

fn station(seed: [u8; 32]) -> usize {
    usize::from(seed[0])
}

/// A messaging node on the station named by the first byte of its seed, trusting
/// `trust`, dialing the stations of `dial`, with fast timing.
fn messaging(
    air: &Air,
    seed: [u8; 32],
    trust: &[[u8; 32]],
    dial: &[[u8; 32]],
) -> TestResult<Box<dyn Messaging>> {
    let mut config = members::mesh_config(seed, trust);
    fast(&mut config);
    let dial = dial.iter().map(|s| station(*s)).collect();
    let (transport, _) = air.radio(station(seed));
    Ok(start_with_static(&config, dial, transport)?.node)
}

fn start(
    air: &Air,
    seed: [u8; 32],
    trust: &[[u8; 32]],
    dial: &[[u8; 32]],
) -> TestResult<StartedOn> {
    Ok(coordination_node::start_on(messaging(
        air, seed, trust, dial,
    )?)?)
}

/// Lets `time` pass with whatever runs beside it.
async fn pass(time: Duration) {
    drop(tokio::time::timeout(time, std::future::pending::<()>()).await);
}

async fn publish_pump(at: &CoordinationHandle, id: &EntityId) -> TestResult {
    at.publish_entity_raw(NewEntity {
        id: id.clone(),
        kind: EntityKind::of::<Pump>(),
        lifetime: LONG,
        accepts: vec![TaskKind::of::<Start>()],
        live: true,
        body: encode_body(&Pump { on: true }),
    })
    .await?;
    Ok(())
}

/// Subscribes to `id` at `at` until a publish of it by `owner` arrives and `owner`
/// is reachable; the subscription keeps the record held.
async fn until_seen(
    at: &CoordinationHandle,
    owner: &CoordinationHandle,
    id: &EntityId,
) -> TestResult<(Seen<Pump>, Subscription)> {
    let pattern = Pattern::topic(id.topic());
    let (_, mut subscription) = at.subscribe(pattern.clone()).await?;
    loop {
        publish_pump(owner, id).await?;
        let heard = tokio::time::timeout(PROBE, subscription.next()).await;
        let from_owner = matches!(
            heard,
            Ok(Some(Event::EntityChanged(ref r))) if &r.id == id && r.owner == owner.node_id()
        );
        if from_owner && reachable(at, owner.node_id()).await? {
            break;
        }
    }
    let seen = at
        .entities::<Pump>(&pattern)
        .await?
        .into_iter()
        .find_map(|p| p.ok().filter(|p| &p.id == id))
        .ok_or("the entity vanished")?;
    Ok((seen, subscription))
}

async fn reachable(at: &CoordinationHandle, node: NodeId) -> TestResult<bool> {
    Ok(at.messaging_status().await?.reachable.contains(&node))
}

/// Waits until `at` has a route to `node`, or has none, as `wanted` says.
async fn until_reachable(at: &CoordinationHandle, node: NodeId, wanted: bool) -> TestResult {
    while reachable(at, node).await? != wanted {
        pass(PROBE).await;
    }
    Ok(())
}

/// The first event of task `id` that `wanted` accepts, or `None` within `within`.
async fn task_event(
    watch: &mut Watch,
    id: TaskId,
    within: Duration,
    wanted: impl Fn(&Event) -> bool,
) -> TestResult<Option<TaskView>> {
    let found = tokio::time::timeout(within, async {
        loop {
            let event = watch.next().await?;
            let view = match &event {
                Event::TaskChanged(v) | Event::TaskLost(v) | Event::TaskCancelRequested(v) => {
                    v.clone()
                }
                _ => continue,
            };
            if view.id == id && wanted(&event) {
                return Some(view);
            }
        }
    })
    .await;
    match found {
        Ok(Some(view)) => Ok(Some(view)),
        Ok(None) => Err("the watch closed".into()),
        Err(_) => Ok(None),
    }
}

fn lost(event: &Event) -> bool {
    matches!(event, Event::TaskLost(_))
}

async fn offered(agent: &mut Agent, within: Duration) -> Option<TaskView> {
    tokio::time::timeout(within, agent.next())
        .await
        .ok()
        .flatten()
}

/// Runs `body` beside the runners, failing if a runner stops or `DEADLINE` passes.
async fn beside<R, B>(runners: R, body: B) -> TestResult
where
    R: Future,
    R::Output: std::fmt::Debug,
    B: Future<Output = TestResult>,
{
    let outcome = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = runners => Err(format!("a node stopped: {r:?}").into()),
            r = body => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

const SA: [u8; 32] = [91; 32];
const SC: [u8; 32] = [93; 32];

/// A dials C: the two nodes of most tests here.
fn pair(air: &Air) -> TestResult<(StartedOn, StartedOn)> {
    let c = start(air, SC, &[SA], &[])?;
    let a = start(air, SA, &[SC], &[SC])?;
    Ok((a, c))
}

#[tokio::test(start_paused = true)]
async fn a_route_known_before_coordination_starts_never_makes_a_running_task_lost() -> TestResult {
    let air = Air::new();
    let mut mesh_c = messaging(&air, SC, &[SA], &[])?;
    let mut mesh_a = messaging(&air, SA, &[SC], &[SC])?;
    let (ia, ic) = (node_id(SA), node_id(SC));
    let linked = async {
        while !(mesh_a.status().reachable.contains(&ic) && mesh_c.status().reachable.contains(&ia))
        {
            tokio::select! {
                r = mesh_a.next() => drop(r?),
                r = mesh_c.next() => drop(r?),
            }
        }
        Ok::<_, messaging_node::RuntimeError>(())
    };
    tokio::time::timeout(Duration::from_secs(30), linked).await??;

    let c = coordination_node::start_on(mesh_c)?;
    let a = coordination_node::start_on(mesh_a)?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async { tokio::join!(a.runner.run(), c.runner.run()) };
    beside(runners, async {
        let id = EntityId::new("pump-c")?;
        let (pump, _subscription) = until_seen(&ma, &mc, &id).await?;
        let mut agent = mc.agent().await?;
        let (_, mut watch) = ma.watch_tasks().await?;
        let task = ma
            .create_task(&pump, LONG, &Start { litres: 3 })
            .await?
            .view;
        offered(&mut agent, Duration::from_secs(10))
            .await
            .ok_or("the owner was never offered the task")?;
        mc.update_task(task.id, TaskState::Running, Vec::new())
            .await?;
        assert_eq!(
            task_event(&mut watch, task.id, GRACE * 2, lost).await?,
            None,
            "a task whose owner stayed reachable was reported lost"
        );
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_task_beyond_the_open_channel_limit_is_lost_at_once() -> TestResult {
    let air = Air::new();
    let (a, c) = pair(&air)?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async { tokio::join!(a.runner.run(), c.runner.run()) };
    beside(runners, async {
        let id = EntityId::new("pump-c")?;
        let (pump, _subscription) = until_seen(&ma, &mc, &id).await?;
        air.set_range(station(SA), station(SC), false);
        until_reachable(&ma, mc.node_id(), false).await?;
        let mut last = None;
        for _ in 0..=MAX_OPEN_CHANNELS {
            last = Some(
                ma.create_task(&pump, LONG, &Start { litres: 1 })
                    .await?
                    .view,
            );
        }
        let last = last.ok_or("no task was created")?;
        assert_eq!(
            ma.messaging_status().await?.open_channels,
            MAX_OPEN_CHANNELS
        );
        let held = ma.tasks().await?;
        let view = held
            .iter()
            .find(|t| t.id == last.id)
            .ok_or("the author forgot the task")?;
        assert!(
            view.lost,
            "a task whose Create the mesh refused at once is not lost: {view:?}"
        );
        Ok(())
    })
    .await
}
