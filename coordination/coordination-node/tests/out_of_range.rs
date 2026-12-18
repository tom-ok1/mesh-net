//! Coordination over routes established before start and with all messaging channels occupied.
mod members;
mod timing;

use std::future::Future;
use std::time::Duration;

use coordination_node::{
    CoordinationHandle, EntityId, EntityKind, EntityType, Event, Pattern, Seen, Subscription,
    TaskId, TaskKind, TaskState, TaskType, TaskView, Watch, accepts, encode_body,
};
use members::id as node_id;
use messaging_link_memory::Air;
use messaging_node::{MAX_OPEN_CHANNELS, Messaging, NodeId, start_with_static};
use timing::fast;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_mins(10);
const LONG: Duration = Duration::from_mins(10);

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

/// Subscribes to `id` at `at` until a publish of it by `owner` arrives and `owner`
/// is reachable; the subscription keeps the record held.
async fn until_seen(
    at: &CoordinationHandle,
    owner: &CoordinationHandle,
    id: &EntityId,
) -> TestResult<(Seen<Pump>, Subscription, coordination_node::RawServer)> {
    let server = owner.serve_raw(id, vec![TaskKind::of::<Start>()]).await?;
    let pattern = Pattern::topic(id.topic());
    let (_, mut subscription) = at.subscribe(pattern.clone()).await?;
    loop {
        server
            .publish(
                EntityKind::of::<Pump>(),
                LONG,
                encode_body(&Pump { on: true }),
            )
            .await?;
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
    Ok((seen, subscription, server))
}

async fn reachable(at: &CoordinationHandle, node: NodeId) -> TestResult<bool> {
    Ok(at.messaging_status().await?.reachable.contains(&node))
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
                Event::TaskChanged(v) | Event::TaskCancelRequested(v) => v.clone(),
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

async fn offered(server: &mut coordination_node::RawServer, within: Duration) -> Option<TaskView> {
    match tokio::time::timeout(within, server.next()).await.ok()?? {
        coordination_node::AgentEvent::Start {
            task,
            reply: request,
        } => {
            request.respond(true.into()).await.ok()?;
            Some(task)
        }
        _ => None,
    }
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
        let (pump, _subscription, mut server) = until_seen(&ma, &mc, &id).await?;

        let (_, mut watch) = ma.watch_tasks().await?;
        let (task, offer) = tokio::join!(
            ma.create_task(&pump, LONG, &Start { litres: 3 }),
            offered(&mut server, Duration::from_secs(10))
        );
        let task = task?.view;
        assert_eq!(task.id, offer.ok_or("no offer")?.id);
        server
            .report(task.author, task.id, TaskState::Running, vec![])
            .await?;
        let running = task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            |e| matches!(e, Event::TaskChanged(v) if v.state == TaskState::Running),
        )
        .await?
        .ok_or("missing running update")?;
        assert_eq!(
            task_event(&mut watch, task.id, Duration::from_mins(2), |_| true).await?,
            None
        );
        assert_eq!(ma.tasks().await?, vec![running]);
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_task_beyond_the_open_channel_limit_is_lost_at_once() -> TestResult {
    let air = Air::new();
    let mut author = messaging(&air, SA, &[SC], &[SC])?;
    let owner = messaging(&air, SC, &[SA], &[])?;
    for n in 0..MAX_OPEN_CHANNELS {
        author.open_channel(
            node_id(SC),
            model::ChannelId::from_bytes(u128::try_from(n)?.to_le_bytes()),
        )?;
    }
    let a = coordination_node::start_on(author)?;
    let c = coordination_node::start_on(owner)?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async { tokio::join!(a.runner.run(), c.runner.run()) };
    beside(runners, async {
        let id = EntityId::new("pump-c")?;
        let (pump, _subscription, mut server) = until_seen(&ma, &mc, &id).await?;
        assert_eq!(
            ma.messaging_status().await?.open_channels,
            MAX_OPEN_CHANNELS
        );
        let (task, offer) = tokio::join!(
            ma.create_task(&pump, LONG, &Start { litres: 1 }),
            offered(&mut server, Duration::from_secs(10))
        );
        let task = task?;
        assert_eq!(offer.ok_or("no offer")?.id, task.id());
        assert_eq!(task.view.state, TaskState::Pending);
        assert_eq!(ma.tasks().await?, vec![task.view.clone()]);
        assert!(mc.tasks().await?.is_empty());
        assert_eq!(
            ma.messaging_status().await?.open_channels,
            MAX_OPEN_CHANNELS
        );
        Ok(())
    })
    .await
}
