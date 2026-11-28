//! docs/adr/0019 (T1, T4, T6, T7, T9) and docs/adr/0021 at coordination-node: tasks
//! whose owner is out of range, restarts, or was reachable before coordination
//! started. A is the author and C the owner; one test adds the relay B. Every node
//! runs over messaging-link-memory under paused tokio time with fast messaging
//! timing, so a minute of grace costs no wall time. Taking two stations out of range
//! silences their link for good; the static dial links them anew once in range.

use std::future::Future;
use std::pin::pin;
use std::time::Duration;

use coordination_node::{
    Agent, CoordinationHandle, EntityId, EntityKind, EntityType, Event, NewEntity, Outcome,
    Pattern, Seen, StartedOn, Subscription, TASK_LOST_GRACE_MS, TaskId, TaskKind, TaskState,
    TaskType, TaskView, Watch, accepts, encode_body,
};
use messaging_link_memory::Air;
use messaging_node::{
    Config, LinkConfig, MAX_OPEN_CHANNELS, MessagingNode, NodeId, RuntimeConfig, node_id,
    start_with_static,
};
use serde::{Deserialize, Serialize};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_mins(10);
const LONG: Duration = Duration::from_mins(10);
const GRACE: Duration = Duration::from_millis(TASK_LOST_GRACE_MS);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Pump {
    on: bool,
}

impl EntityType for Pump {
    const NAME: &'static str = "test/Pump";
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Start {
    litres: u8,
}

impl TaskType for Start {
    const NAME: &'static str = "test/Start";
    type Feedback = u32;
    type Result = ();
}

accepts!(Pump: Start);

fn fast(config: &mut LinkConfig<usize>) {
    config.protocol = Config {
        hello_interval_ms: 100,
        dead_interval_ms: 400,
        lsa_refresh_ms: 2_000,
        lsa_lifetime_ms: 6_000,
        hop_decrement_ms: 100,
        lsa_holddown_ms: 200,
        default_ttl: 16,
    };
    config.runtime = RuntimeConfig {
        redial_after_ms: 200,
        redial_max_ms: 400,
        ..RuntimeConfig::default()
    };
}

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
) -> TestResult<MessagingNode> {
    let mut config = LinkConfig::new(seed, trust.iter().map(|s| node_id(*s)).collect());
    fast(&mut config);
    config.dial = dial.iter().map(|s| station(*s)).collect();
    let (transport, _) = air.radio(station(seed));
    Ok(start_with_static(config, transport)?.node)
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
        body: encode_body(&Pump { on: true })?,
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

fn changed_to(state: TaskState) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::TaskChanged(v) if v.state == state && !v.lost)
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
async fn a_task_created_while_its_owner_is_out_of_range_is_pending_and_runs_once_it_is_in_range()
-> TestResult {
    let air = Air::new();
    let (a, c) = pair(&air)?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async { tokio::join!(a.runner.run(), c.runner.run()) };
    beside(runners, async {
        let id = EntityId::new("pump-c")?;
        let (pump, _subscription) = until_seen(&ma, &mc, &id).await?;
        let mut agent = mc.agent().await?;
        let (_, mut watch) = ma.watch_tasks().await?;

        air.set_range(station(SA), station(SC), false);
        until_reachable(&ma, mc.node_id(), false).await?;
        let task = ma
            .create_task(&pump, LONG, &Start { litres: 3 })
            .await?
            .view;
        assert_eq!((task.state, task.lost), (TaskState::Pending, false));
        assert_eq!(ma.tasks().await?, vec![task.clone()]);
        assert_eq!(
            offered(&mut agent, Duration::from_secs(10)).await,
            None,
            "the owner was offered a task while out of range"
        );
        assert!(mc.tasks().await?.is_empty());

        air.set_range(station(SA), station(SC), true);
        let first = offered(&mut agent, Duration::from_secs(30))
            .await
            .ok_or("the owner was never offered the task")?;
        assert_eq!(first.id, task.id);
        mc.update_task(task.id, TaskState::Running, encode_body(&1_u32)?)
            .await?;
        task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            changed_to(TaskState::Running),
        )
        .await?
        .ok_or("the author never saw the task run")?;
        assert_eq!(
            offered(&mut agent, Duration::from_secs(10)).await,
            None,
            "the owner was offered the task twice"
        );
        mc.update_task(task.id, TaskState::Done(Outcome::Ok), Vec::new())
            .await?;
        let done = TaskState::Done(Outcome::Ok);
        task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            changed_to(done),
        )
        .await?
        .ok_or("the author never saw the task end")?;
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_task_whose_owner_restarts_is_reported_lost() -> TestResult {
    let air = Air::new();
    let (a, c) = pair(&air)?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let mut a_runner = pin!(a.runner.run());
    let id = EntityId::new("pump-c")?;

    let first_run = async {
        let (pump, subscription) = until_seen(&ma, &mc, &id).await?;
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
        task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            changed_to(TaskState::Running),
        )
        .await?
        .ok_or("the author never saw the task run")?;
        assert_eq!(
            ma.messaging_status().await?.pending_requests,
            0,
            "the author still waits for a request"
        );
        Ok::<_, Box<dyn std::error::Error>>((task.id, watch, subscription))
    };
    let (task, mut watch, _subscription) = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = &mut a_runner => Err(format!("A stopped: {r:?}").into()),
            r = c.runner.run() => Err(format!("C stopped: {r:?}").into()),
            r = first_run => r,
        }
    })
    .await
    .map_err(|_| "timed out")??;
    drop(mc);

    let restarted = async {
        pass(Duration::from_secs(2)).await;
        let c = start(&air, SC, &[SA], &[])?;
        let mc = c.handle.clone();
        let lost_view = async {
            let view = task_event(&mut watch, task, Duration::from_secs(20), lost)
                .await?
                .ok_or("the task was not reported lost after its owner restarted")?;
            assert!(view.lost);
            assert_eq!(view.state, TaskState::Running);
            assert!(mc.tasks().await?.is_empty(), "the new run holds the task");
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        tokio::select! {
            r = c.runner.run() => Err(format!("C stopped: {r:?}").into()),
            r = lost_view => r,
        }
    };
    tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = &mut a_runner => Err(format!("A stopped: {r:?}").into()),
            r = restarted => r,
        }
    })
    .await
    .map_err(|_| "timed out")?
}

#[tokio::test(start_paused = true)]
async fn a_task_whose_owner_stays_out_of_range_is_lost_after_the_grace_period_and_reported_again_when_it_runs()
-> TestResult {
    let air = Air::new();
    let (a, c) = pair(&air)?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async { tokio::join!(a.runner.run(), c.runner.run()) };
    beside(runners, async {
        let id = EntityId::new("pump-c")?;
        let (pump, _subscription) = until_seen(&ma, &mc, &id).await?;
        let mut agent = mc.agent().await?;
        let (_, mut watch) = ma.watch_tasks().await?;

        air.set_range(station(SA), station(SC), false);
        until_reachable(&ma, mc.node_id(), false).await?;
        let task = ma
            .create_task(&pump, LONG, &Start { litres: 3 })
            .await?
            .view;
        let early = GRACE.saturating_sub(Duration::from_secs(5));
        assert_eq!(
            task_event(&mut watch, task.id, early, lost).await?,
            None,
            "the task was reported lost before the grace period"
        );
        let view = task_event(&mut watch, task.id, Duration::from_secs(10), lost)
            .await?
            .ok_or("the task was not reported lost after the grace period")?;
        assert_eq!((view.state, view.lost), (TaskState::Pending, true));
        assert_eq!(ma.tasks().await?, vec![view]);

        air.set_range(station(SA), station(SC), true);
        let first = offered(&mut agent, Duration::from_secs(30))
            .await
            .ok_or("the Create never reached the owner")?;
        assert_eq!(first.id, task.id);
        mc.update_task(task.id, TaskState::Running, encode_body(&7_u32)?)
            .await?;
        let again = task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            changed_to(TaskState::Running),
        )
        .await?
        .ok_or("the task was not reported again when it ran")?;
        assert_eq!(again.detail, encode_body(&7_u32)?);
        assert_eq!(
            task_event(&mut watch, task.id, GRACE + Duration::from_secs(10), lost).await?,
            None,
            "a task whose owner is reachable again was reported lost"
        );
        mc.update_task(task.id, TaskState::Done(Outcome::Ok), Vec::new())
            .await?;
        let done = TaskState::Done(Outcome::Ok);
        task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            changed_to(done),
        )
        .await?
        .ok_or("the author never saw the task end")?;
        Ok(())
    })
    .await
}

/// A lost task cancelled before its owner is in range again, with an agent on the
/// owner that starts every task it is offered and ends cancelled every task whose
/// cancel it is told of. When the owner comes back into range its mesh node sends
/// the Create before the Cancel, so the owner may offer the task first: the rules
/// let the agent start it then (docs/adr/0019, T3 covers only a cancel that arrives
/// first). Promised either way: the task is offered at most once, an agent that
/// started it is told of the cancel once, and it ends cancelled at both ends.
#[tokio::test(start_paused = true)]
async fn a_lost_task_can_be_cancelled() -> TestResult {
    let air = Air::new();
    let (a, c) = pair(&air)?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async { tokio::join!(a.runner.run(), c.runner.run()) };
    beside(runners, async {
        let id = EntityId::new("pump-c")?;
        let (pump, _subscription) = until_seen(&ma, &mc, &id).await?;
        let mut agent = mc.agent().await?;
        let (_, mut watch) = ma.watch_tasks().await?;
        let (_, mut at_owner) = mc.watch_tasks().await?;

        air.set_range(station(SA), station(SC), false);
        until_reachable(&ma, mc.node_id(), false).await?;
        let task = ma
            .create_task(&pump, LONG, &Start { litres: 3 })
            .await?
            .view;
        task_event(&mut watch, task.id, GRACE + Duration::from_secs(10), lost)
            .await?
            .ok_or("the task was never reported lost")?;
        let asked = ma.cancel_task(task.id).await?;
        assert!(asked.cancel_requested && asked.lost);

        air.set_range(station(SA), station(SC), true);
        let cancelled = TaskState::Done(Outcome::Cancelled);
        let (mut offers, mut started, mut told) = (0_u32, 0_u32, 0_u32);
        let mut ended = pin!(task_event(
            &mut watch,
            task.id,
            Duration::from_secs(30),
            changed_to(cancelled),
        ));
        let view = loop {
            tokio::select! {
                view = &mut ended => break view?,
                Some(offer) = agent.next() => {
                    offers += 1;
                    if mc.update_task(offer.id, TaskState::Running, Vec::new()).await.is_ok() {
                        started += 1;
                    }
                }
                Some(event) = at_owner.next() => {
                    if let Event::TaskCancelRequested(v) = event {
                        told += 1;
                        mc.update_task(v.id, cancelled, Vec::new()).await?;
                    }
                }
            }
        };
        view.ok_or("the lost task never ended cancelled at the author")?;
        assert_eq!(
            offered(&mut agent, Duration::from_secs(10)).await,
            None,
            "the task was offered again"
        );
        assert!(offers <= 1, "the task was offered {offers} times");
        assert_eq!(
            told, started,
            "an agent that started the task was not told once"
        );
        let held: Vec<_> = mc.tasks().await?.into_iter().map(|t| t.state).collect();
        assert_eq!(held, vec![cancelled]);
        let authored: Vec<_> = ma.tasks().await?.into_iter().map(|t| t.state).collect();
        assert_eq!(authored, vec![cancelled]);
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn the_detail_of_a_running_task_never_goes_back_at_the_author() -> TestResult {
    let air = Air::new();
    let sb = [92; 32];
    let all = [SA, sb, SC];
    let c = start(&air, SC, &all, &[])?;
    let b = start(&air, sb, &all, &[SC])?;
    let a = start(&air, SA, &all, &[sb, SC])?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let keep_b = b.handle.clone();
    let runners = async { tokio::join!(a.runner.run(), b.runner.run(), c.runner.run()) };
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
        let feedbacks = 1..=40_u32;
        for n in feedbacks.clone() {
            mc.update_task(task.id, TaskState::Running, encode_body(&n)?)
                .await?;
            if n % 8 == 0 {
                let direct = n % 16 != 0;
                air.set_range(station(SA), station(SC), direct);
                pass(Duration::from_millis(300)).await;
            }
        }
        mc.update_task(task.id, TaskState::Done(Outcome::Ok), encode_body(&0_u32)?)
            .await?;
        let mut seen = Vec::new();
        loop {
            let view = task_event(&mut watch, task.id, Duration::from_secs(30), |_| true)
                .await?
                .ok_or("the author never saw the task end")?;
            if view.state.is_done() {
                break;
            }
            if view.state == TaskState::Running && !view.detail.is_empty() {
                seen.push(coordination_node::decode_body::<u32>(&view.detail)?);
            }
        }
        assert!(!seen.is_empty(), "the author saw no feedback");
        assert!(
            seen.windows(2).all(|w| w.first() < w.get(1)),
            "the detail went back at the author: {seen:?}"
        );
        assert!(seen.iter().all(|n| feedbacks.contains(n)));
        assert!(keep_b.tasks().await?.is_empty(), "the relay held a task");
        Ok(())
    })
    .await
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
